package outbox

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/resil"
	"github.com/luminyra/tick"
	"modernc.org/sqlite"
)

type relaySinkFunc func(context.Context, ...dove.Message) error

func (f relaySinkFunc) Publish(ctx context.Context, msgs ...dove.Message) error {
	return f(ctx, msgs...)
}

type cleanupClaimFunc func(context.Context, string, time.Time) (bool, error)

func (f cleanupClaimFunc) Claim(ctx context.Context, k string, exp time.Time) (bool, error) {
	return f(ctx, k, exp)
}

func stageForRelay(t *testing.T, o *Outbox, msgs ...dove.Message) {
	t.Helper()
	tx, err := o.db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := o.Publisher(tx).Publish(t.Context(), msgs...); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func execRelaySQL(t *testing.T, o *Outbox, query string, args ...any) {
	t.Helper()
	if _, err := o.db.ExecContext(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

func TestRelaySchedulingAndRetention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		created := time.Now().UTC()
		due := created.Add(20 * time.Minute)
		orders := []dove.Message{{ID: "a", Topic: "orders.timeout", Key: "account", Time: created, DeliverAt: due, Headers: map[string]string{"trace": "1"}, Payload: []byte("1")}, {ID: "b", Topic: "orders.timeout", Key: "account"}, {ID: "c", Topic: "orders.timeout", Key: "account", DeliverAt: created.Add(40 * time.Minute)}}
		stageForRelay(t, o, orders...)
		var ids []string
		calls := 0
		sink := relaySinkFunc(func(ctx context.Context, msgs ...dove.Message) error {
			calls++
			if len(tick.LogAttrs(ctx)) == 0 {
				t.Error("missing scheduled job context")
			}
			if time.Now().Before(due) {
				t.Errorf("published %s before its delivery time", msgs[0].ID)
			}
			if calls == 1 {
				return errors.New("broker unavailable")
			}
			for _, msg := range msgs {
				if msg.ID == "a" && (!msg.Time.Equal(created) || !msg.DeliverAt.Equal(due) || msg.Headers["trace"] != "1" || string(msg.Payload) != "1") {
					t.Errorf("message changed: %#v", msg)
				}
				ids = append(ids, msg.ID)
			}
			return nil
		})
		r := o.Relay(sink, RelayConfig{Interval: time.Hour / 4, BatchSize: 2, Retention: time.Minute, Retry: resil.Retry{Delay: time.Second}})
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Polls at 0 and 15 minutes find a held, and b and c behind it. The
		// poll at 30 minutes forwards a, after a retry, and b; the poll at 45
		// minutes and a second forwards c, held until then.
		time.Sleep(45*time.Minute + 2*time.Second)
		synctest.Wait()
		if err := r.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := r.Wait(); err != nil {
			t.Fatal(err)
		}
		// One call for each message, and a retry of a within the first poll.
		if !slices.Equal(ids, []string{"a", "b", "c"}) || calls != 4 {
			t.Fatalf("ids=%v calls=%d", ids, calls)
		}
		// Keep the last batch for a full retention interval.
		if err := r.cleanup(t.Context()); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox").Scan(&n); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		time.Sleep(time.Minute)
		if err := r.cleanup(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox").Scan(&n); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRelayReplaysAfterMarkFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		stageForRelay(t, o, dove.Message{Topic: "orders.created", ID: "stable"})
		execRelaySQL(t, o, "CREATE TRIGGER fail_mark BEFORE UPDATE OF sent ON dove_outbox BEGIN SELECT RAISE(ABORT,'mark failed'); END")
		var seen []string
		sink := relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
			for _, m := range ms {
				seen = append(seen, m.ID)
			}
			return nil
		})
		r := o.Relay(sink, RelayConfig{})
		if err := r.poll(t.Context()); err == nil {
			t.Fatal("mark failure lost")
		}
		execRelaySQL(t, o, "DROP TRIGGER fail_mark")
		// The failed settlement kept the lane's lease; another relay takes the
		// lane over once it expires.
		restarted := o.Relay(sink, RelayConfig{})
		if err := restarted.poll(t.Context()); err != nil || len(seen) != 1 {
			t.Fatal("lane taken before its lease expired", seen, err)
		}
		execRelaySQL(t, o, "UPDATE dove_outbox_lanes SET expires=1")
		if err := restarted.poll(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := restarted.poll(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(seen, []string{"stable", "stable"}) {
			t.Fatal(seen)
		}
	})
}

func TestRelayCleanupClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		execRelaySQL(t, o, "INSERT INTO dove_outbox_dedup VALUES ('finished','worker',1,?)", time.Now().UnixNano())
		execRelaySQL(t, o, "INSERT INTO dove_outbox_dedup VALUES ('active','worker',0,?)", time.Now().Add(3*time.Hour).UnixNano())
		first := true
		claims := map[string]bool{}
		claim := cleanupClaimFunc(func(_ context.Context, key string, expires time.Time) (bool, error) {
			if first {
				first = false
				return false, errors.New("lock unavailable")
			}
			if !expires.After(time.Now()) || !strings.HasPrefix(key, "outbox.cleanup@") {
				t.Fatalf("invalid claim %q/%v", key, expires)
			}
			won := !claims[key]
			claims[key] = true
			return won, nil
		})
		r := o.Relay(dove.NewMemory(), RelayConfig{Claimer: claim})
		if err := r.cleanup(t.Context()); err == nil {
			t.Fatal("ignored claim failure")
		}
		if err := r.cleanup(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Minute)
		if err := r.cleanup(t.Context()); err != nil || len(claims) != 1 {
			t.Fatal(claims, err)
		}
		var key string
		if err := o.db.QueryRow("SELECT claim_key FROM dove_outbox_dedup").Scan(&key); err != nil || key != "active" {
			t.Fatal(key, err)
		}
	})
}

func TestRelaySkipsFailedLanes(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "A", ID: "1"}, dove.Message{Topic: "orders", Key: "B", ID: "2"})
	var seen []string
	fail := errors.New("rejected")
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		seen = append(seen, ms[0].ID)
		if ms[0].ID == "1" {
			return fail
		}
		return nil
	}), RelayConfig{BatchSize: 1, Retry: resil.Retry{Attempts: 1}})
	if err := r.poll(t.Context()); !errors.Is(err, fail) || !slices.Equal(seen, []string{"1", "2"}) {
		t.Fatal(seen, err)
	}
}

// sameLane returns n keys that share one lane.
func sameLane(n int) []string {
	keys := []string{"key-0"}
	for i := 1; len(keys) < n; i++ {
		if k := fmt.Sprintf("key-%d", i); sha256.Sum256([]byte(k))[0] == sha256.Sum256([]byte(keys[0]))[0] {
			keys = append(keys, k)
		}
	}
	return keys
}

// A key that keeps failing holds back only its own later rows. The rows of
// the other keys in its lane are published in the order of their first rows,
// marked and never published again.
func TestRelayMarksPublishedKeysWhenAnotherFails(t *testing.T) {
	o := openOutbox(t)
	keys := sameLane(3)
	bad, good, late := keys[0], keys[1], keys[2]
	stageForRelay(t, o,
		dove.Message{Topic: "mail", Key: late, ID: "late-1"},
		dove.Message{Topic: "mail", Key: bad, ID: "bad-1"},
		dove.Message{Topic: "mail", Key: good, ID: "good-1"},
		dove.Message{Topic: "mail", Key: bad, ID: "bad-2"},
		dove.Message{Topic: "mail", Key: good, ID: "good-2"},
		dove.Message{Topic: "mail", Key: late, ID: "late-2"},
	)
	var seen []string
	fail := errors.New("450 try later")
	failing := true
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		for _, m := range ms {
			seen = append(seen, m.ID)
			if m.Key == bad && failing {
				return fail
			}
		}
		return nil
	}), RelayConfig{BatchSize: 1, Retry: resil.Retry{Attempts: 1}})
	lane := int(sha256.Sum256([]byte(bad))[0])
	if res, err := r.forwardLane(t.Context(), lane, 10); !errors.Is(err, fail) || res.done != 4 {
		t.Fatalf("forwarded %d, err %v; want 4 and the failure", res.done, err)
	}
	if want := []string{"late-1", "late-2", "bad-1", "good-1", "good-2"}; !slices.Equal(seen, want) {
		t.Fatalf("published %v, want %v", seen, want)
	}
	// The failing key waits for its backoff; the next poll skips it.
	seen = nil
	if err := r.poll(t.Context()); err != nil || len(seen) != 0 {
		t.Fatalf("poll during the backoff published %v, err %v", seen, err)
	}
	var attempts int
	var lastError string
	if err := o.db.QueryRow("SELECT attempts, last_error FROM dove_outbox WHERE retry_at > 0").Scan(&attempts, &lastError); err != nil || attempts != 1 || lastError != fail.Error() {
		t.Fatalf("failure recorded as %d attempts, %q, %v", attempts, lastError, err)
	}
	execRelaySQL(t, o, "UPDATE dove_outbox SET retry_at=0")
	if err := r.poll(t.Context()); !errors.Is(err, fail) || !slices.Equal(seen, []string{"bad-1"}) {
		t.Fatalf("second poll published %v, err %v", seen, err)
	}
	execRelaySQL(t, o, "UPDATE dove_outbox SET retry_at=0")
	seen, failing = nil, false
	if res, err := r.forwardLane(t.Context(), lane, 10); err != nil || res.done != 2 || !slices.Equal(seen, []string{"bad-1", "bad-2"}) {
		t.Fatalf("recovered lane forwarded %d with %v, err %v", res.done, seen, err)
	}
	var n int
	if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox WHERE sent IS NULL").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

// Messages without a key have no order: they are spread over their own
// lanes, which writers do not lock, and a failure holds back no other.
func TestRelayKeylessMessagesAreIndependent(t *testing.T) {
	o := openOutbox(t)
	msgs := make([]dove.Message, 40)
	for i := range msgs {
		msgs[i] = dove.Message{Topic: "orders", ID: fmt.Sprint(i)}
	}
	stageForRelay(t, o, msgs...)
	var lanes, locks int
	if err := o.db.QueryRow("SELECT COUNT(DISTINCT lane), MIN(lane) >= 256 FROM dove_outbox").Scan(&lanes, new(bool)); err != nil || lanes < 2 {
		t.Fatalf("keyless messages in %d lanes, %v", lanes, err)
	}
	if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox_lanes").Scan(&locks); err != nil || locks != 0 {
		t.Fatalf("writers locked %d lanes, %v", locks, err)
	}
	var seen []string
	fail := errors.New("rejected")
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		seen = append(seen, ms[0].ID)
		if ms[0].ID == "0" {
			return fail
		}
		return nil
	}), RelayConfig{Retry: resil.Retry{Attempts: 1}})
	if err := r.poll(t.Context()); !errors.Is(err, fail) || len(seen) != len(msgs) {
		t.Fatal(seen, err)
	}
}

// More published rows than one statement marks are all marked.
func TestRelayMarksLargeBatches(t *testing.T) {
	o := openOutbox(t)
	msgs := make([]dove.Message, 2*markLimit+1)
	for i := range msgs {
		msgs[i] = dove.Message{Topic: "orders", Key: "k", ID: fmt.Sprint(i)}
	}
	stageForRelay(t, o, msgs...)
	published := 0
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		published += len(ms)
		return nil
	}), RelayConfig{BatchSize: len(msgs)})
	for range 2 {
		if err := r.poll(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox WHERE sent IS NULL").Scan(&n); err != nil || n != 0 || published != len(msgs) {
		t.Fatalf("pending %d, published %d, err %v", n, published, err)
	}
}

func TestRelayDatabaseErrors(t *testing.T) {
	o := openOutbox(t)
	r := o.Relay(dove.NewMemory(), RelayConfig{})
	if err := o.Relay(nil, RelayConfig{}).Start(t.Context()); err == nil {
		t.Fatal("nil publisher")
	}
	if err := o.Relay(dove.NewMemory(), RelayConfig{Interval: -1}).Start(t.Context()); err == nil {
		t.Fatal("negative interval")
	}
	stageForRelay(t, o, dove.Message{ID: "1", Topic: "orders"})
	execRelaySQL(t, o, "UPDATE dove_outbox SET envelope='invalid'")
	if err := r.poll(t.Context()); err == nil || !strings.Contains(err.Error(), "decode row") {
		t.Fatal(err)
	}
	var dead int
	if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox WHERE dead IS NOT NULL AND last_error LIKE '%decode row%'").Scan(&dead); err != nil || dead != 1 {
		t.Fatal("undecodable row not kept as a dead letter", dead, err)
	}
	stageForRelay(t, o, dove.Message{ID: "2", Topic: "orders", Key: "k"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.forwardLane(ctx, 0, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// A vanished table after discovering a lane must abort the transaction.
	execRelaySQL(t, o, "DROP TABLE dove_outbox_lanes")
	if err := r.poll(t.Context()); err == nil {
		t.Fatal("missing lock table")
	}
	execRelaySQL(t, o, "UPDATE dove_outbox SET lane='invalid'")
	if err := r.poll(t.Context()); err == nil {
		t.Fatal("invalid lane identifier")
	}
	execRelaySQL(t, o, "DROP TABLE dove_outbox")
	if err := r.poll(t.Context()); err == nil {
		t.Fatal("missing polling table")
	}
	if err := r.cleanup(t.Context()); err == nil {
		t.Fatal("missing cleanup table")
	}
}

func TestRelayDecodeScanErrors(t *testing.T) {
	o := openOutbox(t)
	rows, err := o.db.QueryContext(t.Context(), "SELECT 'invalid','{}'")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readRecords(rows); err == nil {
		t.Fatal("accepted malformed sequence")
	}
	// Query errors from the database can arrive after the first row.
	rows, err = o.db.QueryContext(t.Context(), "SELECT 1,'{}' UNION ALL SELECT 2,abs(-9223372036854775808)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readRecords(rows); err == nil {
		t.Fatal("read failure lost")
	}
}

func TestRelayCancellationRollsBack(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{ID: "1", Topic: "orders"})
	ctx, cancel := context.WithCancel(t.Context())
	r := o.Relay(relaySinkFunc(func(context.Context, ...dove.Message) error { cancel(); return context.Canceled }), RelayConfig{})
	if err := r.poll(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var n int
	if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox WHERE sent IS NULL").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestRelayEmptyLane(t *testing.T) {
	o := openOutbox(t)
	r := o.Relay(dove.NewMemory(), RelayConfig{})
	if res, err := r.forwardLane(t.Context(), 0, 2); err != nil || res.done != 0 {
		t.Fatal(res, err)
	}
	execRelaySQL(t, o, "DROP TABLE dove_outbox")
	if _, err := r.forwardLane(t.Context(), 0, 2); err == nil {
		t.Fatal("missing message table")
	}
	if _, err := (&Outbox{db: o.db, table: o.table, dialect: Postgres}).deleteClaims(t.Context(), []string{"k"}, 1); err == nil {
		t.Fatal("SQLite took a row lock")
	}
	if _, err := (&Outbox{db: o.db, table: o.table, dialect: Postgres}).Relay(dove.NewMemory(), RelayConfig{}).forwardLane(t.Context(), 0, 1); err == nil {
		t.Fatal("read committed isolation accepted by SQLite")
	}
}

func TestHourlyCleanupRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		var claim string
		r := o.Relay(dove.NewMemory(), RelayConfig{Interval: 24 * time.Hour, Claimer: cleanupClaimFunc(func(_ context.Context, k string, _ time.Time) (bool, error) { claim = k; return true, nil })})
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		if want := "outbox.cleanup@" + time.Now().UTC().Format(time.RFC3339); claim != want {
			t.Fatalf("claim %q; want %q", claim, want)
		}
	})
}

func TestSQLiteRelaySingleActiveAcrossHandles(t *testing.T) {
	o := openOutbox(t)
	var seq int
	var name, path string
	if err := o.db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(0)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	second, err := New(db, Config{Dialect: SQLite})
	if err != nil {
		t.Fatal(err)
	}
	stageForRelay(t, o, dove.Message{Topic: "orders", ID: "one"})
	entered := make(chan struct{})
	release := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := o.Relay(relaySinkFunc(func(ctx context.Context, _ ...dove.Message) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}), RelayConfig{})
	done := make(chan error, 1)
	go func() { done <- first.poll(ctx) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("first relay stopped before publishing: %v", err)
	}
	calls := 0
	replica := second.Relay(relaySinkFunc(func(context.Context, ...dove.Message) error { calls++; return nil }), RelayConfig{})
	// The first relay holds the lane's lease, not a write lock: the replica
	// skips the lane without waiting, and a business write succeeds.
	if err := replica.poll(ctx); err != nil || calls != 0 {
		t.Errorf("competing lease: calls=%d, err=%v", calls, err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", ID: "two"}); err != nil {
		t.Fatal("business write blocked by publication:", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	calls = -1 // The replica forwards the new row, in another lane.
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := replica.poll(ctx); err != nil || calls != 0 {
		t.Fatalf("already committed row redelivered: calls=%d, err=%v", calls, err)
	}
}

var flakyFailures atomic.Int32

// registerFlaky registers flaky(), which fails while flakyFailures is
// positive, for triggers that fail a statement a set number of times.
var registerFlaky = sync.OnceValue(func() error {
	return sqlite.RegisterScalarFunction("flaky", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
		if flakyFailures.Add(-1) >= 0 {
			return nil, errors.New("connection reset")
		}
		return int64(0), nil
	})
})

// A settlement that fails transiently is tried again at once, so that the
// lane does not wait for its lease to expire.
func TestRelayRetriesFailedSettlement(t *testing.T) {
	if err := registerFlaky(); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		failures int32
		marked   bool
	}{{2, true}, {3, false}} {
		t.Run(fmt.Sprint(test.failures), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := openOutbox(t)
				stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"})
				execRelaySQL(t, o, "CREATE TRIGGER flaky_settle BEFORE UPDATE OF owner ON dove_outbox_lanes WHEN NEW.owner IS NULL BEGIN SELECT flaky(); END")
				flakyFailures.Store(test.failures)
				t.Cleanup(func() { flakyFailures.Store(0) })
				published := 0
				r := o.Relay(relaySinkFunc(func(context.Context, ...dove.Message) error { published++; return nil }), RelayConfig{})
				err := r.poll(t.Context())
				if test.marked != (err == nil) || published != 1 {
					t.Fatal(published, err)
				}
				var expires int64
				if err := o.db.QueryRow("SELECT expires FROM dove_outbox_lanes").Scan(&expires); err != nil || test.marked != (expires == 0) || test.marked != (pending(t, o) == 0) {
					t.Fatal(expires, pending(t, o), err)
				}
			})
		})
	}
}

// One Publish locks the lanes of its keys in ascending order, each once,
// whatever the order of its messages, so that two transactions publishing
// the same keys cannot wait for each other.
func TestPublishLocksLanesInOrder(t *testing.T) {
	o := openOutbox(t)
	execRelaySQL(t, o, "CREATE TABLE locks(lane INTEGER)")
	execRelaySQL(t, o, "CREATE TRIGGER lock_new AFTER INSERT ON dove_outbox_lanes BEGIN INSERT INTO locks VALUES (NEW.lane); END")
	execRelaySQL(t, o, "CREATE TRIGGER lock_old AFTER UPDATE ON dove_outbox_lanes BEGIN INSERT INTO locks VALUES (NEW.lane); END")
	keys := []string{"a", "b", "c", "a", "", "d"}
	var msgs []dove.Message
	for i, key := range keys {
		msgs = append(msgs, dove.Message{Topic: "orders", Key: key, ID: fmt.Sprint(i)})
	}
	stageForRelay(t, o, msgs...)
	var lanes []int
	rows, err := o.db.Query("SELECT lane FROM locks ORDER BY rowid")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var lane int
		if err := rows.Scan(&lane); err != nil {
			t.Fatal(err)
		}
		lanes = append(lanes, lane)
	}
	want := []int{laneOf("a"), laneOf("b"), laneOf("c"), laneOf("d")}
	slices.Sort(want)
	if !slices.Equal(lanes, slices.Compact(want)) {
		t.Fatalf("locked lanes %v, want %v", lanes, want)
	}
	// Rows keep the order of the messages.
	rows, err = o.db.Query("SELECT seq,key_hash,attempts,envelope FROM dove_outbox ORDER BY seq")
	if err != nil {
		t.Fatal(err)
	}
	batch, err := readRecords(rows)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, row := range batch {
		m, err := decode(row.data)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, m.ID)
	}
	if !slices.Equal(ids, []string{"0", "1", "2", "3", "4", "5"}) {
		t.Fatal(ids)
	}
}

// Cleanup deletes expired rows in bounded batches, and runs once when the
// relay starts.
func TestCleanupBatchesAndRunsAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		defer func(n int) { cleanupBatch = n }(cleanupBatch)
		cleanupBatch = 2
		for i := range 5 {
			stageForRelay(t, o, dove.Message{Topic: "orders", ID: fmt.Sprint(i)})
			execRelaySQL(t, o, "INSERT INTO dove_outbox_dedup VALUES (?,'worker',1,1)", fmt.Sprint(i))
		}
		stageForRelay(t, o, dove.Message{Topic: "orders", ID: "recent"})
		execRelaySQL(t, o, "UPDATE dove_outbox SET sent=1 WHERE seq<=5")
		execRelaySQL(t, o, "UPDATE dove_outbox SET sent=? WHERE seq=6", time.Now().UnixNano())
		r := o.Relay(dove.NewMemory(), RelayConfig{Interval: 24 * time.Hour})
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		// The first poll runs at the same time and may keep cleanup waiting
		// for the SQLite lock for a while.
		time.Sleep(time.Second)
		synctest.Wait()
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		var rows, claims int
		if err := o.db.QueryRow("SELECT (SELECT COUNT(*) FROM dove_outbox), (SELECT COUNT(*) FROM dove_outbox_dedup)").Scan(&rows, &claims); err != nil || rows != 1 || claims != 0 {
			t.Fatal(rows, claims, err)
		}
	})
}

// The Schema method names every table and index after the outbox's own
// prefix, one statement at a time.
func TestSchemaForTable(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	o, err := New(db, Config{Dialect: SQLite, Table: "tenant_outbox"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		for _, stmt := range o.Schema() {
			if strings.Contains(stmt, ";") || strings.Contains(stmt, "dove_") {
				t.Fatalf("statement %q", stmt)
			}
			execRelaySQL(t, o, stmt)
		}
	}
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k"})
	if err := o.Relay(dove.NewMemory(), RelayConfig{}).poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, d := range []Dialect{Postgres, MySQL} {
		o.dialect = d
		joined := strings.Join(o.Schema(), ";\n") + ";"
		if want := strings.ReplaceAll(Schema(d), "dove_outbox", "tenant_outbox"); joined != want {
			t.Fatalf("%s:\n%s\nwant\n%s", d, joined, want)
		}
	}
	if (&Outbox{dialect: "oracle"}).Schema() != nil {
		t.Fatal("unknown dialect")
	}
}

func TestRelayValidatesRetry(t *testing.T) {
	o := openOutbox(t)
	if err := o.Relay(dove.NewMemory(), RelayConfig{Retry: resil.Retry{Jitter: 2}}).Start(t.Context()); err == nil || !strings.Contains(err.Error(), "jitter") {
		t.Fatal(err)
	}
}

// A negative Retention deletes forwarded rows, dead-lettered ones included,
// at once, and keeps dead letters that stay in the table.
func TestRelayDeletesForwardedRowsWithoutRetention(t *testing.T) {
	for _, withDeadLetter := range []bool{true, false} {
		t.Run(fmt.Sprint(withDeadLetter), func(t *testing.T) {
			o := openOutbox(t)
			stageForRelay(t, o, dove.Message{Topic: "mail", Key: "a", ID: "ok"}, dove.Message{Topic: "mail", Key: "b", ID: "poison"}, dove.Message{Topic: "mail", ID: "free"})
			cfg := RelayConfig{Retention: -1, Logger: slog.New(slog.DiscardHandler)}
			if withDeadLetter {
				cfg.DeadLetter = &deadLetters{}
			}
			r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
				if ms[0].ID == "poison" {
					return dove.Permanent(errors.New("refused"))
				}
				return nil
			}), cfg)
			_ = r.poll(t.Context())
			var left []string
			rows, err := o.db.Query("SELECT seq,key_hash,attempts,envelope FROM dove_outbox")
			if err != nil {
				t.Fatal(err)
			}
			batch, err := readRecords(rows)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range batch {
				m, _ := decode(row.data)
				left = append(left, m.ID)
			}
			want := []string{"poison"}
			if withDeadLetter {
				want = nil
			}
			if !slices.Equal(left, want) {
				t.Fatalf("rows left %v, want %v", left, want)
			}
			if err := r.cleanup(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Without retention a row that cannot be decoded is deleted too, after an
// error log that leaves out its payload; otherwise it stays as a dead letter.
func TestRelayDeletesUndecodableRowsWithoutRetention(t *testing.T) {
	for _, retention := range []time.Duration{-1, 0} {
		t.Run(fmt.Sprint(retention), func(t *testing.T) {
			o := openOutbox(t)
			stageForRelay(t, o, dove.Message{Topic: "mail", Key: "k", ID: "1"})
			execRelaySQL(t, o, "UPDATE dove_outbox SET envelope='secret-link'")
			var logs strings.Builder
			r := o.Relay(dove.NewMemory(), RelayConfig{Retention: retention, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
			if err := r.poll(t.Context()); err == nil {
				t.Fatal("decode failure not reported")
			}
			var rows int
			if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox").Scan(&rows); err != nil || rows != map[time.Duration]int{-1: 0, 0: 1}[retention] {
				t.Fatal(rows, err)
			}
			if out := logs.String(); strings.Contains(out, "secret-link") || !strings.Contains(out, fmt.Sprintf("seq=1 lane=%d", laneOf("k"))) {
				t.Fatal(out)
			}
		})
	}
}
