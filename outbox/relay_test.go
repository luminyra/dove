package outbox

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/resil"
	"github.com/luminyra/tick"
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
		due := created.Add(30 * time.Minute)
		orders := []dove.Message{{ID: "a", Topic: "orders.timeout", Key: "account", Time: created, DeliverAt: due, Headers: map[string]string{"trace": "1"}, Payload: []byte("1")}, {ID: "b", Topic: "orders.timeout", Key: "account"}, {ID: "c", Topic: "orders.timeout", Key: "account"}}
		stageForRelay(t, o, orders...)
		var ids []string
		calls := 0
		sink := relaySinkFunc(func(ctx context.Context, msgs ...dove.Message) error {
			calls++
			if len(tick.LogAttrs(ctx)) == 0 {
				t.Error("missing scheduled job context")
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
		synctest.Wait()
		time.Sleep(time.Hour / 4)
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		time.Sleep(time.Hour / 4)
		synctest.Wait()
		if err := r.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := r.Wait(); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(ids, []string{"a", "b", "c"}) || calls != 3 {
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
	restarted := o.Relay(sink, RelayConfig{})
	if err := restarted.poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := restarted.poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(seen, []string{"stable", "stable"}) {
		t.Fatal(seen)
	}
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
	if n, err := r.forwardLane(t.Context(), 0, 2); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	execRelaySQL(t, o, "DROP TABLE dove_outbox")
	if _, err := r.forwardLane(t.Context(), 0, 2); err == nil {
		t.Fatal("missing message table")
	}
	if _, err := (&Outbox{db: o.db, table: o.table, dialect: Postgres}).Relay(dove.NewMemory(), RelayConfig{}).forwardLane(t.Context(), 0, 1); err == nil {
		t.Fatal("invalid locking dialect accepted")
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
	if err := replica.poll(ctx); err == nil || calls != 0 {
		t.Errorf("competing writer lease: calls=%d, err=%v", calls, err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := replica.poll(ctx); err != nil || calls != 0 {
		t.Fatalf("already committed row redelivered: calls=%d, err=%v", calls, err)
	}
}
