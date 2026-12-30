package outbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

func pending(t *testing.T, o *Outbox) int {
	t.Helper()
	var n int
	if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox WHERE sent IS NULL AND dead IS NULL").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func laneOf(key string) int { return int(sha256.Sum256([]byte(key))[0]) }

// openHandle opens another connection pool on the outbox's SQLite file.
func openHandle(t *testing.T, o *Outbox, pragma string) *Outbox {
	t.Helper()
	var seq int
	var name, path string
	if err := o.db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path+pragma)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	other, err := New(db, Config{Dialect: SQLite})
	if err != nil {
		t.Fatal(err)
	}
	return other
}

// A business transaction writing to the lane a relay is publishing commits
// at once: the relay holds a lease, not a lock, while it publishes.
func TestPublicationDoesNotBlockWriters(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"})
	entered, release := make(chan struct{}), make(chan struct{})
	r := o.Relay(relaySinkFunc(func(ctx context.Context, _ ...dove.Message) error {
		close(entered)
		<-release
		return nil
	}), RelayConfig{})
	done := make(chan error, 1)
	go func() { done <- r.poll(t.Context()) }()
	<-entered
	writer := openHandle(t, o, "?_pragma=busy_timeout(0)")
	start := time.Now()
	stageForRelay(t, writer, dove.Message{Topic: "orders", Key: "k", ID: "2"})
	if d := time.Since(start); d > time.Second {
		t.Errorf("business write waited %v", d)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var owner sql.NullString
	var expires int64
	if err := o.db.QueryRow("SELECT owner, expires FROM dove_outbox_lanes WHERE lane=?", laneOf("k")).Scan(&owner, &expires); err != nil || owner.Valid || expires != 0 {
		t.Fatalf("lease left behind: %v %d %v", owner, expires, err)
	}
	if pending(t, o) != 1 {
		t.Fatal("the row written during publication was lost or marked")
	}
}

// A relay that crashes after claiming a lane keeps it until the lease
// expires. Another relay then takes the lane over and publishes its rows;
// the crashed relay, if it comes back, cannot record failures any more.
func TestLeaseTakeoverAfterCrash(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"}, dove.Message{Topic: "orders", Key: "k", ID: "2"})
	crashed := o.Relay(dove.NewMemory(), RelayConfig{})
	batch, err := crashed.claim(t.Context(), laneOf("k"), 10, "crashed", time.Now())
	if err != nil || len(batch) != 2 {
		t.Fatal(batch, err)
	}
	var seen []string
	survivor := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		seen = append(seen, ms[0].ID)
		return nil
	}), RelayConfig{})
	if err := survivor.poll(t.Context()); err != nil || len(seen) != 0 {
		t.Fatal("took a leased lane", seen, err)
	}
	execRelaySQL(t, o, "UPDATE dove_outbox_lanes SET expires=?", time.Now().Add(-time.Millisecond).UnixNano())
	if err := survivor.poll(t.Context()); err != nil || !slices.Equal(seen, []string{"1", "2"}) {
		t.Fatal("lane not taken over", seen, err)
	}
	// The crashed relay published the first row before it lost the lane,
	// and failed the second.
	err = crashed.settle(t.Context(), laneOf("k"), "crashed", []outcome{
		{seq: batch[0].seq, attempts: 1, forwarded: true},
		{seq: batch[1].seq, attempts: 1, err: errors.New("late failure"), retry: time.Now().Add(time.Hour)},
	})
	if err == nil || !strings.Contains(err.Error(), "lease expired") {
		t.Fatal(err)
	}
	var attempts, unsent int
	if err := o.db.QueryRow("SELECT SUM(attempts), SUM(sent IS NULL) FROM dove_outbox").Scan(&attempts, &unsent); err != nil || attempts != 0 || unsent != 0 {
		t.Fatalf("stale relay recorded %d attempts, %d unsent, %v", attempts, unsent, err)
	}
}

// A relay stops publishing a lane after half its lease, so that it never
// publishes once another relay may have taken the lane.
func TestPublicationEndsWithinTheLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"}, dove.Message{Topic: "orders", Key: "j", ID: "2"})
		var deadlines []time.Duration
		r := o.Relay(relaySinkFunc(func(ctx context.Context, _ ...dove.Message) error {
			d, _ := ctx.Deadline()
			deadlines = append(deadlines, time.Until(d))
			<-ctx.Done()
			return ctx.Err()
		}), RelayConfig{Lease: 200 * time.Millisecond, Retry: resil.Retry{Attempts: 1}})
		if err := r.poll(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		// Each lane has its own lease; both publications stopped at its half.
		if len(deadlines) != 2 || slices.Max(deadlines) > 100*time.Millisecond {
			t.Fatalf("deadlines %v", deadlines)
		}
		var retries int
		if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox WHERE retry_at > 0 AND attempts = 1").Scan(&retries); err != nil || retries != 2 {
			t.Fatalf("%d rows wait for a retry, %v", retries, err)
		}
	})
}

// Relays polling at the same instant, as Every aligns them, forward each
// message once, each key in order.
func TestConcurrentRelays(t *testing.T) {
	o := openOutbox(t)
	var msgs []dove.Message
	for i := range 120 {
		key := fmt.Sprintf("key-%d", i%7)
		if i%5 == 0 {
			key = ""
		}
		msgs = append(msgs, dove.Message{Topic: "orders", Key: key, ID: fmt.Sprint(i)})
	}
	for chunk := range slices.Chunk(msgs, 10) {
		stageForRelay(t, o, chunk...)
	}
	var mu sync.Mutex
	counts := map[string]int{}
	order := map[string][]string{}
	sink := relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		mu.Lock()
		defer mu.Unlock()
		for _, m := range ms {
			counts[m.ID]++
			if m.Key != "" {
				order[m.Key] = append(order[m.Key], m.ID)
			}
		}
		return nil
	})
	var wg sync.WaitGroup
	for range 4 {
		r := openHandle(t, o, "?_pragma=busy_timeout(10000)").Relay(sink, RelayConfig{BatchSize: 7})
		wg.Go(func() {
			for range 60 {
				if err := r.poll(t.Context()); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if n := pending(t, o); n != 0 {
		t.Fatalf("%d messages left", n)
	}
	for _, m := range msgs {
		if counts[m.ID] != 1 {
			t.Errorf("message %s published %d times", m.ID, counts[m.ID])
		}
	}
	for key, ids := range order {
		var want []string
		for _, m := range msgs {
			if m.Key == key {
				want = append(want, m.ID)
			}
		}
		if !slices.Equal(ids, want) {
			t.Errorf("key %s published %v, want %v", key, ids, want)
		}
	}
}

// A key that keeps failing waits for its backoff without filling the batch,
// so that the other keys of its lane go on even when it holds more rows
// than one batch.
func TestBackoffSkipsTheFailingKey(t *testing.T) {
	o := openOutbox(t)
	keys := sameLane(2)
	bad, good := keys[0], keys[1]
	for i := range 5 {
		stageForRelay(t, o, dove.Message{Topic: "mail", Key: bad, ID: fmt.Sprint("bad-", i)})
	}
	stageForRelay(t, o, dove.Message{Topic: "mail", Key: good, ID: "good"})
	var seen []string
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		seen = append(seen, ms[0].ID)
		if ms[0].Key == bad {
			return errors.New("450 try later")
		}
		return nil
	}), RelayConfig{BatchSize: 2, Retry: resil.Retry{Attempts: 1, Delay: time.Hour, MaxDelay: 2 * time.Hour}})
	if err := r.poll(t.Context()); err == nil {
		t.Fatal("failure lost")
	}
	if err := r.poll(t.Context()); err != nil || !slices.Equal(seen, []string{"bad-0", "good"}) {
		t.Fatal(seen, err)
	}
	var retry int64
	if err := o.db.QueryRow("SELECT retry_at FROM dove_outbox WHERE attempts=1").Scan(&retry); err != nil || time.Until(time.Unix(0, retry)) < 59*time.Minute {
		t.Fatal(time.Unix(0, retry), err)
	}
}

func TestBackoffGrowsToItsLimit(t *testing.T) {
	o := openOutbox(t)
	r := o.Relay(dove.NewMemory(), RelayConfig{Retry: resil.Retry{Delay: time.Minute}})
	if got := []time.Duration{r.backoff(1), r.backoff(3), r.backoff(4), r.backoff(40)}; !slices.Equal(got, []time.Duration{time.Minute, 4 * time.Minute, maxBackoff, maxBackoff}) {
		t.Fatal(got)
	}
	r = o.Relay(dove.NewMemory(), RelayConfig{Retry: resil.Retry{Delay: time.Minute, MaxDelay: time.Hour}})
	if got := r.backoff(6); got != 32*time.Minute {
		t.Fatal(got)
	}
}

type deadLetters struct {
	mu   sync.Mutex
	msgs []dove.Message
	err  error
}

func (d *deadLetters) Publish(_ context.Context, ms ...dove.Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	d.msgs = append(d.msgs, ms...)
	return nil
}

// Permanent failures go to the dead-letter publisher at once, transient ones
// after MaxAttempts polls; either way the key's next message follows.
func TestDeadLetters(t *testing.T) {
	for _, test := range []struct {
		name  string
		err   error
		polls int
		code  string
	}{
		{"permanent", dove.Permanent(errs.New("no such topic", errs.Code.Attr("NO_TOPIC"))), 1, "NO_TOPIC"},
		{"unsupported", fmt.Errorf("delay: %w", dove.ErrUnsupported), 1, "DOVE_UNSUPPORTED"},
		{"exhausted", errors.New("timeout"), 3, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := openOutbox(t)
			stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "poison", Headers: map[string]string{"trace": "1"}}, dove.Message{Topic: "orders", Key: "k", ID: "next"})
			var seen []string
			dl := &deadLetters{}
			r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
				seen = append(seen, ms[0].ID)
				if ms[0].ID == "poison" {
					return test.err
				}
				return nil
			}), RelayConfig{MaxAttempts: 3, DeadLetter: dl, Retry: resil.Retry{Attempts: 1}})
			for range test.polls {
				if err := r.poll(t.Context()); !errors.Is(err, test.err) {
					t.Fatal(err)
				}
				execRelaySQL(t, o, "UPDATE dove_outbox SET retry_at=0")
			}
			if want := append(slices.Repeat([]string{"poison"}, test.polls), "next"); !slices.Equal(seen, want) {
				t.Fatalf("published %v, want %v", seen, want)
			}
			if len(dl.msgs) != 1 {
				t.Fatal(dl.msgs)
			}
			m := dl.msgs[0]
			if m.Topic != "orders.dlq" || m.ID != "poison" || m.Headers["trace"] != "1" || m.Headers["dove-original-topic"] != "orders" || m.Headers["dove-error"] != test.err.Error() || m.Headers["dove-attempt"] != fmt.Sprint(test.polls) {
				t.Fatalf("dead letter %+v", m)
			}
			if code, ok := m.Headers["dove-error-code"]; code != test.code || ok != (test.code != "") {
				t.Fatalf("error code %q", code)
			}
			var lastError string
			if err := o.db.QueryRow("SELECT last_error FROM dove_outbox WHERE sent IS NOT NULL AND attempts=?", test.polls).Scan(&lastError); err != nil || lastError != test.err.Error() {
				t.Fatal(lastError, err)
			}
			if pending(t, o) != 0 {
				t.Fatal("rows left")
			}
		})
	}
}

// A dead letter that its publisher refuses waits like any other failure.
func TestDeadLetterFailureRetries(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "poison"}, dove.Message{Topic: "orders", Key: "k", ID: "next"})
	dl := &deadLetters{err: errors.New("dead-letter stream missing")}
	var seen []string
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		seen = append(seen, ms[0].ID)
		return dove.Permanent(errors.New("rejected"))
	}), RelayConfig{DeadLetter: dl, DeadLetterTopic: func(string) string { return "dead" }, Retry: resil.Retry{Attempts: 1}})
	if err := r.poll(t.Context()); err == nil || !strings.Contains(err.Error(), "dead-letter stream missing") {
		t.Fatal(err)
	}
	if !slices.Equal(seen, []string{"poison"}) || pending(t, o) != 2 {
		t.Fatal(seen)
	}
	dl.err = nil
	execRelaySQL(t, o, "UPDATE dove_outbox SET retry_at=0")
	if err := r.poll(t.Context()); err == nil || len(dl.msgs) != 2 || dl.msgs[0].Topic != "dead" || dl.msgs[0].Headers["dove-attempt"] != "2" || dl.msgs[1].Headers["dove-attempt"] != "1" {
		t.Fatal(dl.msgs, err)
	}
}

// A dead letter's dove-error header is one line of at most 1 KiB, and an
// invalid dead-letter topic is refused at start.
func TestDeadLetterValidationAndHeader(t *testing.T) {
	o := openOutbox(t)
	dl := &deadLetters{}
	if err := o.Relay(dove.NewMemory(), RelayConfig{DeadLetter: dl, DeadLetterTopic: func(string) string { return "bad..topic" }}).Start(t.Context()); err == nil {
		t.Fatal("accepted invalid dead-letter topic")
	}
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "poison"})
	cause := dove.Permanent(errors.Join(errors.New("first\r\nsecond"), errors.New(strings.Repeat("坏", 400))))
	r := o.Relay(relaySinkFunc(func(context.Context, ...dove.Message) error { return cause }), RelayConfig{DeadLetter: dl, Retry: resil.Retry{Attempts: 1}})
	if err := r.poll(t.Context()); !errors.Is(err, cause) {
		t.Fatal(err)
	}
	if len(dl.msgs) != 1 {
		t.Fatal(dl.msgs)
	}
	if got, want := dl.msgs[0].Headers["dove-error"], "first  second "+strings.Repeat("坏", 336); got != want {
		t.Fatalf("header %q", got)
	}
}

// Without a dead-letter publisher a dead letter stays in the table, marked
// dead and logged; it no longer holds back its key, and cleanup keeps it.
func TestDeadLettersKeptInTheTable(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "poison"}, dove.Message{Topic: "orders", Key: "k", ID: "next"})
	var logs bytes.Buffer
	var seen []string
	long := strings.Repeat("é", maxError)
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		seen = append(seen, ms[0].ID)
		if ms[0].ID == "poison" {
			return dove.Permanent(errors.New(long))
		}
		return nil
	}), RelayConfig{Retention: time.Nanosecond, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	if err := r.poll(t.Context()); err == nil {
		t.Fatal("dead letter not reported")
	}
	if !slices.Equal(seen, []string{"poison", "next"}) || !strings.Contains(logs.String(), "dead letter kept in the table") || !strings.Contains(logs.String(), "message_id=poison") {
		t.Fatal(seen, logs.String())
	}
	if err := r.cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	var lastError string
	if err := o.db.QueryRow("SELECT last_error FROM dove_outbox WHERE dead IS NOT NULL AND sent IS NULL").Scan(&lastError); err != nil || len(lastError) > maxError || !strings.HasPrefix(long, lastError) {
		t.Fatal(len(lastError), err)
	}
	if err := r.poll(t.Context()); err != nil || len(seen) != 2 {
		t.Fatal("dead letter published again", seen, err)
	}
}

// A relay that stops while publishing marks what it published, releases
// the lane and records nothing about the interrupted message.
func TestStopDuringPublication(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"}, dove.Message{Topic: "orders", Key: "k", ID: "2"})
	ctx, cancel := context.WithCancel(t.Context())
	r := o.Relay(relaySinkFunc(func(ctx context.Context, ms ...dove.Message) error {
		if ms[0].ID == "1" {
			return nil
		}
		cancel()
		return ctx.Err()
	}), RelayConfig{})
	if err := r.poll(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var sent, attempts int
	var expires int64
	if err := o.db.QueryRow("SELECT COUNT(sent), SUM(attempts) FROM dove_outbox").Scan(&sent, &attempts); err != nil || sent != 1 || attempts != 0 {
		t.Fatal(sent, attempts, err)
	}
	if err := o.db.QueryRow("SELECT expires FROM dove_outbox_lanes WHERE lane=?", laneOf("k")).Scan(&expires); err != nil || expires != 0 {
		t.Fatal(expires, err)
	}
}

// A business transaction holding a lane longer than the relay waits makes
// the relay skip the lane for this poll.
func TestClaimGivesUpOnALockedLane(t *testing.T) {
	o := openOutbox(t)
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"})
	tx := begin(t, o)
	if err := o.Publisher(tx).Publish(t.Context(), dove.Message{Topic: "orders", Key: "k", ID: "2"}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	r := o.Relay(relaySinkFunc(func(context.Context, ...dove.Message) error { calls++; return nil }), RelayConfig{Interval: time.Millisecond})
	start := time.Now()
	if res, err := r.forwardLane(t.Context(), laneOf("k"), 10); err != nil || res.done != 0 || calls != 0 {
		t.Fatal(res, calls, err)
	}
	if d := time.Since(start); d < time.Second/2 || d > 4*time.Second {
		t.Fatalf("waited %v", d)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if res, err := r.forwardLane(t.Context(), laneOf("k"), 10); err != nil || res.done != 2 || calls != 2 {
		t.Fatal(res, calls, err)
	}
}

func TestSettleErrors(t *testing.T) {
	o := openOutbox(t)
	r := o.Relay(dove.NewMemory(), RelayConfig{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := r.settle(ctx, 0, "x", nil); err == nil {
		t.Fatal("cancelled settlement")
	}
	execRelaySQL(t, o, "INSERT INTO dove_outbox_lanes(lane, owner, expires) VALUES (0, 'x', 1)")
	execRelaySQL(t, o, "CREATE TRIGGER fail_retry BEFORE UPDATE OF retry_at ON dove_outbox BEGIN SELECT RAISE(ABORT,'retry failed'); END")
	stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"})
	if err := r.settle(t.Context(), 0, "x", []outcome{{seq: 1, attempts: 1, err: errors.New("x"), retry: time.Now()}}); err == nil {
		t.Fatal("failed retry update")
	}
	execRelaySQL(t, o, "DROP TABLE dove_outbox_lanes")
	if err := r.settle(t.Context(), 0, "x", nil); err == nil {
		t.Fatal("missing lane table")
	}
	if err := o.Relay(nil, RelayConfig{Lease: -1}).Start(t.Context()); err == nil {
		t.Fatal("negative lease")
	}
	if err := o.Relay(dove.NewMemory(), RelayConfig{MaxAttempts: -1}).Start(t.Context()); err == nil {
		t.Fatal("negative attempts")
	}
}

// A row that the publishing time runs out on after earlier rows of the
// batch took it is not a failed attempt, so a slow broker makes no dead
// letters; the next poll publishes it.
func TestPublicationBudgetIsNotAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		stageForRelay(t, o, dove.Message{Topic: "orders", Key: "k", ID: "1"}, dove.Message{Topic: "orders", Key: "k", ID: "2"})
		r := o.Relay(relaySinkFunc(func(ctx context.Context, ms ...dove.Message) error {
			if ms[0].ID == "1" {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}), RelayConfig{Lease: 200 * time.Millisecond, MaxAttempts: 1, Retry: resil.Retry{Attempts: 1}})
		if err := r.poll(t.Context()); err != nil {
			t.Fatal(err)
		}
		var sent, attempts, dead int
		var retry int64
		if err := o.db.QueryRow("SELECT COUNT(sent), SUM(attempts), COUNT(dead), MAX(retry_at) FROM dove_outbox").Scan(&sent, &attempts, &dead, &retry); err != nil || sent != 1 || attempts != 0 || dead != 0 || retry != 0 {
			t.Fatalf("sent %d, attempts %d, dead %d, retry_at %d, %v", sent, attempts, dead, retry, err)
		}
	})
}
