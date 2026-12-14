package outbox

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
)

// Wake makes a running relay poll at once, without waiting for Interval,
// also when it comes in during a poll, and forgets relays that stopped.
func TestWakePollsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		o.Wake() // No relay yet.
		var mu sync.Mutex
		var seen []string
		entered, release := make(chan struct{}), make(chan struct{})
		r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
			if ms[0].ID == "slow" {
				close(entered)
				<-release
			}
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, ms[0].ID)
			return nil
		}), RelayConfig{Interval: time.Hour})
		for range 3 {
			r.Wake() // Coalesces, and never blocks before Start.
		}
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		time.Sleep(time.Millisecond) // The first and the coalesced poll.
		synctest.Wait()
		start := time.Now()
		stageForRelay(t, o, dove.Message{Topic: "orders", Key: "a", ID: "first"})
		o.Wake()
		synctest.Wait()
		// A message committed during a poll goes out right after it.
		stageForRelay(t, o, dove.Message{Topic: "orders", Key: "b", ID: "slow"})
		o.Wake()
		<-entered
		stageForRelay(t, o, dove.Message{Topic: "orders", Key: "c", ID: "during"})
		o.Wake()
		o.Wake()
		close(release)
		synctest.Wait()
		mu.Lock()
		got := slices.Clone(seen)
		mu.Unlock()
		if !slices.Equal(got, []string{"first", "slow", "during"}) || time.Since(start) > time.Second {
			t.Fatal(got, time.Since(start))
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		o.mu.Lock()
		n := len(o.relays)
		o.mu.Unlock()
		if n != 0 {
			t.Fatalf("%d relays still registered", n)
		}
		o.Wake()
		r.Wake()
	})
}

// A running relay logs a failed poll and polls again after Interval.
func TestRelayLogsFailedPolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		var logs bytes.Buffer
		var mu sync.Mutex
		logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
			mu.Lock()
			defer mu.Unlock()
			return logs.Write(p)
		}), nil))
		execRelaySQL(t, o, "DROP TABLE dove_outbox")
		r := o.Relay(dove.NewMemory(), RelayConfig{Interval: time.Minute, Logger: logger})
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(time.Minute + time.Second)
		synctest.Wait()
		if err := r.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if n := strings.Count(logs.String(), "outbox: relay poll failed"); n != 2 {
			t.Fatal(logs.String())
		}
	})
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// A message due later is held until its DeliverAt, with the later messages
// of its key; its earlier messages, other keys and messages without a key
// go on.
func TestDeliverAtHoldsTheMessageAndItsKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		later := time.Now().Add(time.Hour)
		keys := sameLane(2)
		stageForRelay(t, o,
			dove.Message{Topic: "t", Key: keys[0], ID: "a1"},
			dove.Message{Topic: "t", Key: keys[0], ID: "a2", DeliverAt: later},
			dove.Message{Topic: "t", Key: keys[0], ID: "a3"},
			dove.Message{Topic: "t", Key: keys[1], ID: "b1"},
			dove.Message{Topic: "t", ID: "free-later", DeliverAt: later},
			dove.Message{Topic: "t", ID: "free-now"},
			dove.Message{Topic: "t", Key: "past", ID: "past", DeliverAt: time.Now().Add(-time.Hour)},
		)
		var seen []string
		r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
			if ms[0].DeliverAt.After(time.Now()) {
				t.Errorf("%s published early", ms[0].ID)
			}
			seen = append(seen, ms[0].ID)
			return nil
		}), RelayConfig{})
		if err := r.poll(t.Context()); err != nil {
			t.Fatal(err)
		}
		slices.Sort(seen)
		if !slices.Equal(seen, []string{"a1", "b1", "free-now", "past"}) {
			t.Fatal(seen)
		}
		// Waiting rows are neither claimed nor discovered again.
		seen = nil
		time.Sleep(time.Hour - time.Second)
		if err := r.poll(t.Context()); err != nil || len(seen) != 0 {
			t.Fatal(seen, err)
		}
		time.Sleep(time.Second)
		if err := r.poll(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(seen, []string{"a2", "a3", "free-later"}) || pending(t, o) != 0 {
			t.Fatal(seen)
		}
	})
}

func TestNotBefore(t *testing.T) {
	now := time.Now()
	for _, test := range []struct {
		at   time.Time
		want int64
	}{
		{time.Time{}, 0},
		{now, 0},
		{now.Add(-time.Hour), 0},
		{now.Add(time.Hour), now.Add(time.Hour).UnixNano()},
		{time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC), math.MaxInt64},
	} {
		if got := notBefore(test.at, now); got != test.want {
			t.Errorf("notBefore(%v) = %d, want %d", test.at, got, test.want)
		}
	}
}

// keysInLanes returns n keys in n different lanes.
func keysInLanes(n int) []string {
	var keys []string
	lanes := map[int]bool{}
	for i := 0; len(keys) < n; i++ {
		k := fmt.Sprintf("lane-key-%d", i)
		if !lanes[laneOf(k)] {
			lanes[laneOf(k)] = true
			keys = append(keys, k)
		}
	}
	return keys
}

// Concurrency forwards different lanes at the same time, each in order.
func TestConcurrencyForwardsLanesInParallel(t *testing.T) {
	o := openOutbox(t)
	keys := keysInLanes(3)
	for _, key := range keys {
		for i := range 3 {
			stageForRelay(t, o, dove.Message{Topic: "t", Key: key, ID: fmt.Sprint(key, "/", i)})
		}
	}
	var mu sync.Mutex
	order := map[string][]string{}
	var active, peak atomic.Int32
	arrived := make(chan struct{}, 3)
	all := make(chan struct{})
	var once sync.Once
	r := o.Relay(relaySinkFunc(func(ctx context.Context, ms ...dove.Message) error {
		n := active.Add(1)
		defer active.Add(-1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		select {
		case arrived <- struct{}{}:
			if len(arrived) == 3 {
				once.Do(func() { close(all) })
			}
		default:
		}
		select {
		case <-all:
		case <-ctx.Done():
			return ctx.Err()
		}
		mu.Lock()
		defer mu.Unlock()
		order[ms[0].Key] = append(order[ms[0].Key], ms[0].ID)
		return nil
	}), RelayConfig{Concurrency: 3, Lease: 10 * time.Second})
	if err := r.poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if peak.Load() != 3 {
		t.Fatalf("at most %d lanes at once", peak.Load())
	}
	for _, key := range keys {
		if want := []string{key + "/0", key + "/1", key + "/2"}; !slices.Equal(order[key], want) {
			t.Fatalf("%s: %v", key, order[key])
		}
	}
}

// The lanes in progress share BatchSize; a lane alone takes all of it.
func TestConcurrencySharesTheBatch(t *testing.T) {
	o := openOutbox(t)
	for _, key := range keysInLanes(10) {
		stageForRelay(t, o, dove.Message{Topic: "t", Key: key})
	}
	var n atomic.Int32
	sink := relaySinkFunc(func(context.Context, ...dove.Message) error { n.Add(1); return nil })
	r := o.Relay(sink, RelayConfig{BatchSize: 4, Concurrency: 3})
	if err := r.poll(t.Context()); err != nil || n.Load() != 4 {
		t.Fatal(n.Load(), err)
	}
	execRelaySQL(t, o, "DELETE FROM dove_outbox")
	n.Store(0)
	for i := range 10 {
		stageForRelay(t, o, dove.Message{Topic: "t", Key: "one", ID: fmt.Sprint(i)})
	}
	if err := o.Relay(sink, RelayConfig{BatchSize: 8, Concurrency: 4}).poll(t.Context()); err != nil || n.Load() != 8 {
		t.Fatal(n.Load(), err)
	}
	if err := o.Relay(sink, RelayConfig{Concurrency: -1}).Start(t.Context()); err == nil {
		t.Fatal("negative concurrency accepted")
	}
}

// A publisher that panics fails its lane; the other lanes go on.
func TestPanickingPublisherFailsItsLane(t *testing.T) {
	o := openOutbox(t)
	keys := keysInLanes(2)
	stageForRelay(t, o, dove.Message{Topic: "t", Key: keys[0], ID: "boom"}, dove.Message{Topic: "t", Key: keys[1], ID: "ok"})
	var ok atomic.Bool
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		if ms[0].ID == "boom" {
			panic("publisher bug")
		}
		ok.Store(true)
		return nil
	}), RelayConfig{Concurrency: 2})
	err := r.poll(t.Context())
	if err == nil || !strings.Contains(err.Error(), "publisher bug") || !ok.Load() {
		t.Fatal(err)
	}
}
