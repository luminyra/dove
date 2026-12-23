package outbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
)

// A backlog larger than BatchSize is forwarded poll after poll, without
// Interval between them, each key in order.
func TestBacklogDoesNotWait(t *testing.T) {
	for _, concurrency := range []int{1, 4} {
		t.Run(fmt.Sprint("concurrency ", concurrency), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := openOutbox(t)
				const n = 90
				keys := keysInLanes(4)
				for i := range n {
					// Two of three messages crowd one lane.
					key := keys[0]
					if i%3 == 0 {
						key = keys[1+i%9/3]
					}
					stageForRelay(t, o, dove.Message{Topic: "t", Key: key, ID: fmt.Sprintf("%03d", i)})
				}
				seen := make(chan dove.Message, n)
				r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
					seen <- ms[0]
					return nil
				}), RelayConfig{Interval: time.Hour, BatchSize: 8, Concurrency: concurrency})
				start := time.Now()
				if err := r.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = r.Close() }()
				last := map[string]string{}
				for range n {
					msg := <-seen
					if msg.ID <= last[msg.Key] {
						t.Fatalf("%s after %s", msg.ID, last[msg.Key])
					}
					last[msg.Key] = msg.ID
				}
				if d := time.Since(start); d > time.Minute {
					t.Fatalf("drained after %v", d)
				}
			})
		})
	}
}

// With nothing published, a full batch starts no further poll: an outage
// neither spins nor turns the backlog into dead letters faster than
// BatchSize an Interval.
func TestFailingBacklogWaits(t *testing.T) {
	for name, failure := range map[string]error{"transient": errors.New("broker down"), "permanent": dove.Permanent(errors.New("refused"))} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				o := openOutbox(t)
				for i := range 200 {
					stageForRelay(t, o, dove.Message{Topic: "t", ID: fmt.Sprint(i)})
				}
				var tries atomic.Int32
				var down atomic.Bool
				down.Store(true)
				r := o.Relay(relaySinkFunc(func(context.Context, ...dove.Message) error {
					tries.Add(1)
					if down.Load() {
						return failure
					}
					return nil
				}), RelayConfig{Interval: time.Second, BatchSize: 10})
				if err := r.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = r.Close() }()
				time.Sleep(4*time.Second + time.Second/2)
				synctest.Wait()
				// Without a budget for failures, each poll tries every lane.
				polls := 5
				if n := int(tries.Load()); n == 0 || name == "permanent" && n > polls*10 || n > 200 {
					t.Fatalf("%d attempts in %d polls", n, polls)
				}
				down.Store(false)
				time.Sleep(10 * time.Minute)
				synctest.Wait()
				if n := pending(t, o); n != 0 {
					t.Fatalf("%d left after recovery", n)
				}
			})
		})
	}
}

// A key that cannot be published does not slow down the others' backlog.
func TestBacklogPassesAFailingKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		keys := sameLane(2)
		for i := range 60 {
			stageForRelay(t, o, dove.Message{Topic: "t", Key: keys[i%2], ID: fmt.Sprintf("%02d", i)})
		}
		var good []string
		done := make(chan struct{})
		r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
			if ms[0].Key == keys[1] {
				return errors.New("refused for now")
			}
			if good = append(good, ms[0].ID); len(good) == 30 {
				close(done)
			}
			return nil
		}), RelayConfig{Interval: time.Hour, BatchSize: 10})
		start := time.Now()
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		<-done
		if d := time.Since(start); d > time.Minute || !slices.IsSorted(good) {
			t.Fatal(d, good)
		}
	})
}

// A message staged and announced by Wake while a backlog drains is found at
// the next poll, though its lane was empty when the backlog was discovered.
func TestWakeDuringBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		keys := keysInLanes(2)
		for i := range 40 {
			stageForRelay(t, o, dove.Message{Topic: "t", Key: keys[0], ID: fmt.Sprint(i)})
		}
		n, late := 0, make(chan int, 1)
		r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
			if n++; n == 5 {
				stageForRelay(t, o, dove.Message{Topic: "t", Key: keys[1], ID: "late"})
				o.Wake()
			}
			if ms[0].ID == "late" {
				late <- n
			}
			return nil
		}), RelayConfig{Interval: time.Hour, BatchSize: 10})
		if err := r.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close() }()
		if at := <-late; at > 41 {
			t.Fatal(at)
		}
	})
}
