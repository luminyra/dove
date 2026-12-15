package dove

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove/internal/lease"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

func TestDedupWindows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewMemoryDedup(2)
		if err != nil {
			t.Fatal(err)
		}
		var calls int
		handle := func(group string) Handler {
			return Dedup(s, DedupConfig{Group: group, TTL: time.Hour})(func(context.Context, Message) error { calls++; return nil })
		}
		eu, shop := handle("shop/eu"), handle("shop")
		for _, test := range []struct {
			h    Handler
			id   string
			want int
		}{{eu, "42", 1}, {eu, "42", 1}, {shop, "eu/42", 2}, {shop, "eu/42", 2}, {eu, "42", 2}, {shop, "43", 3}, {shop, "eu/42", 4}} {
			if err := test.h(t.Context(), Message{ID: test.id}); err != nil || calls != test.want {
				t.Fatal(test.id, err, calls)
			}
		}
		time.Sleep(time.Hour)
		if err := shop(t.Context(), Message{ID: "eu/42"}); err != nil || calls != 5 {
			t.Fatal(err, calls)
		}
		if err := shop(t.Context(), Message{}); err == nil {
			t.Fatal("empty ID")
		}
		if lease.Key("%2F", "42") == lease.Key("/", "42") {
			t.Fatal("escaped groups collided")
		}
	})
}

func TestLeaseExpiryAndFencing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := NewMemoryDedup(1)
		if err != nil {
			t.Fatal(err)
		}
		old, fresh := lease.Start(t.Context(), "", nil, time.Hour), lease.Start(t.Context(), "", nil, time.Hour)
		claim := func(ctx context.Context, key string, wantDone bool, wantErr error) {
			t.Helper()
			done, err := s.Claim(ctx, key, time.Second)
			if done != wantDone || !errors.Is(err, wantErr) {
				t.Fatalf("%s = %v,%v", key, done, err)
			}
		}
		claim(old, "a", false, nil)
		claim(fresh, "a", false, ErrInFlight)
		claim(fresh, "b", false, ErrInFlight)
		time.Sleep(time.Second)
		claim(fresh, "a", false, nil)
		if !errors.Is(s.Complete(old, "a", time.Minute), ErrInFlight) {
			t.Fatal("expired owner completed replacement lease")
		}
		if err := s.Release(old, "a"); err != nil {
			t.Fatal(err)
		}
		claim(old, "a", false, ErrInFlight)
		time.Sleep(time.Second)
		claim(fresh, "b", false, nil)
		if err := s.Complete(fresh, "b", time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := s.Complete(fresh, "b", time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := s.Release(old, "b"); err != nil {
			t.Fatal(err)
		}
		claim(old, "b", true, nil)
		code, ok := errs.Code.From(ErrInFlight)
		if !ok || code != "DOVE_IN_FLIGHT" {
			t.Fatal(code)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		claim(ctx, "x", false, context.Canceled)
		if !errors.Is(s.Release(ctx, "x"), context.Canceled) || !errors.Is(s.Complete(ctx, "x", time.Minute), context.Canceled) {
			t.Fatal("canceled settlement")
		}
	})
}

type brokenDedup struct{ claim, complete, release error }

func (s brokenDedup) Claim(context.Context, string, time.Duration) (bool, error) {
	return false, s.claim
}
func (s brokenDedup) Complete(context.Context, string, time.Duration) error { return s.complete }
func (s brokenDedup) Release(context.Context, string) error                 { return s.release }

func TestDedupFailures(t *testing.T) {
	s, err := NewMemoryDedup(0)
	if s != nil || err == nil {
		t.Fatal("invalid capacity")
	}
	s, _ = NewMemoryDedup(1)
	for _, cfg := range []DedupConfig{{Group: "orders", TTL: -1}, {Group: "orders", Lease: -1}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("invalid configuration accepted")
				}
			}()
			Dedup(s, cfg)
		}()
	}
	cfg := DedupConfig{Group: "payments"}
	fail := errors.New("unavailable")
	ok := func(context.Context, Message) error { return nil }
	for _, store := range []DedupStore{brokenDedup{claim: fail}, brokenDedup{complete: fail, release: fail}} {
		err := Dedup(store, cfg)(ok)(t.Context(), Message{ID: "a"})
		if !errors.Is(err, fail) {
			t.Fatal(err)
		}
	}
	msg := Message{ID: "retry"}
	if err := Dedup(s, cfg)(func(context.Context, Message) error { return fail })(t.Context(), msg); !errors.Is(err, fail) {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("panic lost")
			}
		}()
		_ = Dedup(s, cfg)(func(context.Context, Message) error { panic(fail) })(t.Context(), msg)
	}()
	if err := Dedup(s, cfg)(ok)(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
}

func TestDedupSettlesAfterHandlerContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := NewMemoryDedup(2)
		cfg := DedupConfig{Group: "g"}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		slow := Dedup(s, cfg)(func(ctx context.Context, _ Message) error { <-ctx.Done(); return ctx.Err() })
		if err := slow(ctx, Message{ID: "slow"}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		// The timed-out attempt released its lease for the next delivery.
		if done, err := s.Claim(t.Context(), lease.Key("g", "slow"), time.Minute); done || err != nil {
			t.Fatal(done, err)
		}
		ctx, cancel = context.WithCancel(t.Context())
		late := Dedup(s, cfg)(func(context.Context, Message) error { cancel(); return nil })
		if err := late(ctx, Message{ID: "late"}); err != nil {
			t.Fatal(err)
		}
		if done, err := s.Claim(t.Context(), lease.Key("g", "late"), time.Minute); !done || err != nil {
			t.Fatal(done, err)
		}
	})
}

func TestConsumerRetriesDedupAfterHandlerTimeout(t *testing.T) {
	for _, ordering := range []Ordering{OrderNone, OrderByKey} {
		synctest.Test(t, func(t *testing.T) {
			broker := NewMemory()
			src := testSubscribe(t, broker, "orders", "g")
			audit := testSubscribe(t, broker, "orders.dlq", "audit")
			store, _ := NewMemoryDedup(10)
			var calls int
			c := NewConsumer(src, func(ctx context.Context, _ Message) error {
				if calls++; calls == 1 {
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}, ConsumerConfig{
				HandlerTimeout: 50 * time.Millisecond, Ordering: ordering, DeadLetter: broker,
				Middleware: []Middleware{Dedup(store, DedupConfig{Group: "g"})},
			})
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			publish(t, broker, Message{Topic: "orders", ID: "m1"})
			time.Sleep(time.Minute)
			synctest.Wait()
			if err := c.Shutdown(t.Context()); err != nil || calls != 2 {
				t.Fatal(calls, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if ds, err := audit.Fetch(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("dead-lettered", ds[0].Message())
			}
			if ds, err := testSubscribe(t, broker, "orders", "g").Fetch(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("not acknowledged", ds[0].Message())
			}
		})
	}
}

func TestInFlightKeepsRetryBudget(t *testing.T) {
	for _, ordering := range []Ordering{OrderNone, OrderByKey} {
		for _, batch := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				broker := NewMemory()
				audit := testSubscribe(t, broker, "orders.dlq", "audit")
				var times []time.Time
				failure := func() error {
					times = append(times, time.Now())
					if len(times) <= 6 {
						return ErrInFlight
					}
					return nil
				}
				cfg := ConsumerConfig{MaxAttempts: 2, Ordering: ordering, DeadLetter: broker, Backoff: resil.Retry{Delay: time.Minute}}
				src := testSubscribe(t, broker, "orders", "g")
				c := NewConsumer(src, func(context.Context, Message) error { return failure() }, cfg)
				if batch {
					c = NewBatchConsumer(src, func(context.Context, []Message) error {
						if err := failure(); err != nil {
							return &BatchError{Failed: map[int]error{0: err}}
						}
						return nil
					}, BatchConfig{ConsumerConfig: cfg, MaxSize: 1})
				}
				if err := c.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				publish(t, broker, Message{Topic: "orders", ID: "42"})
				time.Sleep(10 * time.Minute)
				synctest.Wait()
				if err := c.Shutdown(t.Context()); err != nil || len(times) != 7 {
					t.Fatal(ordering, batch, len(times), err)
				}
				// The one-minute Backoff is capped while another holder's lease is live.
				for i := 1; i < len(times); i++ {
					if gap := times[i].Sub(times[i-1]); gap != maxRetryDelay {
						t.Fatalf("redelivery %d after %v", i, gap)
					}
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if ds, err := audit.Fetch(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("dead-lettered", ds[0].Message())
				}
			})
		}
	}
}

// Without a Group, Dedup takes the group that the consumer reports, and a
// delivery without either fails.
func TestDedupGroupFromHandlerInfo(t *testing.T) {
	s, _ := NewMemoryDedup(10)
	var keys []string
	h := Dedup(s, DedupConfig{})(func(ctx context.Context, _ Message) error {
		keys = append(keys, lease.ClaimKey(ctx))
		if DedupOwner(ctx) == "" {
			t.Error("no lease owner")
		}
		return nil
	})
	c := &Consumer{sourceInfo: SourceInfo{Group: "pay/eu"}}
	ctx := c.handlerContext(t.Context(), "orders", "1", 1)
	for range 2 {
		if err := h(ctx, Message{ID: "1"}); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(keys, []string{"pay%2Feu/1"}) {
		t.Fatal(keys)
	}
	if err := h(t.Context(), Message{ID: "2"}); err == nil || resil.IsStop(err) || !strings.Contains(err.Error(), "needs a group") {
		t.Fatal(err)
	}
	if DedupOwner(t.Context()) != "" {
		t.Fatal("owner outside a handler")
	}
}

func TestExpiredLeaseBeforeCompletedEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := NewMemoryDedup(3)
		ctx := t.Context()
		for _, key := range []string{"live", "expired", "done"} {
			ttl := time.Hour
			if key == "expired" {
				ttl = time.Second
			}
			if _, err := s.Claim(ctx, key, ttl); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Complete(ctx, "done", time.Hour); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if _, err := s.Claim(ctx, "next", time.Minute); err != nil {
			t.Fatal(err)
		}
		if done, err := s.Claim(ctx, "done", time.Hour); !done || err != nil {
			t.Fatal("evicted completed ID before expired lease")
		}
	})
}
