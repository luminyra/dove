package dove

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove/internal/lease"
	"github.com/luminyra/errs"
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
		old, fresh := lease.Start(t.Context(), nil, time.Hour), lease.Start(t.Context(), nil, time.Hour)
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
	for _, cfg := range []DedupConfig{{}, {Group: "orders", TTL: -1}, {Group: "orders", Lease: -1}} {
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
