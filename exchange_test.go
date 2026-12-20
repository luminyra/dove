package dove_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
	"github.com/luminyra/errs"
)

func TestExchangeContract(t *testing.T) {
	dovetest.RunRequest(t, func(*testing.T) dove.RequestBroker { return dove.NewExchange(dove.ExchangeConfig{}) })
}

func echo(_ context.Context, req dove.Message) (dove.Message, error) {
	return dove.Message{Payload: req.Payload}, nil
}

func TestExchangeReceivers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		x := dove.NewExchange(dove.ExchangeConfig{Pending: 1, MaxPayload: 64})
		defer x.Close()
		calls, err := x.Answer("svc", "")
		if err != nil {
			t.Fatal(err)
		}
		var parent *dove.Exchange
		if !calls.As(&parent) || parent != x || calls.As(new(int)) || x.System() != "memory" {
			t.Fatal("receiver did not expose its broker")
		}
		// Headers count toward the limit.
		_, err = x.Request(ctx, dove.Message{Topic: "svc", Headers: map[string]string{"h": strings.Repeat("x", 64)}})
		if !errors.Is(err, dove.ErrTooLarge) {
			t.Fatalf("Request with oversized headers = %v", err)
		}
		// A full buffer drops the request, whose requester waits out its context.
		for range 2 {
			go func() {
				short, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				_, _ = x.Request(short, dove.Message{Topic: "svc"})
			}()
		}
		synctest.Wait()
		_, err = calls.Receive(ctx)
		if n, ok := dove.DropCount.From(err); !errors.Is(err, dove.ErrDropped) || !ok || n != 1 {
			t.Fatalf("Receive = %v, dropped %d", err, n)
		}
		call, err := calls.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := call.Message().Headers["dove-reply-to"]; ok {
			t.Fatal("the request kept the exchange's reply header")
		}
		time.Sleep(2 * time.Second)
		// The requester gave up; the reply is discarded.
		if err := call.Reply(ctx, dove.Message{Payload: []byte("late")}); err != nil {
			t.Fatal(err)
		}
		requireNoErr(t, calls.Drain())
		if _, err := calls.Receive(ctx); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Receive after Drain = %v", err)
		}
	})
}

func TestExchangeCloseUnblocksRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := dove.NewExchange(dove.ExchangeConfig{})
		if _, err := x.Answer("svc", ""); err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() {
			_, err := x.Request(t.Context(), dove.Message{Topic: "svc"})
			result <- err
		}()
		synctest.Wait()
		requireNoErr(t, x.Close())
		requireNoErr(t, x.Close())
		if err := <-result; !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("waiting Request after Close = %v", err)
		}
		if _, err := x.Request(t.Context(), dove.Message{Topic: "svc"}); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Request after Close = %v", err)
		}
	})
}

func TestReplyError(t *testing.T) {
	if dove.ReplyError(dove.Message{Headers: map[string]string{"other": "x"}}) != nil {
		t.Fatal("a reply without an error header failed")
	}
	err := dove.ReplyError(dove.Message{Headers: map[string]string{dove.HeaderError: "broken", dove.HeaderErrorPublic: "Try again."}})
	public, _ := errs.Public.From(err)
	if _, ok := errs.Code.From(err); ok || public != "Try again." || !errors.Is(err, dove.ErrRemote) || errors.Is(err, dove.ErrNoResponders) {
		t.Fatalf("ReplyError = %v", err)
	}
}

func requireNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// fakeCalls is a CallReceiver that replays scripted Receive results.
type fakeCalls struct {
	mu       sync.Mutex
	results  []error
	drainErr error
	replyErr error
	closed   atomic.Bool
	replies  chan dove.Message
}

type fakeCall struct{ c *fakeCalls }

func (c fakeCall) Message() dove.Message { return dove.Message{ID: "m", Topic: "svc"} }
func (c fakeCall) Reply(_ context.Context, m dove.Message) error {
	c.c.replies <- m
	return c.c.replyErr
}

func (f *fakeCalls) Receive(ctx context.Context) (dove.Call, error) {
	f.mu.Lock()
	if len(f.results) > 0 {
		err := f.results[0]
		f.results = f.results[1:]
		f.mu.Unlock()
		if err == nil {
			return fakeCall{f}, nil
		}
		return nil, err
	}
	f.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}
func (f *fakeCalls) Describe() dove.SourceInfo { return dove.SourceInfo{System: "fake"} }
func (f *fakeCalls) As(any) bool               { return false }
func (f *fakeCalls) Drain() error              { return f.drainErr }
func (f *fakeCalls) Close() error              { f.closed.Store(true); return nil }

func TestResponderReceiveFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		f := &fakeCalls{results: []error{dove.Dropped(3), errors.New("flaky"), nil, io.ErrClosedPipe}, replies: make(chan dove.Message, 1)}
		var dropped int
		r := dove.NewResponder(f, func(ctx context.Context, req dove.Message) (dove.Message, error) {
			info, _ := dove.FromContext(ctx)
			return dove.Message{Payload: []byte(info.Topic)}, nil
		}, dove.ResponderConfig{
			OnDrop: func(_ context.Context, n int) { dropped = n },
			Logger: slog.New(slog.NewTextHandler(&logs, nil)),
		})
		requireNoErr(t, r.Start(t.Context()))
		if err := r.Wait(); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Wait = %v", err)
		}
		// The receiver describes no subject, so the handler sees the request's.
		if reply := <-f.replies; string(reply.Payload) != "svc" || reply.Topic != "svc" {
			t.Fatalf("reply %+v", reply)
		}
		if dropped != 3 || !f.closed.Load() || !strings.Contains(logs.String(), "requests dropped") || !strings.Contains(logs.String(), "receive failed") {
			t.Fatalf("dropped %d, closed %v, logs:\n%s", dropped, f.closed.Load(), logs.String())
		}
	})
}

func TestResponderLifecycle(t *testing.T) {
	ctx := t.Context()
	bad := []struct {
		name  string
		calls dove.CallReceiver
		h     dove.ReplyHandler
		cfg   dove.ResponderConfig
	}{
		{"no receiver", nil, echo, dove.ResponderConfig{}},
		{"no handler", &fakeCalls{}, nil, dove.ResponderConfig{}},
		{"negative concurrency", &fakeCalls{}, echo, dove.ResponderConfig{Concurrency: -1}},
		{"negative timeout", &fakeCalls{}, echo, dove.ResponderConfig{HandlerTimeout: -1}},
		{"nil middleware", &fakeCalls{}, echo, dove.ResponderConfig{Middleware: []dove.Middleware{nil}}},
		{"nil handler from middleware", &fakeCalls{}, echo, dove.ResponderConfig{Middleware: []dove.Middleware{func(dove.Handler) dove.Handler { return nil }}}},
	}
	for _, tc := range bad {
		if err := dove.NewResponder(tc.calls, tc.h, tc.cfg).Start(ctx); err == nil {
			t.Errorf("%s: Start accepted the configuration", tc.name)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := dove.NewResponder(&fakeCalls{}, echo, dove.ResponderConfig{}).Start(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start with a cancelled context = %v", err)
	}
	// Stopping a responder that never started closes its receiver.
	f := &fakeCalls{}
	r := dove.NewResponder(f, echo, dove.ResponderConfig{})
	requireNoErr(t, r.Shutdown(ctx))
	requireNoErr(t, r.Close())
	requireNoErr(t, r.Wait())
	if !f.closed.Load() || r.Start(ctx) == nil {
		t.Fatal("a stopped responder left its receiver open or started")
	}
	// A failed Drain stops receiving at once.
	var logs bytes.Buffer
	f = &fakeCalls{drainErr: errors.New("drain refused")}
	r = dove.NewResponder(f, echo, dove.ResponderConfig{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	requireNoErr(t, r.Start(ctx))
	if r.Start(ctx) == nil {
		t.Fatal("started twice")
	}
	requireNoErr(t, r.Shutdown(ctx))
	requireNoErr(t, r.Shutdown(ctx))
	if !strings.Contains(logs.String(), "drain refused") || !f.closed.Load() {
		t.Fatalf("logs:\n%s", logs.String())
	}
	// Shutdown gives up when its context ends before the handlers do.
	release := make(chan struct{})
	f = &fakeCalls{results: []error{nil}, replies: make(chan dove.Message, 1)}
	started := make(chan struct{})
	r = dove.NewResponder(f, func(context.Context, dove.Message) (dove.Message, error) {
		close(started)
		<-release
		return dove.Message{}, nil
	}, dove.ResponderConfig{})
	requireNoErr(t, r.Start(ctx))
	<-started
	f.drainErr = errors.New("drain refused")
	short, cancelShort := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancelShort()
	if err := r.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v", err)
	}
	close(release)
	requireNoErr(t, r.Wait())
}

func TestResponderFailedReplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		f := &fakeCalls{results: []error{nil, errors.New("flaky")}, replyErr: errors.New("connection lost"), replies: make(chan dove.Message, 1)}
		r := dove.NewResponder(f, func(context.Context, dove.Message) (dove.Message, error) {
			return dove.Message{}, errors.New("")
		}, dove.ResponderConfig{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		requireNoErr(t, r.Start(t.Context()))
		if reply := <-f.replies; reply.Headers[dove.HeaderError] != "dove: request failed" {
			t.Fatalf("reply %+v", reply)
		}
		synctest.Wait() // The responder waits to retry the failed Receive.
		requireNoErr(t, r.Close())
		requireNoErr(t, r.Wait())
		if !strings.Contains(logs.String(), "reply failed") || !strings.Contains(logs.String(), "connection lost") {
			t.Fatalf("logs:\n%s", logs.String())
		}
	})
	if err := dove.NewResponder(nil, echo, dove.ResponderConfig{}).Close(); err != nil {
		t.Fatal(err)
	}
}

func TestResponderLostContext(t *testing.T) {
	f := &fakeCalls{results: []error{nil}, replies: make(chan dove.Message, 1)}
	ran := false
	r := dove.NewResponder(f, func(context.Context, dove.Message) (dove.Message, error) { ran = true; return dove.Message{}, nil }, dove.ResponderConfig{Middleware: []dove.Middleware{func(next dove.Handler) dove.Handler {
		return func(_ context.Context, m dove.Message) error { return next(context.Background(), m) }
	}}})
	requireNoErr(t, r.Start(t.Context()))
	defer r.Close()
	if reply := <-f.replies; ran || dove.ReplyError(reply) == nil {
		t.Fatal("invoked handler without reply slot")
	}
}

// A long error reaches the requester capped to one line, and an error reply
// that is still too large is replaced, instead of leaving the requester to
// wait out its context.
func TestResponderLongErrors(t *testing.T) {
	for _, tc := range []struct {
		max      int
		tooLarge bool
	}{{max: 2048}, {max: 600, tooLarge: true}} {
		synctest.Test(t, func(t *testing.T) {
			x := dove.NewExchange(dove.ExchangeConfig{MaxPayload: tc.max})
			defer x.Close()
			calls, err := x.Answer("svc", "")
			requireNoErr(t, err)
			r := dove.NewResponder(calls, func(context.Context, dove.Message) (dove.Message, error) {
				return dove.Message{}, errors.New(strings.Repeat("line\n", 1000))
			}, dove.ResponderConfig{Logger: slog.New(slog.DiscardHandler)})
			requireNoErr(t, r.Start(t.Context()))
			defer r.Close()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			_, err = x.Request(ctx, dove.Message{Topic: "svc"})
			if !errors.Is(err, dove.ErrRemote) || errors.Is(err, dove.ErrTooLarge) != tc.tooLarge {
				t.Fatalf("MaxPayload %d: Request = %v", tc.max, err)
			}
			if msg := err.Error(); len(msg) > 1024 || strings.Contains(msg, "\n") {
				t.Fatalf("MaxPayload %d: error of %d bytes: %q", tc.max, len(msg), msg[:min(len(msg), 40)])
			}
		})
	}
}
