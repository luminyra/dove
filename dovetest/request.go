package dovetest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
)

// oversized exceeds the payload limits of the in-process exchange and of a
// NATS server with its default or any common max_payload.
const oversized = 16 << 20

// RunRequest exercises a fresh RequestBroker for each case: a round trip
// with headers, queue groups, a missing responder, handler errors and
// panics carried back with their code, the requester's deadline, oversized
// requests and replies, and a Responder that drains or closes. The factory
// can register external cleanup with t.Cleanup.
func RunRequest(t *testing.T, newBroker func(t *testing.T) dove.RequestBroker) {
	t.Helper()
	run := func(name string, test func(*testing.T, context.Context, dove.RequestBroker)) {
		t.Run(name, func(t *testing.T) {
			b := newBroker(t)
			exercise := func(t *testing.T) {
				t.Cleanup(func() {
					if err := b.Close(); err != nil {
						t.Error(err)
					}
				})
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				test(t, ctx, b)
			}
			if _, ok := b.(*dove.Exchange); ok {
				synctest.Test(t, exercise)
			} else {
				exercise(t)
			}
		})
	}
	run("RoundTrip", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		calls := answer(t, b, "chat", "rpc")
		headers := map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "Im-User": "u1", "im-command": "send"}
		seen := make(chan dove.HandlerInfo, 1)
		respond(t, ctx, calls, func(ctx context.Context, req dove.Message) (dove.Message, error) {
			info, _ := dove.FromContext(ctx)
			seen <- info
			if req.ID != "r1" || req.Topic != "chat" || req.Key != "conv-7" || string(req.Payload) != "hello" || !maps.Equal(req.Headers, headers) {
				return dove.Message{}, fmt.Errorf("request arrived as %+v", req)
			}
			return dove.Message{Payload: []byte("re:hello"), Headers: map[string]string{"Im-Status": "ok", dove.HeaderError: "forged"}}, nil
		}, dove.ResponderConfig{})
		reply, err := b.Request(ctx, dove.Message{Topic: "chat", ID: "r1", Key: "conv-7", Payload: []byte("hello"), Headers: maps.Clone(headers)})
		requireOK(t, err)
		if string(reply.Payload) != "re:hello" || reply.ID == "" || reply.Time.IsZero() || reply.Topic != "chat" ||
			!maps.Equal(reply.Headers, map[string]string{"Im-Status": "ok"}) {
			t.Fatalf("reply %+v", reply)
		}
		described := calls.Describe()
		if info := <-seen; info.Topic != "chat" || info.Group != "rpc" || info.MessageID != "r1" || info.Attempt != 1 || info.System == "" ||
			described != (dove.SourceInfo{System: info.System, Topic: "chat", Group: "rpc"}) {
			t.Fatalf("handler info = %+v, Describe = %+v", info, described)
		}
		// The requester stamps a request without an ID.
		reply, err = b.Request(ctx, dove.Message{Topic: "chat", Payload: []byte("again")})
		if _, ok := errs.Code.From(err); !errors.Is(err, dove.ErrRemote) || ok {
			t.Fatalf("second Request = %+v, %v", reply, err)
		}
		<-seen
	})
	run("Group", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		// A receiver without a group sees every request but never replies.
		observer := answer(t, b, "chat", "")
		var handled atomic.Int64
		for i := range 2 {
			respond(t, ctx, answer(t, b, "chat", "rpc"), func(_ context.Context, req dove.Message) (dove.Message, error) {
				handled.Add(1)
				return dove.Message{Payload: fmt.Appendf(nil, "%s by %d", req.ID, i)}, nil
			}, dove.ResponderConfig{})
		}
		const n = 6
		for i := range n {
			reply, err := b.Request(ctx, dove.Message{Topic: "chat", ID: fmt.Sprint(i)})
			requireOK(t, err)
			if !strings.HasPrefix(string(reply.Payload), fmt.Sprint(i)+" by ") {
				t.Fatalf("request %d answered with %q", i, reply.Payload)
			}
		}
		for i := range n {
			call, err := observer.Receive(ctx)
			requireOK(t, err)
			if call.Message().ID != fmt.Sprint(i) {
				t.Fatalf("observer received %q, want %d", call.Message().ID, i)
			}
		}
		time.Sleep(quiet)
		if got := handled.Load(); got != n {
			t.Fatalf("the group handled %d requests, want %d", got, n)
		}
	})
	run("NoResponders", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		_, err := b.Request(ctx, dove.Message{Topic: "nobody"})
		calls := answer(t, b, "chat", "rpc")
		requireOK(t, calls.Close())
		_, closed := b.Request(ctx, dove.Message{Topic: "chat"})
		if code, _ := errs.Code.From(err); !errors.Is(err, dove.ErrNoResponders) || code != "DOVE_NO_RESPONDERS" || !errors.Is(closed, dove.ErrNoResponders) {
			t.Fatalf("Request without responders = %v; after the responder closed = %v", err, closed)
		}
	})
	run("Errors", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		var observed []string
		var mu sync.Mutex
		observe := func(next dove.Handler) dove.Handler {
			return func(ctx context.Context, m dove.Message) error {
				err := next(ctx, m)
				mu.Lock()
				observed = append(observed, fmt.Sprint(m.ID, ":", err != nil))
				mu.Unlock()
				return err
			}
		}
		respond(t, ctx, answer(t, b, "orders", "rpc"), func(_ context.Context, req dove.Message) (dove.Message, error) {
			switch req.ID {
			case "coded":
				return dove.Message{}, errs.Wrap(errs.New("order 7 not found", errs.Code.Attr("ORDER_MISSING")), "load order",
					errs.Code.Attr("NOT_FOUND"), errs.Public.Attr("We could not find that order."))
			case "plain":
				return dove.Message{Payload: []byte("ignored")}, errors.New("database down")
			case "panic":
				panic("handler bug")
			}
			return dove.Message{Payload: []byte("fine")}, nil
		}, dove.ResponderConfig{Middleware: []dove.Middleware{observe}})
		_, err := b.Request(ctx, dove.Message{Topic: "orders", ID: "coded"})
		code, _ := errs.Code.From(err)
		public, _ := errs.Public.From(err)
		if !errors.Is(err, dove.ErrRemote) || errors.Is(err, dove.ErrTooLarge) || code != "NOT_FOUND" ||
			public != "We could not find that order." || err.Error() != "load order: order 7 not found" {
			t.Fatalf("coded failure = %v (code %q, public %q)", err, code, public)
		}
		_, plain := b.Request(ctx, dove.Message{Topic: "orders", ID: "plain"})
		_, panicked := b.Request(ctx, dove.Message{Topic: "orders", ID: "panic"})
		if _, ok := errs.Code.From(plain); !errors.Is(plain, dove.ErrRemote) || ok || plain.Error() != "database down" ||
			!errors.Is(panicked, dove.ErrRemote) || !strings.Contains(panicked.Error(), "handler bug") {
			t.Fatalf("plain failure = %v; panic = %v", plain, panicked)
		}
		reply, err := b.Request(ctx, dove.Message{Topic: "orders", ID: "fine"})
		if err != nil || string(reply.Payload) != "fine" {
			t.Fatalf("Request after failures = %+v, %v", reply, err)
		}
		mu.Lock()
		defer mu.Unlock()
		if strings.Join(observed, ",") != "coded:true,plain:true,fine:false" {
			t.Fatalf("middleware observed %v", observed)
		}
	})
	run("Deadline", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		release := make(chan struct{})
		respond(t, ctx, answer(t, b, "slow", "rpc"), func(_ context.Context, req dove.Message) (dove.Message, error) {
			if req.ID == "late" {
				<-release
			}
			return dove.Message{Payload: []byte(req.ID)}, nil
		}, dove.ResponderConfig{Concurrency: 2})
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		_, late := b.Request(short, dove.Message{Topic: "slow", ID: "late"})
		close(release)
		// The late reply reaches no one; the next request gets its own.
		reply, err := b.Request(ctx, dove.Message{Topic: "slow", ID: "next"})
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, early := b.Request(cancelled, dove.Message{Topic: "slow"})
		if !errors.Is(late, context.DeadlineExceeded) || err != nil || string(reply.Payload) != "next" || !errors.Is(early, context.Canceled) {
			t.Fatalf("Request past its deadline = %v; next = %+v, %v; with a cancelled context = %v", late, reply, err, early)
		}
	})
	run("TooLarge", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		respond(t, ctx, answer(t, b, "blob", "rpc"), func(_ context.Context, req dove.Message) (dove.Message, error) {
			if req.ID == "big" {
				return dove.Message{Payload: make([]byte, oversized)}, nil
			}
			return dove.Message{Payload: []byte("small")}, nil
		}, dove.ResponderConfig{})
		_, big := b.Request(ctx, dove.Message{Topic: "blob", Payload: make([]byte, oversized)})
		_, err := b.Request(ctx, dove.Message{Topic: "blob", ID: "big"})
		reply, after := b.Request(ctx, dove.Message{Topic: "blob"})
		if code, _ := errs.Code.From(err); !errors.Is(big, dove.ErrTooLarge) || errors.Is(big, dove.ErrRemote) ||
			!errors.Is(err, dove.ErrTooLarge) || !errors.Is(err, dove.ErrRemote) || code != "DOVE_TOO_LARGE" || after != nil || string(reply.Payload) != "small" {
			t.Fatalf("oversized Request = %v; oversized reply = %v; next = %+v, %v", big, err, reply, after)
		}
	})
	run("Shutdown", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		release := make(chan struct{})
		started := make(chan struct{}, 2)
		responder := dove.NewResponder(answer(t, b, "chat", "rpc"), func(_ context.Context, req dove.Message) (dove.Message, error) {
			started <- struct{}{}
			<-release
			return dove.Message{Payload: []byte(req.ID)}, nil
		}, dove.ResponderConfig{})
		requireOK(t, responder.Start(ctx))
		replies := make(chan string, 2)
		for _, id := range []string{"first", "buffered"} {
			go func() {
				reply, err := b.Request(ctx, dove.Message{Topic: "chat", ID: id})
				if err != nil {
					replies <- err.Error()
					return
				}
				replies <- string(reply.Payload)
			}()
		}
		<-started
		time.Sleep(quiet) // Let the second request reach the receiver's buffer.
		shutdown := make(chan error, 1)
		go func() { shutdown <- responder.Shutdown(ctx) }()
		time.Sleep(10 * time.Millisecond)
		close(release)
		requireOK(t, <-shutdown)
		requireOK(t, responder.Wait())
		got := map[string]bool{<-replies: true, <-replies: true}
		if _, err := b.Request(ctx, dove.Message{Topic: "chat"}); !got["first"] || !got["buffered"] || !errors.Is(err, dove.ErrNoResponders) {
			t.Fatalf("drained responder answered %v; Request after Shutdown = %v", got, err)
		}
	})
	run("Close", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		cancelled := make(chan struct{})
		responder := dove.NewResponder(answer(t, b, "chat", "rpc"), func(ctx context.Context, _ dove.Message) (dove.Message, error) {
			<-ctx.Done()
			close(cancelled)
			return dove.Message{}, ctx.Err()
		}, dove.ResponderConfig{})
		requireOK(t, responder.Start(ctx))
		result := make(chan error, 1)
		go func() {
			_, err := b.Request(ctx, dove.Message{Topic: "chat"})
			result <- err
		}()
		time.Sleep(quiet)
		requireOK(t, responder.Close())
		<-cancelled
		requireOK(t, responder.Wait())
		if err := <-result; !errors.Is(err, dove.ErrRemote) && !errors.Is(err, context.Canceled) {
			t.Fatalf("Request whose handler was cancelled = %v", err)
		}
		blocked := answer(t, b, "other", "")
		received := make(chan error, 1)
		go func() {
			_, err := blocked.Receive(ctx)
			received <- err
		}()
		time.Sleep(10 * time.Millisecond)
		requireOK(t, b.Close())
		_, answerErr := b.Answer("chat", "rpc")
		_, requestErr := b.Request(ctx, dove.Message{Topic: "chat"})
		if err := <-received; !errors.Is(err, io.ErrClosedPipe) || requestErr == nil || answerErr == nil {
			t.Fatalf("blocked Receive after broker Close = %v; closed broker accepted a request (%v) or a receiver (%v)", err, requestErr, answerErr)
		}
	})
	run("Refusals", func(t *testing.T, ctx context.Context, b dove.RequestBroker) {
		_, delayed := b.Request(ctx, dove.Message{Topic: "chat", DeliverAt: time.Now().Add(time.Hour)})
		_, empty := b.Request(ctx, dove.Message{})
		_, answerErr := b.Answer("", "")
		if !errors.Is(delayed, dove.ErrUnsupported) || empty == nil || answerErr == nil {
			t.Fatalf("delayed Request = %v; refusals of a missing subject incomplete (Request = %v, Answer = %v)", delayed, empty, answerErr)
		}
	})
}

func answer(t *testing.T, b dove.RequestBroker, subject, group string) dove.CallReceiver {
	t.Helper()
	calls, err := b.Answer(subject, group)
	requireOK(t, err)
	t.Cleanup(func() { _ = calls.Close() })
	return calls
}

// respond starts a Responder that stops when the test ends.
func respond(t *testing.T, ctx context.Context, calls dove.CallReceiver, h dove.ReplyHandler, cfg dove.ResponderConfig) {
	t.Helper()
	r := dove.NewResponder(calls, h, cfg)
	requireOK(t, r.Start(ctx))
	t.Cleanup(func() {
		_ = r.Close()
		_ = r.Wait()
	})
}
