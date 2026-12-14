package dove_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
)

func TestDirectContract(t *testing.T) {
	dovetest.RunDirect(t, func(*testing.T) dove.DirectBroker { return dove.NewDirect(dove.DirectConfig{}) })
}

func TestDirectDropsWhenFull(t *testing.T) {
	ctx := t.Context()
	d := dove.NewDirect(dove.DirectConfig{Pending: 2})
	defer d.Close()
	r, err := d.Listen("node-1", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"1", "2", "3", "4"} {
		if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	_, err = r.Receive(ctx)
	if n, ok := dove.DropCount.From(err); !errors.Is(err, dove.ErrDropped) || !ok || n != 2 {
		t.Fatalf("Receive = %v, dropped %d", err, n)
	}
	for _, id := range []string{"1", "2"} {
		if m, err := r.Receive(ctx); err != nil || m.ID != id {
			t.Fatalf("Receive = %+v, %v; want %s", m, err, id)
		}
	}
	var parent *dove.Direct
	if !r.As(&parent) || parent != d || r.As(new(int)) || d.System() != "memory" {
		t.Fatal("receiver did not expose its broker")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.Receive(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Receive with a cancelled context = %v", err)
	}
	if err := d.Publish(cancelled, dove.Message{Topic: "node-1"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Publish with a cancelled context = %v", err)
	}
}

func TestDirectGroupsTakeTurns(t *testing.T) {
	ctx := t.Context()
	d := dove.NewDirect(dove.DirectConfig{})
	defer d.Close()
	var rs []dove.Receiver
	for range 2 {
		r, err := d.Listen("node-1", "push")
		if err != nil {
			t.Fatal(err)
		}
		rs = append(rs, r)
	}
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range [][]string{{"a", "c"}, {"b", "d"}} {
		for _, id := range want {
			if m, err := rs[i].Receive(ctx); err != nil || m.ID != id {
				t.Fatalf("member %d received %+v, %v; want %s", i, m, err, id)
			}
		}
	}
	// A closed member leaves the turns to the others.
	if err := rs[0].Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: "e"}); err != nil {
		t.Fatal(err)
	}
	if m, err := rs[1].Receive(ctx); err != nil || m.ID != "e" {
		t.Fatalf("remaining member received %+v, %v", m, err)
	}
	if err := rs[1].Drain(); err != nil {
		t.Fatal(err)
	}
	if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: "nobody"}); err != nil {
		t.Fatalf("Publish without receivers = %v", err)
	}
}

func TestInboxReportsDrops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		d := dove.NewDirect(dove.DirectConfig{Pending: 1})
		defer d.Close()
		r, err := d.Listen("node-1", "")
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		var handled []string
		var dropped int
		var logs bytes.Buffer
		inbox := dove.NewInbox(r, func(_ context.Context, m dove.Message) error {
			<-release
			handled = append(handled, m.ID)
			return nil
		}, dove.InboxConfig{
			OnDrop: func(_ context.Context, n int) { dropped += n },
			Logger: slog.New(slog.NewTextHandler(&logs, nil)),
		})
		if err := inbox.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer inbox.Close()
		for _, id := range []string{"1", "2", "3", "4"} {
			if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: id}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait() // The handler holds 1, the buffer 2.
		}
		close(release)
		synctest.Wait()
		if strings.Join(handled, ",") != "1,2" || dropped != 2 || !strings.Contains(logs.String(), "dropped=2") {
			t.Fatalf("handled %v, dropped %d, logs %s", handled, dropped, logs.String())
		}
		if err := inbox.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestInboxShutdownHandlesBuffered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		d := dove.NewDirect(dove.DirectConfig{})
		defer d.Close()
		r, err := d.Listen("node-1", "")
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		var mu sync.Mutex
		var handled []string
		inbox := dove.NewInbox(r, func(_ context.Context, m dove.Message) error {
			<-release
			mu.Lock()
			handled = append(handled, m.ID)
			mu.Unlock()
			return nil
		}, dove.InboxConfig{Concurrency: 2, Ordering: dove.OrderByKey})
		if err := inbox.Start(ctx); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"1", "2", "3"} {
			if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: id, Key: "conv"}); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		done := make(chan error, 1)
		go func() { done <- inbox.Shutdown(ctx) }()
		synctest.Wait()
		if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: "late", Key: "conv"}); err != nil {
			t.Fatal(err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := inbox.Wait(); err != nil {
			t.Fatal(err)
		}
		if strings.Join(handled, ",") != "1,2,3" {
			t.Fatalf("handled %v", handled)
		}
		if err := inbox.Shutdown(ctx); err != nil {
			t.Fatalf("second Shutdown = %v", err)
		}
	})
}

func TestInboxContainsFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		d := dove.NewDirect(dove.DirectConfig{})
		defer d.Close()
		r, err := d.Listen("node-1", "")
		if err != nil {
			t.Fatal(err)
		}
		var logs bytes.Buffer
		var outer []error
		observe := func(next dove.Handler) dove.Handler {
			return func(ctx context.Context, m dove.Message) error {
				err := next(ctx, m)
				outer = append(outer, err)
				return err
			}
		}
		calls := 0
		inbox := dove.NewInbox(r, func(_ context.Context, m dove.Message) error {
			calls++
			switch m.ID {
			case "panic":
				panic("boom")
			case "fail":
				return dove.Permanent(errors.New("refused"))
			}
			return nil
		}, dove.InboxConfig{Middleware: []dove.Middleware{observe}, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err := inbox.Start(ctx); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"fail", "panic", "ok"} {
			if err := d.Publish(ctx, dove.Message{Topic: "node-1", ID: id}); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if calls != 3 || len(outer) != 2 || outer[0] == nil || outer[1] != nil {
			t.Fatalf("calls %d, middleware saw %v", calls, outer)
		}
		if got := strings.Count(logs.String(), "direct message failed"); got != 2 {
			t.Fatalf("logged %d failures: %s", got, logs.String())
		}
		if err := inbox.Close(); err != nil {
			t.Fatal(err)
		}
		if err := inbox.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

// scriptedReceiver returns the scripted results, then blocks until closed.
type scriptedReceiver struct {
	results  []error
	closed   chan struct{}
	drainErr error
}

func (s *scriptedReceiver) Receive(ctx context.Context) (dove.Message, error) {
	if len(s.results) > 0 {
		err := s.results[0]
		s.results = s.results[1:]
		return dove.Message{Topic: "node-1"}, err
	}
	select {
	case <-s.closed:
		return dove.Message{}, io.ErrClosedPipe
	case <-ctx.Done():
		return dove.Message{}, ctx.Err()
	}
}
func (s *scriptedReceiver) Describe() dove.SourceInfo { return dove.SourceInfo{Topic: "node-1"} }
func (s *scriptedReceiver) As(target any) bool {
	p, ok := target.(**scriptedReceiver)
	if ok {
		*p = s
	}
	return ok
}
func (s *scriptedReceiver) Drain() error { return s.drainErr }
func (s *scriptedReceiver) Close() error {
	select {
	case <-s.closed:
	default:
		close(s.closed)
	}
	return nil
}

func TestInboxReceiveErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		fatal := dove.Permanent(errors.New("connection closed"))
		r := &scriptedReceiver{results: []error{errors.New("transient"), fatal}, closed: make(chan struct{})}
		inbox := dove.NewInbox(r, func(context.Context, dove.Message) error { return nil }, dove.InboxConfig{Logger: slog.New(slog.DiscardHandler)})
		if err := inbox.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if err := inbox.Wait(); !errors.Is(err, fatal) {
			t.Fatalf("Wait = %v", err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		r := &scriptedReceiver{closed: make(chan struct{}), drainErr: errors.New("no drain")}
		var logs bytes.Buffer
		inbox := dove.NewInbox(r, func(context.Context, dove.Message) error { return nil }, dove.InboxConfig{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err := inbox.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if err := inbox.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logs.String(), "inbox drain failed") {
			t.Fatalf("logs %s", logs.String())
		}
	})
}

func TestInboxValidation(t *testing.T) {
	ctx := t.Context()
	d := dove.NewDirect(dove.DirectConfig{})
	defer d.Close()
	r, err := d.Listen("node-1", "")
	if err != nil {
		t.Fatal(err)
	}
	ok := func(context.Context, dove.Message) error { return nil }
	for name, inbox := range map[string]*dove.Inbox{
		"receiver":    dove.NewInbox(nil, ok, dove.InboxConfig{}),
		"handler":     dove.NewInbox(r, nil, dove.InboxConfig{}),
		"concurrency": dove.NewInbox(r, ok, dove.InboxConfig{Concurrency: -1}),
		"middleware":  dove.NewInbox(r, ok, dove.InboxConfig{Middleware: []dove.Middleware{nil}}),
	} {
		if err := inbox.Start(ctx); err == nil {
			t.Errorf("Start accepted a missing or invalid %s", name)
		}
	}
	inbox := dove.NewInbox(r, ok, dove.InboxConfig{})
	if err := inbox.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Receive(ctx); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Shutdown before Start left the receiver open: %v", err)
	}
	r2, err := d.Listen("node-2", "")
	if err != nil {
		t.Fatal(err)
	}
	started := dove.NewInbox(r2, ok, dove.InboxConfig{})
	if err := started.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := started.Start(ctx); err == nil {
		t.Fatal("started twice")
	}
	if err := started.Close(); err != nil {
		t.Fatal(err)
	}
	if err := started.Wait(); err != nil {
		t.Fatal(err)
	}
}
