package dovetest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
)

// quiet is how long RunDirect waits to confirm that no further message arrives.
const quiet = 200 * time.Millisecond

// RunDirect exercises a fresh DirectBroker for each case: delivery to the
// named inbox only, copies for every receiver without a group and one per
// group, publication order, draining, closing and an Inbox. Drops depend on
// buffer sizes that a transport configures, so it leaves them to the
// transport's own tests. The factory can register external cleanup with t.Cleanup.
func RunDirect(t *testing.T, newBroker func(t *testing.T) dove.DirectBroker) {
	t.Helper()
	run := func(name string, test func(*testing.T, context.Context, dove.DirectBroker)) {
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
			if _, ok := b.(*dove.Direct); ok {
				synctest.Test(t, exercise)
			} else {
				exercise(t)
			}
		})
	}
	run("RoundTrip", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		r := listen(t, b, "node-1", "")
		if info := r.Describe(); info.Topic != "node-1" || info.Group != "" || info.System == "" {
			t.Fatalf("Describe = %+v", info)
		}
		headers := map[string]string{"traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "Tenant": "west"}
		sent := time.Now().Add(-time.Minute).UTC().Truncate(time.Millisecond)
		send(t, ctx, b,
			dove.Message{Topic: "node-2", Payload: []byte("elsewhere")},
			dove.Message{Topic: "node-1", ID: "m1", Key: "conv-7", Payload: []byte("hi"), Headers: maps.Clone(headers), Time: sent},
			dove.Message{Topic: "node-1", Payload: []byte("stamped")},
		)
		m := receive(t, ctx, r)
		if m.ID != "m1" || m.Topic != "node-1" || m.Key != "conv-7" || string(m.Payload) != "hi" || !m.Time.Equal(sent) || !maps.Equal(m.Headers, headers) {
			t.Fatalf("received %+v", m)
		}
		if m = receive(t, ctx, r); m.ID == "" || m.Time.IsZero() || string(m.Payload) != "stamped" {
			t.Fatalf("publisher left the envelope empty: %+v", m)
		}
		silent(t, ctx, r)
	})
	run("FanOut", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		first, second := listen(t, b, "node-1", ""), listen(t, b, "node-1", "")
		other := listen(t, b, "node-2", "")
		send(t, ctx, b, dove.Message{Topic: "node-1", ID: "a"}, dove.Message{Topic: "node-2", ID: "b"})
		for _, r := range []dove.Receiver{first, second} {
			if m := receive(t, ctx, r); m.ID != "a" {
				t.Fatalf("node-1 received %q", m.ID)
			}
		}
		if m := receive(t, ctx, other); m.ID != "b" {
			t.Fatalf("node-2 received %q", m.ID)
		}
		for _, r := range []dove.Receiver{first, second, other} {
			silent(t, ctx, r)
		}
	})
	run("Group", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		all := listen(t, b, "node-1", "")
		members := []dove.Receiver{listen(t, b, "node-1", "push"), listen(t, b, "node-1", "push")}
		const n = 6
		for i := range n {
			send(t, ctx, b, dove.Message{Topic: "node-1", ID: fmt.Sprint(i)})
		}
		for i := range n {
			if m := receive(t, ctx, all); m.ID != fmt.Sprint(i) {
				t.Fatalf("ungrouped receiver got %q, want %d", m.ID, i)
			}
		}
		got := make(chan string, 2*n)
		gctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for _, r := range members {
			wg.Go(func() {
				for {
					m, err := r.Receive(gctx)
					if err != nil {
						return
					}
					got <- m.ID
				}
			})
		}
		wg.Wait()
		close(got)
		seen := map[string]bool{}
		for id := range got {
			if seen[id] {
				t.Fatalf("group received %q twice", id)
			}
			seen[id] = true
		}
		if len(seen) != n {
			t.Fatalf("group received %d messages, want %d", len(seen), n)
		}
	})
	run("Order", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		r := listen(t, b, "node-1", "")
		const n = 200
		batch := make([]dove.Message, 0, n/2)
		for i := range n / 2 {
			batch = append(batch, dove.Message{Topic: "node-1", ID: fmt.Sprint(i)})
		}
		send(t, ctx, b, batch...)
		for i := n / 2; i < n; i++ {
			send(t, ctx, b, dove.Message{Topic: "node-1", ID: fmt.Sprint(i)})
		}
		for i := range n {
			if m := receive(t, ctx, r); m.ID != fmt.Sprint(i) {
				t.Fatalf("received %q, want %d", m.ID, i)
			}
		}
	})
	run("Drain", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		r := listen(t, b, "node-1", "")
		send(t, ctx, b, dove.Message{Topic: "node-1", ID: "kept-1"}, dove.Message{Topic: "node-1", ID: "kept-2"})
		requireOK(t, r.Drain())
		send(t, ctx, b, dove.Message{Topic: "node-1", ID: "late"})
		for _, id := range []string{"kept-1", "kept-2"} {
			if m := receive(t, ctx, r); m.ID != id {
				t.Fatalf("drained receiver returned %q, want %q", m.ID, id)
			}
		}
		if _, err := r.Receive(ctx); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Receive after drain = %v", err)
		}
		requireOK(t, r.Close())
	})
	run("Close", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		r := listen(t, b, "node-1", "")
		send(t, ctx, b, dove.Message{Topic: "node-1", ID: "discarded"})
		blocked := listen(t, b, "node-2", "")
		result := make(chan error, 1)
		go func() {
			_, err := blocked.Receive(ctx)
			result <- err
		}()
		requireOK(t, r.Close())
		requireOK(t, r.Close())
		if _, err := r.Receive(ctx); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Receive after Close = %v", err)
		}
		time.Sleep(10 * time.Millisecond)
		requireOK(t, b.Close())
		if err := <-result; !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("blocked Receive after broker Close = %v", err)
		}
		_, listenErr := b.Listen("node-1", "")
		if b.Publish(ctx, dove.Message{Topic: "node-1"}) == nil || listenErr == nil {
			t.Fatalf("closed broker accepted a publication or a receiver (Listen = %v)", listenErr)
		}
	})
	run("Refusals", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		delayed := b.Publish(ctx, dove.Message{Topic: "node-1", DeliverAt: time.Now().Add(time.Hour)})
		_, listenErr := b.Listen("", "")
		if !errors.Is(delayed, dove.ErrUnsupported) || b.Publish(ctx, dove.Message{}) == nil || listenErr == nil {
			t.Fatalf("delayed Publish = %v; refusals of a missing inbox incomplete (Listen = %v)", delayed, listenErr)
		}
	})
	run("Inbox", func(t *testing.T, ctx context.Context, b dove.DirectBroker) {
		r := listen(t, b, "node-1", "push")
		got := make(chan dove.HandlerInfo, 2)
		inbox := dove.NewInbox(r, func(ctx context.Context, m dove.Message) error {
			info, _ := dove.FromContext(ctx)
			got <- info
			if m.ID == "bad" {
				return errors.New("handler failure")
			}
			return nil
		}, dove.InboxConfig{})
		requireOK(t, inbox.Start(ctx))
		send(t, ctx, b, dove.Message{Topic: "node-1", ID: "bad"}, dove.Message{Topic: "node-1", ID: "good"})
		for _, id := range []string{"bad", "good"} {
			info := <-got
			if info.Topic != "node-1" || info.Group != "push" || info.MessageID != id || info.Attempt != 1 || info.System == "" {
				t.Fatalf("handler info = %+v, want message %q", info, id)
			}
		}
		requireOK(t, inbox.Shutdown(ctx))
		requireOK(t, inbox.Wait())
	})
}

func listen(t *testing.T, b dove.DirectBroker, inbox, group string) dove.Receiver {
	t.Helper()
	r, err := b.Listen(inbox, group)
	requireOK(t, err)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func receive(t *testing.T, ctx context.Context, r dove.Receiver) dove.Message {
	t.Helper()
	m, err := r.Receive(ctx)
	requireOK(t, err)
	return m
}

// silent fails if r receives anything within the quiet period.
func silent(t *testing.T, ctx context.Context, r dove.Receiver) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, quiet)
	defer cancel()
	if m, err := r.Receive(ctx); err == nil {
		t.Fatalf("unexpected message %+v", m)
	}
}

func send(t *testing.T, ctx context.Context, b dove.Publisher, msgs ...dove.Message) {
	t.Helper()
	requireOK(t, b.Publish(ctx, msgs...))
}
