package nats

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
	natsgo "github.com/nats-io/nats.go"
)

// fakeConn routes core NATS messages between fake subscriptions in process,
// buffering up to each subscription's pending limit as the client does.
type fakeConn struct {
	mu       sync.Mutex
	subs     []*fakeSub
	turns    map[string]int
	sent     []*natsgo.Msg
	failures map[string]error
	replies  map[string]chan *natsgo.Msg // waiting requests by reply subject
	requests int
	max      int // the server's max_payload; zero means no limit
}

type fakeSub struct {
	conn     *fakeConn
	subject  string
	queue    string
	ch       chan *natsgo.Msg
	limit    int
	dropped  int
	slow     bool
	gone     bool
	draining bool
	failures map[string]error
}

func newFakeConn() *fakeConn {
	return &fakeConn{turns: map[string]int{}, failures: map[string]error{}, replies: map[string]chan *natsgo.Msg{}}
}

func (c *fakeConn) PublishMsg(m *natsgo.Msg) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.failures["publish"]; err != nil {
		return err
	}
	if c.oversized(m) {
		return natsgo.ErrMaxPayload
	}
	c.sent = append(c.sent, m)
	if ch, ok := c.replies[m.Subject]; ok {
		select {
		case ch <- m:
		default: // Answered already.
		}
		return nil
	}
	c.route(m)
	return nil
}

// oversized reports a message larger than the server's max_payload, which
// the client refuses before sending, counting headers as the client does.
func (c *fakeConn) oversized(m *natsgo.Msg) bool {
	size := len(m.Data)
	for k, vs := range m.Header {
		for _, v := range vs {
			size += len(k) + len(v) + 4
		}
	}
	return c.max > 0 && size > c.max
}

// request sends m with a reply subject of its own and waits for the first
// reply, failing with ErrNoResponders when no subscription matches.
func (c *fakeConn) request(ctx context.Context, m *natsgo.Msg) (*natsgo.Msg, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if err := c.failures["request"]; err != nil {
		c.mu.Unlock()
		return nil, err
	}
	if c.oversized(m) {
		c.mu.Unlock()
		return nil, natsgo.ErrMaxPayload
	}
	c.requests++
	m.Reply = fmt.Sprintf("_INBOX.fake.%d", c.requests)
	ch := make(chan *natsgo.Msg, 1)
	c.replies[m.Reply] = ch
	c.sent = append(c.sent, m)
	n := c.route(m)
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.replies, m.Reply)
		c.mu.Unlock()
	}()
	if n == 0 {
		return nil, natsgo.ErrNoResponders
	}
	select {
	case reply := <-ch:
		return reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// route offers m to the matching subscriptions and returns how many. c.mu is held.
func (c *fakeConn) route(m *natsgo.Msg) int {
	n := 0
	queues := map[string][]*fakeSub{}
	var order []string
	for _, s := range c.subs {
		if s.subject != m.Subject {
			continue
		}
		n++
		if s.queue == "" {
			s.offer(m)
			continue
		}
		if _, ok := queues[s.queue]; !ok {
			order = append(order, s.queue)
		}
		queues[s.queue] = append(queues[s.queue], s)
	}
	for _, q := range order {
		members := queues[q]
		turn := c.turns[m.Subject+" "+q]
		c.turns[m.Subject+" "+q] = turn + 1
		members[turn%len(members)].offer(m)
	}
	return n
}

func (c *fakeConn) FlushTimeout(time.Duration) error { return c.failures["flush"] }

func (c *fakeConn) subscribe(subject, queue string) (directSub, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.failures["subscribe"]; err != nil {
		return nil, err
	}
	s := &fakeSub{conn: c, subject: subject, queue: queue, ch: make(chan *natsgo.Msg, 1024), limit: 1024, failures: c.failures}
	c.subs = append(c.subs, s)
	return s, nil
}

// offer copies m into the subscription's buffer. c.mu is held.
func (s *fakeSub) offer(m *natsgo.Msg) {
	if len(s.ch) >= s.limit {
		s.dropped++
		s.slow = true
		return
	}
	cp := natsgo.NewMsg(m.Subject)
	cp.Reply = m.Reply
	cp.Data = m.Data
	maps.Copy(cp.Header, m.Header)
	s.ch <- cp
}

// remove stops routing to s. c.mu is held.
func (s *fakeSub) remove() {
	for i, other := range s.conn.subs {
		if other == s {
			s.conn.subs = append(s.conn.subs[:i], s.conn.subs[i+1:]...)
			break
		}
	}
	if !s.gone {
		s.gone = true
		close(s.ch)
	}
}

func (s *fakeSub) NextMsgWithContext(ctx context.Context) (*natsgo.Msg, error) {
	s.conn.mu.Lock()
	if err := s.failures["next"]; err != nil {
		delete(s.failures, "next")
		s.conn.mu.Unlock()
		return nil, err
	}
	if s.slow {
		s.slow = false
		s.conn.mu.Unlock()
		return nil, natsgo.ErrSlowConsumer
	}
	s.conn.mu.Unlock()
	select {
	case m, ok := <-s.ch:
		if !ok {
			return nil, natsgo.ErrBadSubscription
		}
		return m, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *fakeSub) Dropped() (int, error) {
	s.conn.mu.Lock()
	defer s.conn.mu.Unlock()
	if s.gone && !s.draining {
		return -1, natsgo.ErrBadSubscription
	}
	return s.dropped, nil
}

func (s *fakeSub) SetPendingLimits(msgs, _ int) error {
	s.conn.mu.Lock()
	defer s.conn.mu.Unlock()
	if err := s.failures["limits"]; err != nil {
		return err
	}
	s.limit = msgs
	return nil
}

func (s *fakeSub) Drain() error {
	s.conn.mu.Lock()
	defer s.conn.mu.Unlock()
	if err := s.failures["drain"]; err != nil {
		return err
	}
	s.draining = true
	s.remove()
	return nil
}

func (s *fakeSub) Unsubscribe() error {
	s.conn.mu.Lock()
	defer s.conn.mu.Unlock()
	if s.gone && !s.draining {
		return natsgo.ErrBadSubscription
	}
	s.draining = false
	s.remove()
	return nil
}

func directFor(t *testing.T, cfg DirectConfig) (*Direct, *fakeConn) {
	t.Helper()
	conn := newFakeConn()
	d, err := newDirect(conn, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return d, conn
}

func TestDirectContract(t *testing.T) {
	t.Parallel()
	dovetest.RunDirect(t, func(t *testing.T) dove.DirectBroker {
		d, _ := directFor(t, DirectConfig{})
		return d
	})
}

func TestDirectWireFormat(t *testing.T) {
	ctx := t.Context()
	d, conn := directFor(t, DirectConfig{Prefix: "im.push"})
	defer d.Close()
	if d.System() != "nats" {
		t.Fatal(d.System())
	}
	err := d.Publish(ctx, dove.Message{Topic: "node-3", ID: "m1", Key: "conv", Payload: []byte("hi"), Headers: map[string]string{"traceparent": "tp", "Dove-Id": "forged", "Nats-Msg-Id": "x"}})
	requireOK(t, err)
	raw := conn.sent[0]
	if raw.Subject != "im.push.node-3" || raw.Header.Get("Dove-Id") != "m1" || raw.Header.Get("traceparent") != "tp" ||
		raw.Header.Get("Nats-Msg-Id") != "" || raw.Header.Get("Dove-Time") == "" {
		t.Fatalf("wire message %s %v", raw.Subject, raw.Header)
	}
	// A message without envelope headers takes its inbox from the subject.
	r, err := d.Listen("node-4", "")
	requireOK(t, err)
	bare := natsgo.NewMsg("im.push.node-4")
	bare.Data = []byte("plain")
	requireOK(t, conn.PublishMsg(bare))
	m, err := r.Receive(ctx)
	if err != nil || m.Topic != "node-4" || string(m.Payload) != "plain" || m.ID != "" {
		t.Fatalf("Receive = %+v, %v", m, err)
	}
	var sub *natsgo.Subscription
	if r.As(&sub) || r.As(new(int)) {
		t.Fatal("a fake subscription is not a native one")
	}
}

func TestDirectRefusals(t *testing.T) {
	ctx := t.Context()
	for _, cfg := range []DirectConfig{{Prefix: "bad..prefix"}, {Prefix: "wild.*"}, {Timeout: -1}} {
		if _, err := newDirect(newFakeConn(), cfg); err == nil {
			t.Errorf("accepted %+v", cfg)
		}
	}
	if _, err := NewDirect(DirectConfig{}); err == nil {
		t.Error("accepted a missing connection")
	}
	d, conn := directFor(t, DirectConfig{PendingMsgs: 10})
	for _, inbox := range []string{"node.*", "node 1", "a..b", ">"} {
		if err := d.Publish(ctx, dove.Message{Topic: inbox}); err == nil {
			t.Errorf("published to %q", inbox)
		}
		if _, err := d.Listen(inbox, ""); err == nil {
			t.Errorf("listened on %q", inbox)
		}
	}
	if _, err := d.Listen("node-1", "bad group"); err == nil {
		t.Error("accepted a queue group with a space")
	}
	conn.failures["publish"] = natsgo.ErrMaxPayload
	if err := d.Publish(ctx, dove.Message{Topic: "node-1"}); !errors.Is(err, natsgo.ErrMaxPayload) || !permanent(err) {
		t.Fatalf("oversized Publish = %v", err)
	}
	conn.failures["publish"] = natsgo.ErrBadHeaderMsg
	if err := d.Publish(ctx, dove.Message{Topic: "node-1"}); !errors.Is(err, natsgo.ErrBadHeaderMsg) || !permanent(err) {
		t.Fatalf("Publish with a bad header key = %v", err)
	}
	conn.failures["publish"] = natsgo.ErrConnectionReconnecting
	if err := d.Publish(ctx, dove.Message{Topic: "node-1"}); !errors.Is(err, natsgo.ErrConnectionReconnecting) || permanent(err) {
		t.Fatalf("Publish while reconnecting = %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := d.Publish(cancelled, dove.Message{Topic: "node-1"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Publish with a cancelled context = %v", err)
	}
	delete(conn.failures, "publish")
	for _, step := range []string{"subscribe", "limits", "flush"} {
		conn.failures[step] = fail
		if _, err := d.Listen("node-1", ""); !errors.Is(err, fail) {
			t.Errorf("Listen with a failing %s = %v", step, err)
		}
		delete(conn.failures, step)
	}
	if len(conn.subs) != 0 {
		t.Fatalf("failed Listen left %d subscriptions", len(conn.subs))
	}
}

// permanent reports an error marked with dove.Permanent, without importing resil.
func permanent(err error) bool {
	want := reflect.TypeOf(dove.Permanent(errors.New("probe")))
	for ; err != nil; err = errors.Unwrap(err) {
		if reflect.TypeOf(err) == want {
			return true
		}
	}
	return false
}

func TestDirectReportsDrops(t *testing.T) {
	ctx := t.Context()
	d, conn := directFor(t, DirectConfig{PendingMsgs: 2})
	defer d.Close()
	r, err := d.Listen("node-1", "")
	requireOK(t, err)
	for range 5 {
		requireOK(t, d.Publish(ctx, dove.Message{Topic: "node-1"}))
	}
	_, err = r.Receive(ctx)
	if n, ok := dove.DropCount.From(err); !errors.Is(err, dove.ErrDropped) || !ok || n != 3 {
		t.Fatalf("Receive = %v, dropped %d", err, n)
	}
	for range 2 {
		if _, err := r.Receive(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// The client's slow-consumer signal alone reports nothing new.
	conn.subs[0].slow = true
	requireOK(t, d.Publish(ctx, dove.Message{Topic: "node-1", ID: "after"}))
	if m, err := r.Receive(ctx); err != nil || m.ID != "after" {
		t.Fatalf("Receive = %+v, %v", m, err)
	}
	d2, _ := directFor(t, DirectConfig{PendingBytes: 1 << 20})
	if _, err := d2.Listen("node-1", ""); err != nil {
		t.Fatal(err)
	}
}

func TestDirectReceiveErrors(t *testing.T) {
	ctx := t.Context()
	d, conn := directFor(t, DirectConfig{})
	r, err := d.Listen("node-1", "")
	requireOK(t, err)
	conn.failures["next"] = natsgo.ErrConnectionClosed
	if _, err := r.Receive(ctx); !errors.Is(err, natsgo.ErrConnectionClosed) || !permanent(err) {
		t.Fatalf("Receive on a closed connection = %v", err)
	}
	conn.failures["next"] = natsgo.ErrTimeout
	if _, err := r.Receive(ctx); !errors.Is(err, natsgo.ErrTimeout) || permanent(err) {
		t.Fatalf("Receive with a transient failure = %v", err)
	}
	conn.failures["drain"] = fail
	if err := r.Drain(); !errors.Is(err, fail) {
		t.Fatalf("Drain = %v", err)
	}
	delete(conn.failures, "drain")
	requireOK(t, d.Close())
	requireOK(t, r.Drain())
	if _, err := r.Receive(ctx); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Receive after Close = %v", err)
	}
}

func TestDirectInboxDrainsOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		d, _ := directFor(t, DirectConfig{})
		defer d.Close()
		r, err := d.Listen("node-1", "push")
		requireOK(t, err)
		release := make(chan struct{})
		handled := make(chan string, 4)
		inbox := dove.NewInbox(r, func(_ context.Context, m dove.Message) error {
			<-release
			handled <- m.ID
			return nil
		}, dove.InboxConfig{})
		requireOK(t, inbox.Start(ctx))
		for _, id := range []string{"1", "2", "3"} {
			requireOK(t, d.Publish(ctx, dove.Message{Topic: "node-1", ID: id}))
		}
		done := make(chan error, 1)
		go func() { done <- inbox.Shutdown(ctx) }()
		// Shutdown blocks on the handler, holding the queued messages.
		synctest.Wait()
		close(release)
		requireOK(t, <-done)
		requireOK(t, inbox.Wait())
		close(handled)
		var got []string
		for id := range handled {
			got = append(got, id)
		}
		if strings.Join(got, ",") != "1,2,3" {
			t.Fatalf("handled %v", got)
		}
	})
}

func TestDirectOnNativeConnection(t *testing.T) {
	// A connection that keeps retrying an unreachable server accepts
	// subscriptions into its buffers but cannot confirm them.
	conn, err := natsgo.Connect("nats://127.0.0.1:1", natsgo.RetryOnFailedConnect(true), natsgo.MaxReconnects(-1), natsgo.ReconnectWait(time.Hour))
	requireOK(t, err)
	d, err := NewDirect(DirectConfig{Conn: conn, Timeout: 10 * time.Millisecond})
	requireOK(t, err)
	if _, err := d.Listen("node-1", ""); err == nil {
		t.Fatal("Listen confirmed a subscription without a server")
	}
	conn.Close()
	if _, err := d.Listen("node-1", ""); !errors.Is(err, natsgo.ErrConnectionClosed) {
		t.Fatalf("Listen on a closed connection = %v", err)
	}
	requireOK(t, d.Close())
}
