package nats

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var fail = errors.New("broker failure")

type fakeStream struct {
	jetstream.Stream
	cfg jetstream.StreamConfig
}

func (s *fakeStream) CachedInfo() *jetstream.StreamInfo { return &jetstream.StreamInfo{Config: s.cfg} }

type fakeJS struct {
	jetstream.JetStream
	stream    fakeStream
	raw       []*natsgo.Msg
	failures  map[string]error
	buckets   map[string]*fakeKV
	consumers []*fakeConsumer
	cc        []jetstream.ConsumerConfig
	durables  map[string]jetstream.ConsumerConfig
	kvc       []jetstream.KeyValueConfig
	refuseKV  func(jetstream.KeyValueConfig) bool // makes CreateOrUpdateKeyValue fail
	kvLookups int
	// publishGate, when set, holds PublishMsg until it is closed.
	publishGate chan struct{}
}

func fixture() (*fakeJS, Config) {
	j := &fakeJS{stream: fakeStream{cfg: jetstream.StreamConfig{Subjects: []string{"orders", "orders.>"}, AllowMsgSchedules: true, Replicas: 1}}, failures: map[string]error{}, buckets: map[string]*fakeKV{}}
	return j, Config{JS: j, Stream: "ORDERS", Topic: "orders", Group: "payments"}
}
func (j *fakeJS) Stream(context.Context, string) (jetstream.Stream, error) {
	return &j.stream, j.failures["stream"]
}
func (j *fakeJS) StreamNameBySubject(context.Context, string) (string, error) {
	return "ORDERS", j.failures["subject"]
}
func (j *fakeJS) PublishMsg(_ context.Context, m *natsgo.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if j.publishGate != nil {
		<-j.publishGate
	}
	j.raw = append(j.raw, m)
	return nil, j.failures["publish"]
}
func (j *fakeJS) Consumer(_ context.Context, _ string, name string) (jetstream.Consumer, error) {
	if err := j.failures["lookup"]; err != nil {
		return nil, err
	}
	c, ok := j.durables[name]
	if !ok {
		return nil, jetstream.ErrConsumerNotFound
	}
	return &fakeConsumer{info: jetstream.ConsumerInfo{Name: name, Config: c}}, nil
}
func (j *fakeJS) CreateOrUpdateConsumer(_ context.Context, _ string, c jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	j.cc = append(j.cc, c)
	if j.durables == nil {
		j.durables = map[string]jetstream.ConsumerConfig{}
	}
	j.durables[c.Durable] = c
	f := new(fakeConsumer)
	j.consumers = append(j.consumers, f)
	return f, j.failures["consumer"]
}
func (j *fakeJS) CreateOrUpdateKeyValue(_ context.Context, c jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	j.kvc = append(j.kvc, c)
	if err := j.failures["createKV"]; err != nil {
		return nil, err
	}
	if j.refuseKV != nil && j.refuseKV(c) {
		return nil, &jetstream.APIError{Code: 400, Description: "invalid configuration"}
	}
	k := j.buckets[c.Bucket]
	if k == nil {
		k = &fakeKV{data: make(map[string][]byte), failures: map[string]error{}}
		j.buckets[c.Bucket] = k
	}
	return k, nil
}
func (j *fakeJS) KeyValue(_ context.Context, b string) (jetstream.KeyValue, error) {
	j.kvLookups++
	if err := j.failures["openKV"]; err != nil {
		return nil, err
	}
	if k := j.buckets[b]; k != nil {
		return k, nil
	}
	return nil, jetstream.ErrBucketNotFound
}

type fakeEntry struct {
	jetstream.KeyValueEntry
	data []byte
}

func (e fakeEntry) Value() []byte { return e.data }

type fakeKV struct {
	mu sync.Mutex
	jetstream.KeyValue
	data      map[string][]byte
	failures  map[string]error
	revision  uint64
	purgeOpts int
	// updateGate, when set, holds Update until it is closed; Update then
	// fails if its context ended meanwhile.
	updateGate chan struct{}
}

func (k *fakeKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := k.failures["get"]; err != nil {
		return nil, err
	}
	if v, ok := k.data[key]; ok {
		return fakeEntry{data: v}, nil
	}
	return nil, jetstream.ErrKeyNotFound
}
func (k *fakeKV) Put(_ context.Context, key string, v []byte) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.write(key, v)
}
func (k *fakeKV) write(key string, v []byte) (uint64, error) {

	if err := k.failures["put"]; err != nil {
		return 0, err
	}
	k.data[key] = v
	k.revision++
	return k.revision, nil
}
func (k *fakeKV) Create(ctx context.Context, key string, v []byte, _ ...jetstream.KVCreateOpt) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := k.failures["create"]; err != nil {
		return 0, err
	}
	if _, ok := k.data[key]; ok {
		return 0, jetstream.ErrKeyExists
	}
	return k.write(key, v)
}
func (k *fakeKV) Update(ctx context.Context, key string, v []byte, rev uint64) (uint64, error) {
	k.mu.Lock()
	gate := k.updateGate
	k.mu.Unlock()
	if gate != nil {
		<-gate
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := k.failures["update"]; err != nil {
		return 0, err
	}
	return k.write(key, v)
}
func (k *fakeKV) Purge(_ context.Context, key string, opts ...jetstream.KVDeleteOpt) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.purgeOpts += len(opts)
	delete(k.data, key)
	return k.failures["purge"]
}
func (k *fakeKV) Delete(_ context.Context, key string, _ ...jetstream.KVDeleteOpt) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.data, key)
	return k.failures["delete"]
}

type fakeMsg struct {
	jetstream.Msg
	raw                *natsgo.Msg
	meta               jetstream.MsgMetadata
	ack, nak, progress int
	delay              time.Duration
	failures           map[string]error
	gate               chan struct{} // DoubleAck waits for it when set
}

func makeMsg() *fakeMsg {
	return &fakeMsg{raw: natsgo.NewMsg("orders"), meta: jetstream.MsgMetadata{Stream: "ORDERS", NumDelivered: 1, Timestamp: time.Now()}, failures: map[string]error{}}
}
func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) { return &m.meta, m.failures["metadata"] }
func (m *fakeMsg) Data() []byte                              { return m.raw.Data }
func (m *fakeMsg) Headers() natsgo.Header                    { return m.raw.Header }
func (m *fakeMsg) Subject() string                           { return m.raw.Subject }
func (m *fakeMsg) DoubleAck(context.Context) error {
	if m.gate != nil {
		<-m.gate
	}
	m.ack++
	return m.failures["ack"]
}
func (m *fakeMsg) NakWithDelay(delay time.Duration) error {
	m.nak++
	m.delay = delay
	return m.failures["nak"]
}
func (m *fakeMsg) Nak() error        { m.nak++; return nil }
func (m *fakeMsg) InProgress() error { m.progress++; return m.failures["progress"] }

type batch struct {
	msgs chan jetstream.Msg
	err  error
}

func incoming(ms ...jetstream.Msg) *batch {
	ch := make(chan jetstream.Msg, len(ms))
	for _, m := range ms {
		ch <- m
	}
	close(ch)
	return &batch{msgs: ch}
}
func (b *batch) Messages() <-chan jetstream.Msg { return b.msgs }
func (b *batch) Error() error                   { return b.err }

type fakeConsumer struct {
	jetstream.Consumer
	mu          sync.Mutex // guards batch for tests that fill it during a Fetch
	info        jetstream.ConsumerInfo
	batch, wait []*batch
	err         error
	errs        []error // returned once each by FetchNoWait before err
	silent      bool    // FetchNoWait gets no answer
	lookups     int
	lookupErrs  []error // returned once each by Info; the last one stays
}

func (f *fakeConsumer) Info(context.Context) (*jetstream.ConsumerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookups++
	if len(f.lookupErrs) == 0 {
		return &f.info, nil
	}
	err := f.lookupErrs[0]
	if len(f.lookupErrs) > 1 {
		f.lookupErrs = f.lookupErrs[1:]
	}
	return &f.info, err
}

func (f *fakeConsumer) CachedInfo() *jetstream.ConsumerInfo { return &f.info }
func (f *fakeConsumer) FetchNoWait(int) (jetstream.MessageBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		return nil, err
	}
	if f.silent {
		b := &batch{msgs: make(chan jetstream.Msg)}
		time.AfterFunc(time.Second, func() { close(b.msgs) })
		return b, nil
	}
	if len(f.batch) == 0 {
		return incoming(), f.err
	}
	b := f.batch[0]
	f.batch = f.batch[1:]
	return b, f.err
}
func (f *fakeConsumer) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	if len(f.wait) == 0 {
		return &batch{msgs: make(chan jetstream.Msg)}, f.err
	}
	b := f.wait[0]
	f.wait = f.wait[1:]
	return b, f.err
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func requireError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}
func sourceFor(t *testing.T, cfg Config) *Source {
	t.Helper()
	s, err := NewSource(cfg)
	requireOK(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}
func brokerFor(t *testing.T, cfg Config) dove.Broker {
	t.Helper()
	b, err := NewBroker(cfg)
	requireOK(t, err)
	t.Cleanup(func() { _ = b.Close() })
	return b
}
func fetch(t *testing.T, s dove.Source, n int) []dove.Delivery {
	t.Helper()
	ds, err := s.Fetch(t.Context(), n)
	requireOK(t, err)
	return ds
}

func TestRoundTripAndSettlements(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		s := sourceFor(t, cfg)
		defer s.Close()
		if js.cc[0].Durable != "payments_orders_"+token("payments", "orders")[:8] || js.cc[0].FilterSubject != cfg.Topic || js.cc[0].AckPolicy != jetstream.AckExplicitPolicy || s.KeyOrdered() {
			t.Fatal(js.cc)
		}
		m := dove.Message{Topic: "orders", Key: "o7", Payload: []byte("paid"), Headers: map[string]string{"traceparent": "trace"}, DeliverAt: time.Now().Add(-time.Second)}
		requireOK(t, NewPublisher(js).Publish(t.Context(), m))
		raw := makeMsg()
		raw.raw = js.raw[0]
		raw.meta.NumDelivered = 3
		noHeart := incoming()
		noHeart.err = jetstream.ErrNoHeartbeat
		js.consumers[0].wait = []*batch{noHeart, incoming(raw)}
		d := fetch(t, s, 5)[0]
		var native jetstream.Msg
		var c jetstream.Consumer
		if got := s.Describe(); got != (dove.SourceInfo{System: "nats", Topic: cfg.Topic, Group: cfg.Group}) {
			t.Fatal(got)
		}
		if !s.As(&c) || c != js.consumers[0] || s.As((*[]jetstream.Consumer)(nil)) || !d.As(&native) || native != raw || d.As((*jetstream.Msg)(nil)) || d.As(t) {
			t.Fatal("native handles")
		}
		got := d.Message()
		if got.Topic != m.Topic || got.ID == "" || got.Key != m.Key || string(got.Payload) != "paid" || !maps.Equal(got.Headers, m.Headers) || got.Time.IsZero() || !got.DeliverAt.Equal(m.DeliverAt) || d.Attempt() != 3 {
			t.Fatal(got)
		}
		raw.raw.Header.Del("Dove-Time")
		raw.raw.Header.Del("Dove-Topic")
		raw.raw.Header.Del("Dove-Id")
		if got := d.Message(); !got.Time.Equal(raw.meta.Timestamp) || got.ID == "" || got.Topic != m.Topic {
			t.Fatal(got)
		}
		requireOK(t, d.(dove.RejectableDelivery).Reject(t.Context(), time.Second))
		if raw.delay != time.Second || d.Ack(t.Context()) == nil {
			t.Fatal("settled receipt reused")
		}
		js.consumers[0].batch = []*batch{incoming(raw)}
		d = fetch(t, s, 4)[0]
		if d.(dove.RejectableDelivery).Rejected() != 1 || !maps.Equal(d.Message().Headers, m.Headers) {
			t.Fatal(d.Message())
		}
		requireOK(t, d.(dove.RejectableDelivery).Reject(t.Context(), 0))
		js.consumers[0].batch = []*batch{incoming(raw)}
		d = fetch(t, s, 4)[0]
		if d.(dove.RejectableDelivery).Rejected() != 2 || !maps.Equal(d.Message().Headers, m.Headers) {
			t.Fatal(d.Message())
		}
		requireOK(t, d.Ack(t.Context()))
		if raw.ack != 1 {
			t.Fatal(raw.ack)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		requireError(t, d.Nack(ctx, 0), errInactive)
		_, err := s.Fetch(ctx, 1)
		requireError(t, err, context.Canceled)
		_, err = s.Fetch(ctx, 0)
		if err == nil {
			t.Fatal("bad limit")
		}
		requireOK(t, s.Close())
		_, err = s.Fetch(t.Context(), 1)
		requireError(t, err, io.ErrClosedPipe)
	})
}

func TestPublishSchedulingAndCapabilities(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Partitions = 3
		b := brokerFor(t, cfg)
		var native jetstream.JetStream
		if !b.As(&native) || native != js || b.As((*jetstream.JetStream)(nil)) || b.As((*[]dove.Capability)(nil)) {
			t.Fatal("native jetstream")
		}
		if !dove.Supports(b, dove.CapDelay) || !dove.Supports(b, dove.CapKeyOrder) || !dove.Supports(b, dove.CapPublishDedup) {
			t.Fatal("capabilities")
		}
		m := dove.Message{Topic: "orders", ID: "stable", Key: "k", DeliverAt: time.Now().Add(1200 * time.Millisecond), Headers: map[string]string{"Nats-Fake": "bad", "Dove-Id": "bad", "dove-error": "keep"}}
		requireOK(t, b.Publish(t.Context(), m, m))
		r := js.raw[0]
		if !strings.HasPrefix(r.Subject, "orders._dove_due.") || r.Header.Get(jetstream.ScheduleTargetHeader) == "" || r.Header.Get(jetstream.MsgIDHeader) != js.raw[1].Header.Get(jetstream.MsgIDHeader) || r.Header.Get("Dove-Id") != "stable" || r.Header.Get("Nats-Fake") != "" || r.Header.Get("dove-error") != "keep" {
			t.Fatal(r)
		}
		due, err := time.Parse(time.RFC3339, strings.TrimPrefix(r.Header.Get(jetstream.ScheduleHeader), "@at "))
		requireOK(t, err)
		if due.Before(m.DeliverAt) || due.Sub(m.DeliverAt) >= time.Second {
			t.Fatal(due)
		}
		p := NewPublisher(js)
		m.DeliverAt = due
		requireOK(t, p.Publish(t.Context(), m))
		for _, reason := range []string{"subject", "stream", "publish"} {
			js.failures[reason] = fail
			requireError(t, p.Publish(t.Context(), m), fail)
			delete(js.failures, reason)
		}
		js.stream.cfg.AllowMsgSchedules = false
		requireError(t, p.Publish(t.Context(), m), dove.ErrUnsupported)
		js.stream.cfg.AllowMsgSchedules = true
		js.stream.cfg.Subjects = []string{"orders"}
		requireError(t, p.Publish(t.Context(), m), dove.ErrUnsupported)
		requireError(t, b.Publish(t.Context(), dove.Message{Topic: "other"}), dove.ErrUnsupported)
		if err := b.Publish(t.Context(), dove.Message{Topic: "orders.."}); err == nil {
			t.Fatal("invalid subject")
		}
		if err := p.Publish(t.Context(), dove.Message{}); err == nil {
			t.Fatal("empty topic")
		}
		if err := NewPublisher(nil).Publish(t.Context(), m); err == nil {
			t.Fatal("missing js")
		}
		if !matches("orders.created", "orders.*") || matches("orders", "orders.>") || matches("orders.created.now", "orders.*") {
			t.Fatal("subject filter")
		}
		js.stream.cfg.Subjects = []string{"orders.>"}
		arg := &js.stream.cfg
		_, err = wireMessage(m, 0, arg)
		requireError(t, err, dove.ErrUnsupported)
		m.Topic = "orders.created"
		_, err = wireMessage(m, 0, nil)
		requireError(t, err, dove.ErrUnsupported)
		requireOK(t, b.Close())
		requireError(t, b.Publish(t.Context(), m), io.ErrClosedPipe)
		_, err = b.Subscribe("a", "b")
		requireError(t, err, io.ErrClosedPipe)
	})
}

func TestPartitionHandoffAndRenew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Partitions = 2
		cfg.AckWait = 3 * time.Second
		b := brokerFor(t, cfg)
		active, err := b.Subscribe("orders.kind", "g")
		requireOK(t, err)
		defer b.Close()
		s := active.(*Source)
		var all []jetstream.Consumer
		var one jetstream.Consumer
		if !s.As(&all) || len(all) != 2 || s.As(&one) || !s.KeyOrdered() || js.cc[0].MaxAckPending != 1 || js.cc[0].Durable == js.cc[1].Durable {
			t.Fatal(js.cc, all)
		}
		msg := makeMsg()
		js.consumers[1].batch = []*batch{incoming(msg)}
		d := fetch(t, s, 2)[0]
		if d.Message().Topic != "orders.kind" {
			t.Fatal(d.Message())
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if msg.progress == 0 {
			t.Fatal("progress not renewed")
		}
		timeout, stop := context.WithTimeout(t.Context(), scanInterval*2)
		defer stop()
		_, err = s.Fetch(timeout, 2)
		requireError(t, err, context.DeadlineExceeded)
		requireOK(t, d.Ack(t.Context()))
		m2 := makeMsg()
		js.consumers[0].batch = []*batch{incoming(m2)}
		_ = fetch(t, s, 1)
		requireOK(t, b.Close())
		if m2.nak != 1 {
			t.Fatal("outstanding message not returned")
		}
		if !slices.ContainsFunc(js.cc, func(c jetstream.ConsumerConfig) bool { return c.FilterSubject == "orders.kind.0" }) {
			t.Fatal(js.cc)
		}
	})
}

func TestInitializationErrors(t *testing.T) {
	js, cfg := fixture()
	if _, err := NewBroker(Config{}); err == nil {
		t.Fatal("empty config")
	}
	if _, err := NewSource(Config{}); err == nil {
		t.Fatal("empty config")
	}
	b := brokerFor(t, cfg)
	if _, err := b.Subscribe("", ""); err == nil {
		t.Fatal("missing topic/group")
	}
	_, err := b.Subscribe("unknown", "a")
	requireError(t, err, dove.ErrUnsupported)
	cfg.Partitions = 1
	for _, key := range []string{"stream", "createKV", "lookup", "consumer"} {
		js.failures[key] = fail
		_, err := NewSource(cfg)
		requireError(t, err, fail)
		if key == "stream" {
			_, err := NewBroker(cfg)
			requireError(t, err, fail)
		}
		delete(js.failures, key)
	}
}

func TestRetryAndLeaseErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		s := sourceFor(t, cfg)
		defer s.Close()
		c := js.consumers[0]
		m := makeMsg()
		errMsg := makeMsg()
		errMsg.failures["metadata"] = fail
		c.batch = []*batch{incoming(m, errMsg)}
		_, err := s.Fetch(t.Context(), 2)
		requireError(t, err, fail)
		if m.nak != 1 || errMsg.nak != 1 {
			t.Fatal("partial batch lost")
		}
		c.batch = []*batch{incoming(m)}
		d := fetch(t, s, 1)[0]
		m.failures["ack"] = fail
		requireError(t, d.Ack(t.Context()), fail)
		delete(m.failures, "ack")
		c.batch = []*batch{incoming(m)}
		d = fetch(t, s, 1)[0]
		js.failures["createKV"] = fail
		requireError(t, d.(dove.RejectableDelivery).Reject(t.Context(), 0), fail)
		delete(js.failures, "createKV")
		c.batch = []*batch{incoming(m)}
		d = fetch(t, s, 1)[0]
		kv, err := s.metadata(t.Context(), true)
		requireOK(t, err)
		k := kv.(*fakeKV)
		k.failures["put"] = fail
		requireError(t, d.(dove.RejectableDelivery).Reject(t.Context(), 0), fail)
		delete(k.failures, "put")
		c.batch = []*batch{incoming(m)}
		d = fetch(t, s, 1)[0]
		m.failures["nak"] = fail
		requireError(t, d.(dove.RejectableDelivery).Reject(t.Context(), 0), fail)
		delete(m.failures, "nak")
		m.meta.NumDelivered = 2
		c.batch = []*batch{incoming(m)}
		d = fetch(t, s, 1)[0]
		requireOK(t, d.Ack(t.Context()))
		if len(k.data) != 0 {
			t.Fatal("left a failed Reject's metadata")
		}
		m.meta.NumDelivered = 2
		for _, reason := range []string{"openKV", "get", "invalid", "missing"} {
			s.meta = nil
			delete(k.failures, "get")
			clear(k.data)
			if reason == "openKV" {
				js.failures["openKV"] = fail
			} else if reason == "get" {
				k.failures["get"] = fail
			} else if reason == "invalid" {
				k.data[d.(*delivery).metaKey] = []byte("broken")
			}
			c.batch = []*batch{incoming(m)}
			ds, err := s.Fetch(t.Context(), 1)
			if reason == "missing" {
				requireOK(t, err)
				requireOK(t, ds[0].Ack(t.Context()))
			} else if err == nil {
				t.Fatal(reason)
			}
			delete(js.failures, "openKV")
		}
		cfg.Partitions = 2
		cfg.AckWait = time.Second
		b := brokerFor(t, cfg)
		src, err := b.Subscribe("orders.a", "g")
		requireOK(t, err)
		ps := src.(*Source)
		k = ps.leases.(*fakeKV)
		k.failures["create"] = fail
		_, err = ps.Fetch(t.Context(), 1)
		requireError(t, err, fail)
		delete(k.failures, "create")
		first := makeMsg()
		js.consumers[2].batch = []*batch{incoming(first)}
		js.consumers[1].err = fail
		_, err = ps.Fetch(t.Context(), 2)
		requireError(t, err, fail)
		if first.nak != 1 {
			t.Fatal(first.nak)
		}
		js.consumers[1].err = nil
		js.consumers[2].batch = []*batch{incoming(first)}
		h := fetch(t, ps, 1)[0]
		k.mu.Lock()
		k.failures["update"] = fail
		k.mu.Unlock()
		time.Sleep(time.Second)
		synctest.Wait()
		// A failed renewal revokes only its receipt, leaving it unsettled.
		requireError(t, h.(*delivery).claim.Err(), context.Canceled)
		requireError(t, context.Cause(h.(*delivery).claim), fail)
		if err := h.Ack(t.Context()); err == nil || first.ack != 0 || first.nak != 1 {
			t.Fatal("revoked receipt settled", err)
		}
		k.mu.Lock()
		delete(k.failures, "update")
		k.mu.Unlock()
		next := makeMsg()
		js.consumers[1].batch = []*batch{incoming(next)}
		requireOK(t, fetch(t, ps, 1)[0].Ack(t.Context()))
		k.mu.Lock()
		k.failures["update"] = fail
		k.mu.Unlock()
		js.consumers[1].batch = []*batch{incoming(next)}
		requireError(t, fetch(t, ps, 1)[0].Ack(t.Context()), fail)
		if next.ack != 1 || len(ps.active) != 0 {
			t.Fatal("settled without a lease", next.ack, len(ps.active))
		}
		requireOK(t, b.Close())
	})
}

func TestLostPartitionCancelsHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Partitions, cfg.AckWait = 1, 3*time.Second
		s := sourceFor(t, cfg)
		defer s.Close()
		m := makeMsg()
		js.consumers[0].batch = []*batch{incoming(m)}
		entered := make(chan struct{})
		stopped := make(chan error, 1)
		c := dove.NewConsumer(s, func(ctx context.Context, _ dove.Message) error {
			close(entered)
			<-ctx.Done()
			stopped <- ctx.Err()
			return ctx.Err()
		}, dove.ConsumerConfig{HandlerTimeout: time.Hour, Ordering: dove.OrderByKey})
		requireOK(t, c.Start(t.Context()))
		<-entered
		k := s.leases.(*fakeKV)
		k.mu.Lock()
		k.failures["update"] = fail
		k.mu.Unlock()
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case err := <-stopped:
			requireError(t, err, context.Canceled)
		default:
			t.Fatal("lease loss left handler running")
		}
		requireOK(t, c.Shutdown(t.Context()))
		if m.ack != 0 || m.nak != 0 || len(s.active) != 0 {
			t.Fatalf("stale receipt retained or settled: active %d ack %d nack %d", len(s.active), m.ack, m.nak)
		}
	})
}

func TestConcurrentFetchDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cfg := fixture()
		s := sourceFor(t, cfg)
		original := make(chan error, 1)
		go func() { _, err := s.Fetch(t.Context(), 1); original <- err }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := s.Fetch(ctx, 1)
		requireError(t, err, context.DeadlineExceeded)
		requireOK(t, s.Close())
		requireError(t, <-original, io.ErrClosedPipe)
	})
}

func TestTransientPullErrorsAreWaitedOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		s := sourceFor(t, cfg)
		noLeader := &jetstream.APIError{Code: 503, ErrorCode: 10008, Description: "JetStream cluster not available"}
		js.consumers[0].errs = []error{natsgo.ErrNoResponders, jetstream.ErrConsumerLeadershipChanged, jetstream.ErrServerShutdown, natsgo.ErrTimeout, noLeader}
		m := makeMsg()
		js.consumers[0].batch = []*batch{incoming(m)}
		start := time.Now()
		d := fetch(t, s, 1)[0]
		// Waits double from 100ms after each consecutive failure.
		if elapsed := time.Since(start); elapsed != 3100*time.Millisecond {
			t.Fatal(elapsed)
		}
		requireOK(t, d.Ack(t.Context()))
		js.consumers[0].errs = []error{fmt.Errorf("pull: %w", jetstream.ErrConsumerDeleted)}
		_, err := s.Fetch(t.Context(), 1)
		requireError(t, err, jetstream.ErrConsumerDeleted)
		// A deleted consumer ends a dove.Consumer with the error.
		js.consumers[0].errs = []error{jetstream.ErrConsumerDeleted}
		c := dove.NewConsumer(s, func(context.Context, dove.Message) error { return nil }, dove.ConsumerConfig{})
		requireOK(t, c.Start(t.Context()))
		requireError(t, c.Wait(), jetstream.ErrConsumerDeleted)
	})
}

// A deleted consumer or stream stops the source also when the pull itself
// only went unanswered.
func TestDeletedConsumerIsNoticed(t *testing.T) {
	streamGone := &jetstream.APIError{Code: 404, ErrorCode: jetstream.JSErrCodeStreamNotFound, Description: "stream not found"}
	for name, tc := range map[string]struct {
		partitions int
		arrange    func(*fakeConsumer)
		gone       error
	}{
		"unanswered":             {0, func(c *fakeConsumer) { c.silent = true }, jetstream.ErrConsumerNotFound},
		"no responders":          {0, func(c *fakeConsumer) { c.err = natsgo.ErrNoResponders }, streamGone},
		"no heartbeat":           {0, func(c *fakeConsumer) { c.wait = []*batch{{msgs: incoming().msgs, err: jetstream.ErrNoHeartbeat}} }, streamGone},
		"unanswered partition":   {3, func(c *fakeConsumer) { c.silent = true }, streamGone},
		"no responder partition": {3, func(c *fakeConsumer) { c.err = natsgo.ErrNoResponders }, jetstream.ErrConsumerNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				js, cfg := fixture()
				cfg.Partitions = tc.partitions
				s := sourceFor(t, cfg)
				last := js.consumers[len(js.consumers)-1]
				tc.arrange(last)
				last.lookupErrs = []error{tc.gone}
				c := dove.NewConsumer(s, func(context.Context, dove.Message) error { return nil }, dove.ConsumerConfig{})
				start := time.Now()
				requireOK(t, c.Start(t.Context()))
				stopped := make(chan error, 1)
				go func() { stopped <- c.Wait() }()
				var err error
				select {
				case err = <-stopped:
				case <-time.After(time.Minute):
					_ = c.Close()
					t.Fatal("still running without its consumer")
				}
				requireError(t, err, jetstream.ErrConsumerDeleted)
				requireError(t, err, tc.gone)
				if elapsed := time.Since(start); elapsed > 3*time.Second {
					t.Fatal(elapsed)
				}
			})
		})
	}
}

// An outage never stops the source, whatever the lookup returns, and does
// not turn into a lookup per pull.
func TestInconclusiveLookupKeepsPulling(t *testing.T) {
	for name, lookup := range map[string][]error{
		"exists":           nil,
		"timeout":          {context.DeadlineExceeded},
		"no responders":    {natsgo.ErrNoResponders},
		"no leader":        {&jetstream.APIError{Code: 503, ErrorCode: 10008, Description: "JetStream cluster not available"}},
		"reconnecting":     {natsgo.ErrConnectionReconnecting},
		"refused":          {natsgo.ErrAuthorization},
		"not permitted":    {natsgo.ErrPermissionViolation},
		"not enabled":      {jetstream.ErrJetStreamNotEnabled},
		"found on confirm": {jetstream.ErrConsumerNotFound, nil},
		"lost on confirm":  {jetstream.ErrStreamNotFound, natsgo.ErrTimeout},
	} {
		for _, partitions := range []int{0, 2} {
			t.Run(fmt.Sprint(name, "/", partitions), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					js, cfg := fixture()
					cfg.Partitions = partitions
					s := sourceFor(t, cfg)
					c := js.consumers[0]
					c.silent, c.lookupErrs = true, lookup
					c.wait = []*batch{{msgs: incoming().msgs, err: jetstream.ErrNoHeartbeat}}
					type fetched struct {
						ds  []dove.Delivery
						err error
					}
					got := make(chan fetched, 1)
					go func() {
						ds, err := s.Fetch(t.Context(), 1)
						got <- fetched{ds, err}
					}()
					time.Sleep(time.Minute)
					synctest.Wait()
					select {
					case f := <-got:
						t.Fatal("source stopped", f.err)
					default:
					}
					c.mu.Lock()
					if c.lookups == 0 || c.lookups > 13 {
						t.Errorf("%d lookups in a minute", c.lookups)
					}
					c.silent, c.batch = false, []*batch{incoming(makeMsg())}
					c.mu.Unlock()
					if partitions == 0 {
						return // The fake's blocking pull never ends; Close interrupts it.
					}
					f := <-got
					requireOK(t, f.err)
					requireOK(t, f.ds[0].Ack(t.Context()))
				})
			})
		}
	}
}

// An idle consumer that answers is not looked up.
func TestIdlePullsSkipLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Partitions = 2
		s := sourceFor(t, cfg)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_, err := s.Fetch(ctx, 1)
		requireError(t, err, context.DeadlineExceeded)
		if n := js.consumers[0].lookups + js.consumers[1].lookups; n != 0 {
			t.Fatal(n)
		}
	})
}

func TestTransientLeaseErrorsSkipPartition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Partitions = 2
		s := sourceFor(t, cfg)
		k := s.leases.(*fakeKV)
		k.failures["create"] = natsgo.ErrTimeout
		m := makeMsg()
		js.consumers[1].batch = []*batch{incoming(m)}
		got := make(chan []dove.Delivery, 1)
		go func() { got <- fetch(t, s, 1) }()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		select {
		case ds := <-got:
			t.Fatal("fetched without a lease", ds)
		default:
		}
		k.mu.Lock()
		delete(k.failures, "create")
		k.mu.Unlock()
		time.Sleep(maxRetryWait)
		ds := <-got
		requireOK(t, ds[0].Ack(t.Context()))
		// A transient failure on one partition does not hide another's delivery.
		js.consumers[0].errs = []error{natsgo.ErrNoResponders}
		js.consumers[1].batch = []*batch{incoming(m)}
		s.next = 0
		requireOK(t, fetch(t, s, 2)[0].Ack(t.Context()))
		if m.ack != 2 {
			t.Fatal(m.ack)
		}
	})
}

// One group subscribing to two subjects gets one durable for each, so
// neither subscription takes over the other's filter.
func TestDurablePerSubject(t *testing.T) {
	js, cfg := fixture()
	created, cancelled := cfg, cfg
	created.Topic, cancelled.Topic = "orders.created", "orders.cancelled"
	sourceFor(t, created)
	sourceFor(t, cancelled)
	if len(js.durables) != 2 {
		t.Fatalf("durables %v; want one for each subject", slices.Collect(maps.Keys(js.durables)))
	}
	for name, cc := range js.durables {
		if !strings.HasPrefix(name, "payments_"+strings.ReplaceAll(cc.FilterSubject, ".", "-")+"_") {
			t.Errorf("durable %q filters %q", name, cc.FilterSubject)
		}
	}
	// A broker subscription keeps its digest name and ignores Durable.
	b := brokerFor(t, Config{JS: js, Stream: cfg.Stream, Durable: "shared"})
	_, err := b.Subscribe("orders.created", "payments")
	requireOK(t, err)
	if got := js.cc[len(js.cc)-1].Durable; got != "dove_"+token("payments", "orders.created") {
		t.Fatalf("broker durable %q", got)
	}
}

// An explicit Durable keeps the position of an existing consumer, such as one
// named after the bare group, but never points it at another subject.
func TestExplicitDurable(t *testing.T) {
	js, cfg := fixture()
	cfg.Topic, cfg.Durable = "orders.created", "payments"
	sourceFor(t, cfg)
	if got := js.cc[0]; got.Durable != "payments" || got.FilterSubject != "orders.created" {
		t.Fatalf("consumer %+v", got)
	}
	sourceFor(t, cfg) // The same subject resumes the durable.
	other := cfg
	other.Topic = "orders.cancelled"
	if _, err := NewSource(other); err == nil || !strings.Contains(err.Error(), `filters "orders.created", not "orders.cancelled"`) {
		t.Fatalf("repointed durable: %v", err)
	}
	if got := js.durables["payments"].FilterSubject; got != "orders.created" || len(js.cc) != 2 {
		t.Fatalf("durable filters %q after %d updates", got, len(js.cc))
	}
	// A consumer with several filters, or none, is not this subscription's.
	js.durables["wide"] = jetstream.ConsumerConfig{Durable: "wide", FilterSubjects: []string{"orders.created", "orders.cancelled"}}
	js.durables["all"] = jetstream.ConsumerConfig{Durable: "all"}
	for _, name := range []string{"wide", "all"} {
		cfg.Durable = name
		if _, err := NewSource(cfg); err == nil {
			t.Fatalf("took over consumer %q", name)
		}
	}
	for _, name := range []string{"a.b", "a b", "a*", "a>", "a/b", `a\b`, strings.Repeat("a", maxDurable+1)} {
		cfg.Durable = name
		if _, err := NewSource(cfg); err == nil || !strings.Contains(err.Error(), "invalid durable") {
			t.Fatalf("accepted durable %q: %v", name, err)
		}
	}
	cfg.Durable, cfg.Partitions = "payments", 2
	if _, err := NewSource(cfg); err == nil {
		t.Fatal("named partitioned consumers")
	}
}

func TestDurableNames(t *testing.T) {
	long := strings.Repeat("g", 80)
	for _, test := range []struct{ group, subject, prefix string }{
		{"payments", "orders.created", "payments_orders-created_"},
		{"billing", "orders.*.eu", "billing_orders-any-eu_"},
		{"audit", "orders.>", "audit_orders-all_"},
		{"zahlung en", "bestellungen.größe", "zahlung-en_bestellungen-gr--e_"},
		{long, "orders", long[:readableDurable-9] + "_"},
	} {
		got := durableName(test.group, test.subject)
		if !strings.HasPrefix(got, test.prefix) || len(got) > readableDurable || strings.ContainsAny(got, invalidDurable) || got[len(got)-8:] != token(test.group, test.subject)[:8] {
			t.Errorf("durableName(%q, %q) = %q", test.group, test.subject, got)
		}
	}
	// Names that read alike stay distinct.
	if durableName("a", "orders.created") == durableName("a", "orders-created") || durableName(long+"x", "o") == durableName(long+"y", "o") {
		t.Fatal("colliding durable names")
	}
}

// A slow acknowledgement holds back neither the other receipts' settlements
// and heartbeats nor Fetch.
func TestSlowAckBlocksNothingElse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.AckWait = 3 * time.Second
		s := sourceFor(t, cfg)
		slow, fast, idle := makeMsg(), makeMsg(), makeMsg()
		slow.gate = make(chan struct{})
		js.consumers[0].batch = []*batch{incoming(slow, fast, idle)}
		ds := fetch(t, s, 3)
		acked := make(chan error, 1)
		go func() { acked <- ds[0].Ack(t.Context()) }()
		synctest.Wait()
		requireOK(t, ds[1].Ack(t.Context()))
		next := makeMsg()
		js.consumers[0].batch = []*batch{incoming(next)}
		requireOK(t, fetch(t, s, 1)[0].Nack(t.Context(), 0))
		time.Sleep(time.Second)
		synctest.Wait()
		if idle.progress == 0 || slow.progress != 0 || fast.ack != 1 || next.nak != 1 {
			t.Fatalf("progress %d/%d, ack %d, nak %d", idle.progress, slow.progress, fast.ack, next.nak)
		}
		close(slow.gate)
		requireOK(t, <-acked)
		requireOK(t, ds[2].Ack(t.Context()))
		if slow.ack != 1 || len(s.active) != 0 {
			t.Fatal(slow.ack, len(s.active))
		}
	})
}

// Passes over idle partitions back off to one a second, and a message is
// still picked up within a second.
func TestIdlePartitionsBackOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Partitions = 2
		s := sourceFor(t, cfg)
		k := s.leases.(*fakeKV)
		got := make(chan []dove.Delivery, 1)
		go func() { got <- fetch(t, s, 1) }()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		k.mu.Lock()
		claims := k.revision
		k.mu.Unlock()
		// 1.55s of doubling waits, then one pass a second, two claims each.
		if claims < 20 || claims > 40 {
			t.Fatalf("%d lease claims in 10s", claims)
		}
		m := makeMsg()
		c := js.consumers[1]
		c.mu.Lock()
		c.batch = []*batch{incoming(m)}
		c.mu.Unlock()
		time.Sleep(maxIdleWait)
		select {
		case ds := <-got:
			requireOK(t, ds[0].Ack(t.Context()))
		default:
			t.Fatal("message not picked up")
		}
	})
}

// A partitioned publisher routes keys to the subjects that partitioned
// sources consume, as the broker does.
func TestPartitionedPublisher(t *testing.T) {
	js, cfg := fixture()
	cfg.Partitions = 4
	b := brokerFor(t, cfg)
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		m := dove.Message{Topic: "orders", Key: key}
		requireOK(t, b.Publish(t.Context(), m))
		requireOK(t, NewPartitionedPublisher(js, 4).Publish(t.Context(), m))
		viaBroker, viaPublisher := js.raw[len(js.raw)-2].Subject, js.raw[len(js.raw)-1].Subject
		if viaBroker != viaPublisher || !strings.HasPrefix(viaPublisher, "orders.") {
			t.Fatalf("key %s: broker %s, publisher %s", key, viaBroker, viaPublisher)
		}
	}
	if err := NewPartitionedPublisher(js, -1).Publish(t.Context(), dove.Message{Topic: "orders"}); err == nil {
		t.Fatal("negative partitions")
	}
}

// The Consumer hook tunes durables without changing what dove relies on.
func TestConsumerHook(t *testing.T) {
	js, cfg := fixture()
	cfg.Partitions, cfg.AckWait = 1, time.Minute
	cfg.Consumer = func(cc *jetstream.ConsumerConfig) {
		cc.DeliverPolicy, cc.MaxDeliver = jetstream.DeliverNewPolicy, 10
		cc.FilterSubject, cc.FilterSubjects, cc.MaxAckPending, cc.AckPolicy, cc.AckWait = "other", []string{"x"}, 50, jetstream.AckNonePolicy, time.Second
	}
	sourceFor(t, cfg)
	cc := js.cc[0]
	if cc.DeliverPolicy != jetstream.DeliverNewPolicy || cc.MaxDeliver != 10 || cc.FilterSubject != "orders.0" || cc.FilterSubjects != nil ||
		cc.MaxAckPending != 1 || cc.AckPolicy != jetstream.AckExplicitPolicy || cc.AckWait != time.Minute || !strings.HasPrefix(cc.Durable, "dove_") {
		t.Fatalf("%+v", cc)
	}
}

func TestSystem(t *testing.T) {
	js, cfg := fixture()
	if dove.PublisherSystem(NewPublisher(js)) != "nats" || dove.PublisherSystem(brokerFor(t, cfg)) != "nats" {
		t.Fatal("system")
	}
}

// The meta bucket keeps rejection counts as long as the stream keeps
// messages, without limit markers, which earlier releases could not update
// away, and an acknowledgement purges without a marker lifetime. A bucket
// whose configuration the server refuses to update is used as it is.
func TestMetaBucketTTL(t *testing.T) {
	js, cfg := fixture()
	js.stream.cfg.MaxAge = 72 * time.Hour
	s := sourceFor(t, cfg)
	m := makeMsg()
	js.consumers[0].batch = []*batch{incoming(m)}
	requireOK(t, fetch(t, s, 1)[0].(dove.RejectableDelivery).Reject(t.Context(), 0))
	if len(js.kvc) != 1 || js.kvc[0].TTL != 72*time.Hour || js.kvc[0].LimitMarkerTTL != 0 {
		t.Fatalf("%+v", js.kvc)
	}
	kv := s.meta.(*fakeKV)
	m.meta.NumDelivered = 2
	js.consumers[0].batch = []*batch{incoming(m)}
	d := fetch(t, s, 1)[0]
	requireOK(t, d.Ack(t.Context()))
	if len(kv.data) != 0 || kv.purgeOpts != 0 {
		t.Fatal("purge", kv.data, kv.purgeOpts)
	}
	// A refused update keeps the bucket as it is; no bucket at all fails.
	js.refuseKV = func(jetstream.KeyValueConfig) bool { return true }
	s.meta = nil
	got, err := s.metadata(t.Context(), true)
	if err != nil || got != kv {
		t.Fatal(got, err)
	}
	clear(js.buckets)
	s.meta = nil
	if _, err := s.metadata(t.Context(), true); err == nil {
		t.Fatal("no bucket")
	}
	js.failures["stream"] = fail
	if _, err := s.metadata(t.Context(), true); !errors.Is(err, fail) {
		t.Fatal(err)
	}
}

// Delayed messages go to the new schedule subjects, or to the old ones on a
// stream that only has those, as before an upgrade.
func TestScheduleSubjects(t *testing.T) {
	due := dove.Message{Topic: "orders.created", DeliverAt: time.Now().Add(time.Hour)}
	for subjects, want := range map[string]string{
		"orders.>": "orders.created._dove_due.",
		"orders.created orders.created._mq_due.*":                            "orders.created._mq_due.",
		"orders.created orders.created._mq_due.* orders.created._dove_due.*": "orders.created._dove_due.",
	} {
		info := &jetstream.StreamConfig{Subjects: strings.Fields(subjects), AllowMsgSchedules: true}
		raw, err := wireMessage(due, 0, info)
		if err != nil || !strings.HasPrefix(raw.Subject, want) {
			t.Fatalf("%s: %v %v", subjects, raw, err)
		}
	}
	if _, err := wireMessage(due, 0, &jetstream.StreamConfig{Subjects: []string{"orders.created"}, AllowMsgSchedules: true}); !errors.Is(err, dove.ErrUnsupported) {
		t.Fatal(err)
	}
}

// NewSubscription takes the subscription apart from the stream settings and
// ignores the deprecated fields, which NewSource still reads.
func TestNewSubscription(t *testing.T) {
	js, cfg := fixture()
	cfg.Topic, cfg.Group, cfg.Durable = "ignored", "ignored", "ignored"
	s, err := NewSubscription(cfg, Subscription{Topic: "orders.created", Group: "billing", Durable: "billing"})
	requireOK(t, err)
	t.Cleanup(func() { _ = s.Close() })
	if got := js.cc[0]; got.Durable != "billing" || got.FilterSubject != "orders.created" || s.Describe().Group != "billing" {
		t.Fatalf("%+v %+v", got, s.Describe())
	}
	if _, err := NewSubscription(cfg, Subscription{Topic: "orders.created"}); err == nil {
		t.Fatal("missing group")
	}
}

func TestFailedSettlementStopsHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.AckWait = time.Second
		s := sourceFor(t, cfg)
		defer s.Close()
		for _, op := range []string{"ack", "nak", "cancel"} {
			m := makeMsg()
			js.consumers[0].batch = []*batch{incoming(m)}
			d := fetch(t, s, 1)[0]
			m.failures[op] = fail
			switch op {
			case "ack":
				requireError(t, d.Ack(t.Context()), fail)
			case "nak":
				requireError(t, d.Nack(t.Context(), 0), fail)
			case "cancel":
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				requireError(t, d.Nack(ctx, 0), context.Canceled)
			}
			time.Sleep(2 * cfg.AckWait)
			synctest.Wait()
			if m.progress != 0 {
				t.Fatalf("%s still receiving heartbeats", op)
			}
			requireError(t, d.Ack(t.Context()), errInactive)
		}
	})
}

func TestPermanentPublicationFailures(t *testing.T) {
	js, _ := fixture()
	p := NewPublisher(js)
	js.failures["subject"] = fail
	for _, when := range []time.Time{{}, time.Now().Add(time.Hour)} {
		if err := p.Publish(t.Context(), dove.Message{Topic: "invalid.*", DeliverAt: when}); !permanent(err) {
			t.Errorf("invalid topic: %v", err)
		}
	}
	js.failures["publish"] = natsgo.ErrBadHeaderMsg
	if err := p.Publish(t.Context(), dove.Message{Topic: "orders"}); !permanent(err) || !errors.Is(err, natsgo.ErrBadHeaderMsg) {
		t.Errorf("header: %v", err)
	}
	js.failures["publish"] = natsgo.ErrMaxPayload
	err := p.Publish(t.Context(), dove.Message{Topic: "orders"})
	if !permanent(err) || !errors.Is(err, dove.ErrTooLarge) || !errors.Is(err, natsgo.ErrMaxPayload) {
		t.Errorf("size: %v", err)
	}
}

// A renewal in flight when the source closes must not revoke its receipt,
// which Close would then neither return nor release.
func TestCloseDuringRenewReturnsReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Partitions = 1
		cfg.AckWait = 3 * time.Second
		b := brokerFor(t, cfg)
		active, err := b.Subscribe("orders.kind", "g")
		requireOK(t, err)
		s := active.(*Source)
		msg := makeMsg()
		js.consumers[0].batch = []*batch{incoming(msg)}
		_ = fetch(t, s, 1)
		gate := make(chan struct{})
		for _, kv := range js.buckets {
			kv.mu.Lock()
			kv.updateGate = gate
			kv.mu.Unlock()
		}
		time.Sleep(time.Second)
		synctest.Wait() // the heartbeat waits in Update
		closed := make(chan error, 1)
		go func() { closed <- b.Close() }()
		synctest.Wait()
		close(gate)
		requireOK(t, <-closed)
		if msg.nak != 1 {
			t.Fatalf("receipt renewed during Close was not returned: nak=%d", msg.nak)
		}
	})
}

type cancelingMsg struct {
	*fakeMsg
	cancel context.CancelFunc
}

func (m cancelingMsg) Metadata() (*jetstream.MsgMetadata, error) {
	m.cancel()
	return nil, fail
}

// A failed receipt returns the ones pulled before it even when the failure
// ended the fetch's context.
func TestFailedReceiptReturnsEarlierOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		s := sourceFor(t, cfg)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := makeMsg()
		js.consumers[0].batch = []*batch{incoming(first, cancelingMsg{makeMsg(), cancel})}
		if _, err := s.Fetch(ctx, 2); err == nil {
			t.Fatal("fetch succeeded")
		}
		if first.nak != 1 {
			t.Fatalf("earlier receipt not returned: nak=%d", first.nak)
		}
	})
}

// A missing metadata bucket is remembered briefly, so a burst of
// redeliveries looks it up once.
func TestMissingMetaBucketIsCached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		s := sourceFor(t, cfg)
		redelivered := func() *fakeMsg {
			m := makeMsg()
			m.meta.NumDelivered = 2
			return m
		}
		before := js.kvLookups
		js.consumers[0].batch = []*batch{incoming(redelivered(), redelivered())}
		for _, d := range fetch(t, s, 2) {
			requireOK(t, d.Ack(t.Context()))
		}
		if got := js.kvLookups - before; got != 1 {
			t.Fatalf("lookups in a burst = %d", got)
		}
		time.Sleep(2 * metaRecheck)
		js.consumers[0].batch = []*batch{incoming(redelivered())}
		requireOK(t, fetch(t, s, 1)[0].Ack(t.Context()))
		if got := js.kvLookups - before; got != 2 {
			t.Fatalf("lookups after the recheck interval = %d", got)
		}
	})
}

// A publication waiting for the server holds back neither Close nor other
// publications.
func TestCloseDoesNotWaitForPublications(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		js.publishGate = make(chan struct{})
		b := brokerFor(t, cfg)
		published := make(chan error, 1)
		go func() { published <- b.Publish(t.Context(), dove.Message{Topic: "orders"}) }()
		synctest.Wait()
		requireOK(t, b.Close())
		requireError(t, b.Publish(t.Context(), dove.Message{Topic: "orders"}), io.ErrClosedPipe)
		close(js.publishGate)
		requireOK(t, <-published)
	})
}
