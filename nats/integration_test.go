//go:build integration

package nats_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
	"github.com/luminyra/dove/nats"
	"github.com/luminyra/errs"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestIntegrationNATSRedeliveryAndDeadLetter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	conn, err := natsgo.Connect(integrationURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "ORDERS")
	p := nats.NewPublisher(js)
	cfg := nats.Config{JS: js, Stream: "ORDERS", Topic: "orders.created", Group: "payments"}
	s, err := nats.NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := p.Publish(ctx, dove.Message{Topic: cfg.Topic, Key: "o7", Payload: []byte("charge")}); err != nil {
		t.Fatal(err)
	}
	d, err := s.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	id := d[0].Message().ID
	if id == "" || d[0].Attempt() != 1 {
		t.Fatal(d[0].Message())
	}
	if err := d[0].Nack(ctx, 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	d, err = s.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if d[0].Message().ID != id || d[0].Message().Key != "o7" || d[0].Attempt() != 2 {
		t.Fatal(d[0].Message())
	}
	if err := d[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(ctx, dove.Message{Topic: cfg.Topic, ID: "declined"}); err != nil {
		t.Fatal(err)
	}
	c := dove.NewConsumer(s, func(context.Context, dove.Message) error { return dove.Permanent(errors.New("declined")) }, dove.ConsumerConfig{DeadLetter: p})
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cfg.Topic += ".dlq"
	cfg.Group = "audit"
	audit, err := nats.NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer audit.Close()
	dead, err := audit.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	msg := dead[0].Message()
	if msg.ID != "declined" || msg.Headers["dove-original-topic"] != "orders.created" || msg.Headers["dove-error"] != "declined" {
		t.Fatal(msg)
	}
	if err := dead[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationNATSContract(t *testing.T) {
	dovetest.Run(t, dovetest.Features{ConsumerGroups: true, Persistent: true, KeyOrder: true, PublishDedup: true, Delay: true, Atomic: true, Reject: true, Describe: true}, func(t *testing.T) dove.Broker {
		cfg := integrationStream(t, "CONTRACT", []string{"orders.>"})
		b, err := nats.NewBroker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return b
	})
}

// clockSkew is how far ahead of the test's clock the server's may run.
const clockSkew = 250 * time.Millisecond

func integrationStream(t *testing.T, name string, subjects []string) nats.Config {
	t.Helper()
	conn, err := natsgo.Connect(integrationURL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{Name: name, Subjects: subjects, AllowMsgSchedules: true, AllowAtomicPublish: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := js.DeleteStream(context.Background(), name); err != nil {
			t.Error(err)
		}
	})
	return nats.Config{JS: js, Stream: name, Partitions: 2}
}

func TestIntegrationNATSPartitionHandoff(t *testing.T) {
	cfg := integrationStream(t, "HANDOFF", []string{"handoff.>"})
	b1, err := nats.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := nats.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b1.Close(); _ = b2.Close() })
	topic := "handoff.ordered"
	open := func(b dove.Broker, g string) dove.Source {
		s, err := b.Subscribe(topic, g)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s1, s2, independent := open(b1, "pay"), open(b2, "pay"), open(b2, "audit")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fetch := func(s dove.Source) dove.Delivery {
		ds, err := s.Fetch(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		return ds[0]
	}
	for _, id := range []string{"first", "second"} {
		if err := b1.Publish(ctx, dove.Message{Topic: topic, Key: "shared", ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	held := fetch(s1)
	if held.Message().ID != "first" {
		t.Fatal(held.Message())
	}
	expired, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	if ds, err := s2.Fetch(expired, 1); !errors.Is(err, context.DeadlineExceeded) || len(ds) != 0 {
		t.Fatalf("replica acquired occupied partition: %v %v", ds, err)
	}
	stop()
	if err := held.(dove.RejectableDelivery).Reject(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err := b1.Close(); err != nil {
		t.Fatal(err)
	}
	retry := fetch(s2)
	if retry.Message().ID != "first" || retry.(dove.RejectableDelivery).Rejected() != 1 || len(retry.Message().Headers) != 0 || retry.Attempt() != 2 {
		t.Fatal(retry.Message(), retry.Attempt())
	}
	if err := retry.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	next := fetch(s2)
	if next.Message().ID != "second" {
		t.Fatal(next.Message())
	}
	if err := next.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	own := fetch(independent)
	if own.(dove.RejectableDelivery).Rejected() != 0 || len(own.Message().Headers) != 0 || own.Message().ID != "first" {
		t.Fatal(own.Message())
	}
	if err := own.Ack(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationNATSLegacyDurableResume(t *testing.T) {
	cfg := integrationStream(t, "LEGACY", []string{"legacy.>"})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg.Partitions, cfg.Topic, cfg.Group = 0, "legacy.events", "existing"
	c, err := cfg.JS.CreateOrUpdateConsumer(ctx, cfg.Stream, jetstream.ConsumerConfig{Durable: cfg.Group, FilterSubject: cfg.Topic, AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	p := nats.NewPublisher(cfg.JS)
	for _, id := range []string{"past", "new"} {
		if err := p.Publish(ctx, dove.Message{Topic: cfg.Topic, ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	first, err := c.Next(jetstream.FetchContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	if err := first.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.Durable = cfg.Group // Keep the durable created before derived names.
	s, err := nats.NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ds, err := s.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if ds[0].Message().ID != "new" {
		t.Fatal("existing durable restarted", ds[0].Message())
	}
	if err := ds[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
}

// One group subscribing to two subjects receives each subject's messages on
// its own subscription, and an explicit durable is never repointed.
func TestIntegrationNATSGroupSubjects(t *testing.T) {
	cfg := integrationStream(t, "SUBJECTS", []string{"subjects.>"})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg.Partitions, cfg.Group = 0, "payments"
	p := nats.NewPublisher(cfg.JS)
	sources := map[string]*nats.Source{}
	for _, topic := range []string{"subjects.created", "subjects.cancelled"} {
		cfg.Topic = topic
		s, err := nats.NewSource(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		sources[topic] = s
		if err := p.Publish(ctx, dove.Message{Topic: topic, ID: topic}); err != nil {
			t.Fatal(err)
		}
	}
	for topic, s := range sources {
		ds, err := s.Fetch(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(ds) != 1 || ds[0].Message().ID != topic {
			t.Fatalf("subscription to %s received %d messages, first %v", topic, len(ds), ds[0].Message())
		}
		if err := ds[0].Ack(ctx); err != nil {
			t.Fatal(err)
		}
	}
	cfg.Durable = "payments"
	cfg.Topic = "subjects.created"
	s, err := nats.NewSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	cfg.Topic = "subjects.cancelled"
	if s, err := nats.NewSource(cfg); err == nil {
		s.Close()
		t.Fatal("repointed an explicit durable")
	}
}

func TestIntegrationNATSReplicaDisconnect(t *testing.T) {
	cfg := integrationStream(t, "DISCONNECT", []string{"disconnect.>"})
	cfg.Partitions, cfg.AckWait = 1, time.Second
	b, err := nats.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	consumer, err := b.Subscribe("disconnect.jobs", "g")
	if err != nil {
		t.Fatal(err)
	}
	crashed, err := natsgo.Connect(integrationURL(t), natsgo.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}
	defer crashed.Close()
	cfg.JS, err = jetstream.New(crashed)
	if err != nil {
		t.Fatal(err)
	}
	old, err := nats.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	oldSource, err := old.Subscribe("disconnect.jobs", "g")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	if err := b.Publish(ctx, dove.Message{Topic: "disconnect.jobs", ID: "recover", Key: "one"}); err != nil {
		t.Fatal(err)
	}
	ds, err := oldSource.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	crashed.Close()
	resumed, err := consumer.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if resumed[0].Message().ID != "recover" || resumed[0].Attempt() <= ds[0].Attempt() {
		t.Fatal(resumed)
	}
	if err := resumed[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ds[0].Ack(ctx); err == nil {
		t.Fatal("stale lease acknowledged a recovered message")
	}
}

func TestIntegrationNATSAtomicFailureLeavesStreamIntact(t *testing.T) {
	cfg := integrationStream(t, "BATCH", []string{"batch.>"})
	b, err := nats.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	p := b.(dove.AtomicPublisher)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	duplicate := dove.Message{Topic: "batch.created", ID: "same"}
	if err := b.Publish(ctx, duplicate); err != nil {
		t.Fatal(err)
	}
	err = p.PublishAtomic(ctx, dove.Message{Topic: "batch.created", ID: "new"}, duplicate)
	var api *jetstream.APIError
	if !errors.As(err, &api) || api.ErrorCode != 10201 {
		t.Fatalf("duplicate batch returned %v", err)
	}
	if err := p.PublishAtomic(ctx, dove.Message{Topic: "batch.created", ID: "new"}, dove.Message{Topic: "outside.stream", ID: "foreign"}); !errors.Is(err, dove.ErrUnsupported) {
		t.Fatalf("cross-stream batch returned %v", err)
	}
	stream, err := cfg.JS.Stream(ctx, cfg.Stream)
	if err != nil {
		t.Fatal(err)
	}
	if count := stream.CachedInfo().State.Msgs; count != 1 {
		t.Fatalf("failed batches changed stream size to %d", count)
	}
}

// A partitioned publisher reaches partitioned sources, and receipts of
// different partitions settle independently.
func TestIntegrationNATSPartitionedPublisher(t *testing.T) {
	cfg := integrationStream(t, "PARTED", []string{"parted.>"})
	sub := nats.Subscription{Topic: "parted.events", Group: "workers"}
	s, err := nats.NewSubscription(cfg, sub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p := nats.NewPartitionedPublisher(cfg.JS, cfg.Partitions)
	keys := map[string]bool{}
	for i := 0; len(keys) < 4; i++ {
		key := fmt.Sprint("k", i)
		keys[key] = true
		if err := p.Publish(ctx, dove.Message{Topic: sub.Topic, Key: key, ID: key}); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for len(seen) < len(keys) {
		ds, err := s.Fetch(ctx, 2)
		if err != nil {
			t.Fatal(err, seen)
		}
		var wg sync.WaitGroup
		for _, d := range ds {
			seen[d.Message().ID] = true
			wg.Go(func() {
				if err := d.Ack(ctx); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
	}
}

// A schedule that a release before v0.2.0 published under the old token is
// still delivered to its topic, next to one under the new token.
func TestIntegrationNATSLegacyScheduleDelivered(t *testing.T) {
	cfg := integrationStream(t, "LEGACYDUE", []string{"legacydue.>"})
	cfg.Partitions = 0
	sub := nats.Subscription{Topic: "legacydue.events", Group: "workers"}
	s, err := nats.NewSubscription(cfg, sub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	due := time.Now().Add(2 * time.Second).UTC().Truncate(time.Second).Add(time.Second)
	old := natsgo.NewMsg(sub.Topic + "._mq_due.legacy")
	old.Header.Set("Dove-Id", "legacy")
	old.Header.Set("Dove-Topic", sub.Topic)
	old.Header.Set(jetstream.ScheduleHeader, "@at "+due.Format(time.RFC3339))
	old.Header.Set(jetstream.ScheduleTargetHeader, sub.Topic)
	if _, err := cfg.JS.PublishMsg(ctx, old); err != nil {
		t.Fatal(err)
	}
	b, err := nats.NewBroker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if err := b.Publish(ctx, dove.Message{Topic: sub.Topic, ID: "current", DeliverAt: due}); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for len(seen) < 2 {
		ds, err := s.Fetch(ctx, 2)
		if err != nil {
			t.Fatal(err, seen)
		}
		for _, d := range ds {
			// The server's clock may run a little ahead of the test's, as in a
			// Docker Desktop VM.
			if early := time.Until(due); early > clockSkew {
				t.Fatal("delivered", early, "before it was due", d.Message())
			}
			seen[d.Message().ID] = true
			if err := d.Ack(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	if !seen["legacy"] || !seen["current"] {
		t.Fatal(seen)
	}
}

// The meta bucket expires rejection counts with the stream's MaxAge, without
// limit markers, so that instances of this and earlier releases can update
// it in turn during an upgrade.
func TestIntegrationNATSMetaBucketTTL(t *testing.T) {
	conn, err := natsgo.Connect(integrationURL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "METATTL", Subjects: []string{"metattl.>"}, MaxAge: time.Hour}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.DeleteStream(context.Background(), "METATTL") })
	// A bucket left by an earlier release, without a TTL, is updated.
	sum := sha256.Sum256([]byte("7:METATTL"))
	bucket := "DOVE_META_" + hex.EncodeToString(sum[:])[:16]
	if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.DeleteKeyValue(context.Background(), bucket) })
	cfg := nats.Config{JS: js, Stream: "METATTL"}
	sub := nats.Subscription{Topic: "metattl.events", Group: "workers"}
	s, err := nats.NewSubscription(cfg, sub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	p := nats.NewPublisher(js)
	if err := p.Publish(ctx, dove.Message{Topic: sub.Topic, ID: "a"}); err != nil {
		t.Fatal(err)
	}
	ds, err := s.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds[0].(dove.RejectableDelivery).Reject(ctx, 0); err != nil {
		t.Fatal(err)
	}
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	st, err := kv.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.TTL() != time.Hour || st.LimitMarkerTTL() != 0 {
		t.Fatalf("bucket TTL %v, marker TTL %v on %s", st.TTL(), st.LimitMarkerTTL(), conn.ConnectedServerVersion())
	}
	ds, err = s.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	// An earlier release's update, without a TTL, is accepted, and so is
	// this release's again.
	if _, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket}); err != nil {
		t.Fatal("earlier release refused:", err)
	}
	s2, err := nats.NewSubscription(cfg, sub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s2.Close() })
	if err := p.Publish(ctx, dove.Message{Topic: sub.Topic, ID: "b"}); err != nil {
		t.Fatal(err)
	}
	ds, err = s2.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds[0].(dove.RejectableDelivery).Reject(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if st, err := kv.Status(ctx); err != nil || st.TTL() != time.Hour {
		t.Fatal("bucket not updated again", err)
	}
}

func TestIntegrationNATSDirectContract(t *testing.T) {
	dovetest.RunDirect(t, func(t *testing.T) dove.DirectBroker {
		d, err := nats.NewDirect(nats.DirectConfig{Conn: integrationConn(t), Prefix: "contract.direct"})
		if err != nil {
			t.Fatal(err)
		}
		return d
	})
}

func TestIntegrationNATSRequestContract(t *testing.T) {
	dovetest.RunRequest(t, func(t *testing.T) dove.RequestBroker {
		x, err := nats.NewExchange(nats.ExchangeConfig{Conn: integrationConn(t), Prefix: "contract.rpc"})
		if err != nil {
			t.Fatal(err)
		}
		return x
	})
}

func TestIntegrationNATSRequestAcrossConnections(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	backend, err := nats.NewExchange(nats.ExchangeConfig{Conn: integrationConn(t), Prefix: "im.rpc"})
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	gateway, err := nats.NewExchange(nats.ExchangeConfig{Conn: integrationConn(t), Prefix: "im.rpc"})
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	if _, err := gateway.Request(ctx, dove.Message{Topic: "chat"}); !errors.Is(err, dove.ErrNoResponders) {
		t.Fatalf("Request before any responder = %v", err)
	}
	served := make([]atomic.Int64, 2)
	for i := range served {
		calls, err := backend.Answer("chat", "chat")
		if err != nil {
			t.Fatal(err)
		}
		r := dove.NewResponder(calls, func(_ context.Context, req dove.Message) (dove.Message, error) {
			served[i].Add(1)
			if req.Headers["Im-User"] == "" {
				return dove.Message{}, errs.New("anonymous", errs.Code.Attr("UNAUTHENTICATED"))
			}
			return dove.Message{Payload: append([]byte("re:"), req.Payload...)}, nil
		}, dove.ResponderConfig{Concurrency: 8})
		if err := r.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := r.Shutdown(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	const n = 100
	for i := range n {
		reply, err := gateway.Request(ctx, dove.Message{Topic: "chat", Payload: fmt.Append(nil, i), Headers: map[string]string{"Im-User": "u1"}})
		if err != nil || string(reply.Payload) != fmt.Sprint("re:", i) {
			t.Fatalf("Request %d = %q, %v", i, reply.Payload, err)
		}
	}
	_, err = gateway.Request(ctx, dove.Message{Topic: "chat"})
	if code, _ := errs.Code.From(err); !errors.Is(err, dove.ErrRemote) || code != "UNAUTHENTICATED" {
		t.Fatalf("anonymous Request = %v", err)
	}
	// The queue group spreads requests over both responders.
	if served[0].Load() == 0 || served[1].Load() == 0 || served[0].Load()+served[1].Load() != n+1 {
		t.Fatalf("responders served %d and %d", served[0].Load(), served[1].Load())
	}
}

// integrationURL returns the address of the disposable server. There is no
// default: an empty address would be that of a server on this computer.
func integrationURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("NATS_URL")
	if url == "" {
		t.Fatal("NATS_URL is not set; run make integration-nats")
	}
	return url
}

func integrationConn(t *testing.T) *natsgo.Conn {
	t.Helper()
	conn, err := natsgo.Connect(integrationURL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return conn
}

func TestIntegrationNATSDirectAcrossConnections(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	node, err := nats.NewDirect(nats.DirectConfig{Conn: integrationConn(t), PendingMsgs: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	chat, err := nats.NewDirect(nats.DirectConfig{Conn: integrationConn(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer chat.Close()
	r, err := node.Listen("node-9", "")
	if err != nil {
		t.Fatal(err)
	}
	// Listen confirmed the subscription, so another connection reaches it at once.
	const sent = 50
	for i := range sent {
		if err := chat.Publish(ctx, dove.Message{Topic: "node-9", ID: fmt.Sprint(i), Headers: map[string]string{"traceparent": "tp"}}); err != nil {
			t.Fatal(err)
		}
	}
	// A receiver that falls behind keeps the first messages and reports the rest.
	received, dropped, last := 0, 0, -1
	for received+dropped < sent {
		m, err := r.Receive(ctx)
		if n, ok := dove.DropCount.From(err); ok {
			dropped += n
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var i int
		fmt.Sscan(m.ID, &i)
		if i <= last || m.Topic != "node-9" || m.Headers["traceparent"] != "tp" {
			t.Fatalf("received %+v after %d", m, last)
		}
		last = i
		received++
	}
	if dropped == 0 || received == 0 {
		t.Fatalf("received %d, dropped %d", received, dropped)
	}
}
