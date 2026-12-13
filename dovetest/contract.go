// Package dovetest verifies behavior shared by message brokers.
package dovetest

import (
	"context"
	"errors"
	"io"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
)

// Features describes guarantees provided by the broker under test.
type Features struct {
	// ConsumerGroups allows independent groups to consume the same publication.
	ConsumerGroups bool
	// Persistent retains publications across subscriptions.
	Persistent bool
	// Delay honors future delivery times.
	Delay bool
	// KeyOrder routes a key to one replica in order.
	KeyOrder bool
	// Atomic supports all-or-nothing publication.
	Atomic bool
	// PublishDedup suppresses repeat publications with the same ID.
	PublishDedup bool
	// Reject preserves per-group protective rejection counts across redelivery.
	Reject bool
	// Describe reports the system, topic and group of a subscription.
	Describe bool
}

// Run exercises a fresh broker for each case. Configure it for subjects under
// orders.*. The factory can register external cleanup with t.Cleanup.
func Run(t *testing.T, f Features, newBroker func(t *testing.T) dove.Broker) {
	t.Helper()
	run := func(name string, test func(*testing.T, context.Context, dove.Broker)) {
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
			if _, ok := b.(*dove.Memory); ok {
				synctest.Test(t, exercise)
			} else {
				exercise(t)
			}
		})
	}

	run("Capabilities", func(t *testing.T, _ context.Context, b dove.Broker) {
		for c, want := range map[dove.Capability]bool{dove.CapDelay: f.Delay, dove.CapKeyOrder: f.KeyOrder, dove.CapAtomic: f.Atomic, dove.CapPublishDedup: f.PublishDedup} {
			if got := dove.Supports(b, c); got != want {
				t.Errorf("Supports(%d) = %v, want %v", c, got, want)
			}
		}
		var unrelated struct{}
		if b.As(&unrelated) || dove.Supports(b, 0) {
			t.Fatal("reported an unknown capability or type")
		}
	})
	run("BatchAndRetry", func(t *testing.T, ctx context.Context, b dove.Broker) {
		const topic = "orders.batch"
		s := subscribe(t, b, topic, "payment")
		if _, err := s.Fetch(ctx, 0); err == nil {
			t.Fatal("accepted nonpositive fetch limit")
		}
		ids := map[string]bool{}
		for _, id := range []string{"batch-1", "batch-2", "batch-3"} {
			publish(t, ctx, b, dove.Message{Topic: topic, ID: id, Key: "order"})
		}
		for len(ids) < 3 {
			ds, err := s.Fetch(ctx, 2)
			if err != nil || len(ds) < 1 || len(ds) > 2 {
				t.Fatalf("Fetch = %d, %v", len(ds), err)
			}
			for _, d := range ds {
				m := d.Message()
				if m.Topic != topic || m.Key != "order" || m.Time.IsZero() || d.Attempt() != 1 {
					t.Fatalf("delivery = %+v, attempt %d", m, d.Attempt())
				}
				if ids[m.ID] {
					t.Fatalf("duplicate receipt %q before acknowledgement", m.ID)
				}
				ids[m.ID] = true
				requireOK(t, d.Ack(ctx))
			}
		}
		publish(t, ctx, b, dove.Message{Topic: topic, ID: "retry"})
		d := one(t, ctx, s)
		requireOK(t, d.Nack(ctx, 0))
		d = one(t, ctx, s)
		if m := d.Message(); m.ID != "retry" || d.Attempt() < 2 {
			t.Fatalf("redelivery = %+v, attempt %d", m, d.Attempt())
		}
		requireOK(t, d.Ack(ctx))
	})
	run("Describe", func(t *testing.T, _ context.Context, b dove.Broker) {
		const topic, group = "orders.describe", "payments"
		source, ok := subscribe(t, b, topic, group).(dove.DescribedSource)
		if ok != f.Describe {
			t.Fatalf("DescribedSource implemented = %t, want %t", ok, f.Describe)
		}
		if ok {
			if info := source.Describe(); info.Topic != topic || info.Group != group || info.System == "" {
				t.Fatalf("Describe = %+v for %s/%s", info, topic, group)
			}
		}
	})
	run("Reject", func(t *testing.T, ctx context.Context, b dove.Broker) {
		const topic = "orders.reject"
		first := subscribe(t, b, topic, "payments")
		var other dove.Source
		if f.Reject && f.ConsumerGroups {
			other = subscribe(t, b, topic, "audit")
		}
		headers := map[string]string{"Tenant": "west"}
		publish(t, ctx, b, dove.Message{Topic: topic, ID: "policy", Headers: maps.Clone(headers)})
		d := one(t, ctx, first)
		if _, ok := d.(dove.RejectableDelivery); ok != f.Reject {
			t.Fatalf("RejectableDelivery implemented = %t, want %t", ok, f.Reject)
		}
		if !f.Reject {
			requireOK(t, d.Ack(ctx))
			return
		}
		check := func(d dove.Delivery, attempt, rejected int) dove.RejectableDelivery {
			t.Helper()
			r, ok := d.(dove.RejectableDelivery)
			if !ok || r.Attempt() != attempt || r.Rejected() != rejected {
				t.Fatalf("delivery = %+v, want attempt %d and %d rejections", d, attempt, rejected)
			}
			m := r.Message()
			// Some transports expose the delivery attempt on retry records.
			// Every other header must still belong to the published message.
			visible := maps.Clone(m.Headers)
			delete(visible, "dove-attempt")
			if m.ID != "policy" || !maps.Equal(visible, headers) {
				t.Fatalf("unexpected redelivery message or headers: %+v", m)
			}
			return r
		}
		requireOK(t, check(d, 1, 0).Reject(ctx, 0))
		requireOK(t, check(one(t, ctx, first), 2, 1).Reject(ctx, 0))
		if other != nil {
			requireOK(t, check(one(t, ctx, other), 1, 0).Nack(ctx, 0))
			requireOK(t, check(one(t, ctx, other), 2, 0).Reject(ctx, 0))
			requireOK(t, check(one(t, ctx, other), 3, 1).Ack(ctx))
		}
		requireOK(t, check(one(t, ctx, first), 3, 2).Nack(ctx, 0))
		requireOK(t, check(one(t, ctx, first), 4, 2).Ack(ctx))
	})
	run("GroupAndRetention", func(t *testing.T, ctx context.Context, b dove.Broker) {
		const topic = "orders.groups"
		s := subscribe(t, b, topic, "first")
		var other dove.Source
		if f.ConsumerGroups {
			other = subscribe(t, b, topic, "second")
		}
		publish(t, ctx, b, dove.Message{Topic: topic, ID: "groups"})
		ackID(t, ctx, s, "groups")
		if other != nil {
			ackID(t, ctx, other, "groups")
		}
		if f.Persistent {
			ackID(t, ctx, subscribe(t, b, topic, "late"), "groups")
		}
	})
	run("KeyOrder", func(t *testing.T, ctx context.Context, b dove.Broker) {
		const topic = "orders.ordered"
		s := subscribe(t, b, topic, "ordered")
		o, ok := s.(dove.KeyOrderedSource)
		if (ok && o.KeyOrdered()) != f.KeyOrder {
			t.Fatal("ordered source disagrees with features")
		}
		if !f.KeyOrder {
			c := dove.NewConsumer(s, func(context.Context, dove.Message) error { return nil }, dove.ConsumerConfig{Ordering: dove.OrderByKey})
			if err := c.Start(ctx); !errors.Is(err, dove.ErrUnsupported) {
				t.Fatalf("Start = %v", err)
			}
			return
		}
		for _, id := range []string{"first", "second"} {
			publish(t, ctx, b, dove.Message{Topic: topic, Key: "same", ID: id})
		}
		for _, id := range []string{"first", "second"} {
			ackID(t, ctx, s, id)
		}
	})
	run("Delay", func(t *testing.T, ctx context.Context, b dove.Broker) {
		const topic = "orders.scheduled"
		s := subscribe(t, b, topic, "delayed")
		due := time.Now().Add(2 * time.Second).Truncate(time.Second)
		err := b.Publish(ctx, dove.Message{Topic: topic, ID: "later", DeliverAt: due})
		if !f.Delay {
			if !errors.Is(err, dove.ErrUnsupported) {
				t.Fatalf("delayed publish = %v", err)
			}
			return
		}
		requireOK(t, err)
		d := one(t, ctx, s)
		if time.Now().Before(due) || d.Message().ID != "later" {
			t.Fatal("message delivered before its scheduled time or with wrong ID")
		}
		requireOK(t, d.Ack(ctx))
	})
	run("Atomic", func(t *testing.T, ctx context.Context, b dove.Broker) {
		const topic = "orders.atomic"
		s := subscribe(t, b, topic, "atomic")
		p, ok := b.(dove.AtomicPublisher)
		if !f.Atomic {
			if ok && !errors.Is(p.PublishAtomic(ctx, dove.Message{Topic: topic}), dove.ErrUnsupported) {
				t.Fatal("unavailable atomic publication succeeded")
			}
			return
		}
		if !ok {
			t.Fatal("missing AtomicPublisher")
		}
		if err := p.PublishAtomic(ctx, dove.Message{Topic: topic, ID: "partial"}, dove.Message{}); err == nil {
			t.Fatal("invalid atomic batch succeeded")
		}
		if err := p.PublishAtomic(ctx, dove.Message{Topic: topic, ID: "one", Key: "same"}, dove.Message{Topic: topic, ID: "two", Key: "same"}); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"one", "two"} {
			ackID(t, ctx, s, id)
		}
	})
	run("PublishDedup", func(t *testing.T, ctx context.Context, b dove.Broker) {
		const topic = "orders.dedup"
		s := subscribe(t, b, topic, "dedup")
		for _, id := range []string{"same", "same", "end"} {
			publish(t, ctx, b, dove.Message{Topic: topic, ID: id, Key: "one"})
		}
		want := []string{"same", "same", "end"}
		if f.PublishDedup {
			want = []string{"same", "end"}
		}
		for _, id := range want {
			ackID(t, ctx, s, id)
		}
	})

	run("Close", func(t *testing.T, ctx context.Context, b dove.Broker) {
		// A closed source reports io.ErrClosedPipe to a blocked Fetch and to
		// every later one, which tells a dove.Consumer to stop.
		s := subscribe(t, b, "orders.closed", "closed")
		blocked := make(chan error, 1)
		go func() {
			_, err := s.Fetch(ctx, 1)
			blocked <- err
		}()
		time.Sleep(10 * time.Millisecond)
		requireOK(t, s.Close())
		if err := <-blocked; !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("blocked Fetch after Close = %v; want io.ErrClosedPipe", err)
		}
		if _, err := s.Fetch(ctx, 1); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("Fetch after Close = %v; want io.ErrClosedPipe", err)
		}
	})
}

func subscribe(t *testing.T, b dove.Broker, topic, group string) dove.Source {
	t.Helper()
	s, err := b.Subscribe(topic, group)
	requireOK(t, err)
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}
func publish(t *testing.T, ctx context.Context, b dove.Broker, m dove.Message) {
	t.Helper()
	requireOK(t, b.Publish(ctx, m))
}
func one(t *testing.T, ctx context.Context, s dove.Source) dove.Delivery {
	t.Helper()
	ds, err := s.Fetch(ctx, 1)
	if err != nil || len(ds) != 1 {
		t.Fatalf("Fetch = %d, %v", len(ds), err)
	}
	return ds[0]
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func ackID(t *testing.T, ctx context.Context, s dove.Source, id string) {
	t.Helper()
	d := one(t, ctx, s)
	if d.Message().ID != id {
		t.Fatalf("got %q, want %q", d.Message().ID, id)
	}
	requireOK(t, d.Ack(ctx))
}
