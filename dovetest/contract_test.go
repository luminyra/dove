package dovetest_test

import (
	"context"
	"testing"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
)

// basicBroker models a transport without optional capabilities. The wire ID
// is distinct for every publication, while the application ID survives retries.
type basicBroker struct{ b *dove.Memory }

func (b *basicBroker) Publish(ctx context.Context, msgs ...dove.Message) error {
	for _, m := range msgs {
		if !m.DeliverAt.IsZero() {
			return dove.ErrUnsupported
		}
	}
	for _, m := range msgs {
		m.Headers = map[string]string{"app-id": m.ID}
		m.ID = ""
		if err := b.b.Publish(ctx, m); err != nil {
			return err
		}
	}
	return nil
}
func (b *basicBroker) PublishAtomic(context.Context, ...dove.Message) error {
	return dove.ErrUnsupported
}
func (b *basicBroker) As(any) bool  { return false }
func (b *basicBroker) Close() error { return b.b.Close() }
func (b *basicBroker) Subscribe(topic, group string) (dove.Source, error) {
	s, err := b.b.Subscribe(topic, group)
	return basicSource{s}, err
}

type basicSource struct{ dove.Source }

func (s basicSource) Fetch(ctx context.Context, n int) ([]dove.Delivery, error) {
	ds, err := s.Source.Fetch(ctx, n)
	for i, d := range ds {
		ds[i] = basicDelivery{d}
	}
	return ds, err
}

type basicDelivery struct{ dove.Delivery }

func (d basicDelivery) Message() dove.Message {
	m := d.Delivery.Message()
	m.ID = m.Headers["app-id"]
	return m
}
func TestBasicBroker(t *testing.T) {
	dovetest.Run(t, dovetest.Features{}, func(*testing.T) dove.Broker { return &basicBroker{b: dove.NewMemory()} })
}
