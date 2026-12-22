//go:build integration

package nats_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/nats"
	"github.com/nats-io/nats.go/jetstream"
)

// countedJS counts the requests that a publisher makes about its stream.
type countedJS struct {
	jetstream.JetStream
	lookups, creates atomic.Int64
}

func (j *countedJS) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	j.lookups.Add(1)
	return j.JetStream.Stream(ctx, name)
}

func (j *countedJS) CreateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	j.creates.Add(1)
	return j.JetStream.CreateStream(ctx, cfg)
}

func TestIntegrationNATSStreamPublisherRecreatesStream(t *testing.T) {
	conn := integrationConn(t)
	raw, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.DeleteStream(context.Background(), "OWNED") })
	js := &countedJS{JetStream: raw}
	p := nats.NewStreamPublisher(js, jetstream.StreamConfig{Name: "OWNED", Subjects: []string{"owned.>"}, MaxAge: time.Hour})
	event := dove.Message{Topic: "owned.created", ID: "one"}
	if err := p.Publish(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	if err := raw.DeleteStream(t.Context(), "OWNED"); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(t.Context(), event); !errors.Is(err, jetstream.ErrNoStreamResponse) {
		t.Fatal(err)
	}
	if err := p.Publish(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	s, err := raw.Stream(t.Context(), "OWNED")
	if err != nil {
		t.Fatal(err)
	}
	if info := s.CachedInfo(); info.State.Msgs != 1 || info.Config.MaxAge != time.Hour {
		t.Fatalf("%+v", info)
	}
	if js.lookups.Load() != 2 || js.creates.Load() != 2 {
		t.Fatal(js.lookups.Load(), js.creates.Load())
	}

	// Its owner's changes stay.
	if err := nats.EnsureStream(t.Context(), raw, jetstream.StreamConfig{Name: "OWNED", Subjects: []string{"other.>"}}); err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(t.Context(), event); err != nil {
		t.Fatal(err)
	}
}

// Publications that fail while the server is away neither look the stream up
// nor create it, however many there are.
func TestIntegrationNATSStreamPublisherOutage(t *testing.T) {
	server := restartableServer(t)
	conn := server.connect()
	raw, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	js := &countedJS{JetStream: raw}
	p := nats.NewStreamPublisher(js, jetstream.StreamConfig{Name: "OUTAGE", Subjects: []string{"outage.>"}})
	publish := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		return p.Publish(ctx, dove.Message{Topic: "outage.created"})
	}
	if err := p.Publish(t.Context(), dove.Message{Topic: "outage.created"}); err != nil {
		t.Fatal(err)
	}
	server.docker("stop")
	for range 25 {
		if publish() == nil {
			t.Fatal("published without a server")
		}
	}
	if js.lookups.Load() != 1 || js.creates.Load() != 1 {
		t.Fatalf("%d lookups and %d creations during the outage", js.lookups.Load(), js.creates.Load())
	}
	server.docker("start")
	server.await(conn)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if err = publish(); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	// The stream survived. A server that answers before JetStream is up looks
	// like a missing stream, which costs lookups but no creation.
	t.Log(js.lookups.Load(), "lookups in all")
	if js.creates.Load() != 1 {
		t.Fatal(js.creates.Load(), "creations")
	}
}
