package nats

import (
	"context"
	"testing"
	"time"

	"github.com/luminyra/dove"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// streamJS counts the lookups and creations of one stream, which exists or
// not, and fails publications with publishErr.
type streamJS struct {
	jetstream.JetStream
	exists                       bool
	lookups, creates, published  int
	lookupErr, createErr, pubErr error
}

func (j *streamJS) Stream(context.Context, string) (jetstream.Stream, error) {
	j.lookups++
	if j.lookupErr != nil {
		return nil, j.lookupErr
	}
	if !j.exists {
		return nil, jetstream.ErrStreamNotFound
	}
	return &fakeStream{}, nil
}

func (j *streamJS) StreamNameBySubject(context.Context, string) (string, error) {
	return "", jetstream.ErrStreamNotFound
}

func (j *streamJS) CreateStream(context.Context, jetstream.StreamConfig) (jetstream.Stream, error) {
	j.creates++
	j.exists = j.exists || j.createErr == nil
	return nil, j.createErr
}

func (j *streamJS) PublishMsg(context.Context, *natsgo.Msg, ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if j.pubErr != nil {
		return nil, j.pubErr
	}
	if !j.exists {
		return nil, jetstream.ErrNoStreamResponse
	}
	j.published++
	return nil, nil
}

func TestStreamPublisher(t *testing.T) {
	js := &streamJS{lookupErr: natsgo.ErrTimeout}
	p := NewStreamPublisher(js, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}})
	publish := func(want error) {
		t.Helper()
		requireError(t, p.Publish(t.Context(), dove.Message{Topic: "orders.paid"}), want)
	}
	expect := func(lookups, creates, published int) {
		t.Helper()
		if js.lookups != lookups || js.creates != creates || js.published != published {
			t.Fatalf("%d lookups, %d creations, %d published", js.lookups, js.creates, js.published)
		}
	}
	publish(natsgo.ErrTimeout)
	expect(1, 0, 0)
	js.lookupErr = nil
	publish(nil)
	publish(nil)
	expect(2, 1, 2)

	// An outage makes nothing look the stream up.
	for _, err := range []error{natsgo.ErrTimeout, natsgo.ErrConnectionClosed, context.DeadlineExceeded, natsgo.ErrDisconnected} {
		js.pubErr = err
		publish(err)
	}
	js.pubErr = nil
	publish(nil)
	expect(2, 1, 3)

	// A deleted stream fails one publication, and the next creates it.
	js.exists = false
	publish(jetstream.ErrNoStreamResponse)
	publish(nil)
	expect(3, 2, 4)

	// JetStream without a leader looks like a missing stream: one lookup for
	// each publication, and no creation.
	js.pubErr = natsgo.ErrNoResponders
	publish(natsgo.ErrNoResponders)
	publish(natsgo.ErrNoResponders)
	expect(4, 2, 4)
	js.pubErr = nil

	js.exists = true
	publish(nil)
	expect(5, 2, 5)
	later := dove.Message{Topic: "orders.paid", DeliverAt: time.Now().Add(time.Hour)}
	requireError(t, p.Publish(t.Context(), later), jetstream.ErrStreamNotFound)
	publish(nil)
	expect(6, 2, 6)
}

func TestEnsureStream(t *testing.T) {
	for name, tc := range map[string]struct {
		js      streamJS
		creates int
		want    error
	}{
		"exists":          {streamJS{exists: true}, 0, nil},
		"missing":         {streamJS{}, 1, nil},
		"another created": {streamJS{createErr: jetstream.ErrStreamNameAlreadyInUse}, 1, nil},
		"unreachable":     {streamJS{lookupErr: natsgo.ErrTimeout}, 0, natsgo.ErrTimeout},
		"refused":         {streamJS{createErr: fail}, 1, fail},
	} {
		t.Run(name, func(t *testing.T) {
			requireError(t, EnsureStream(t.Context(), &tc.js, jetstream.StreamConfig{Name: "ORDERS"}), tc.want)
			if tc.js.creates != tc.creates {
				t.Fatal(tc.js.creates)
			}
		})
	}
}
