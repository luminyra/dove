package nats

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/resil"
	"github.com/nats-io/nats.go/jetstream"
)

// A consumer of another service's events starts without the stream, and
// keeps an event whose handling fails for hours.
func TestNewConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		msg := makeMsg()
		msg.meta.NumDelivered = 5000
		stream := &waitingStream{lateStream{fakeJS: js}, msg}
		cfg.JS = stream
		handled := make(chan string, 1)
		c, err := NewConsumer(cfg, Subscription{Topic: "orders", Group: "payments"}, func(_ context.Context, m dove.Message) error {
			handled <- m.Topic
			return errors.New("database is down")
		}, dove.ConsumerConfig{Logger: noLog})
		requireOK(t, err)
		requireOK(t, c.Start(t.Context()))
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		stream.created.Store(true)
		if topic := <-handled; topic != "orders" {
			t.Fatal(topic)
		}
		requireOK(t, c.Shutdown(t.Context()))
		if msg.nak != 1 || msg.ack != 0 || msg.delay < 4*time.Minute || msg.delay > 6*time.Minute {
			t.Fatalf("nak %d, ack %d, again in %s", msg.nak, msg.ack, msg.delay)
		}
	})
	_, cfg := fixture()
	if _, err := NewConsumer(cfg, Subscription{Topic: "orders"}, nil, dove.ConsumerConfig{}); err == nil {
		t.Fatal("no error without a group")
	}
}

// waitingStream holds a message once it is created.
type waitingStream struct {
	lateStream
	msg *fakeMsg
}

func (j *waitingStream) CreateOrUpdateConsumer(ctx context.Context, stream string, c jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	consumer, err := j.lateStream.CreateOrUpdateConsumer(ctx, stream, c)
	if err == nil {
		consumer.(*fakeConsumer).batch = []*batch{incoming(j.msg)}
	}
	return consumer, err
}

func TestPatient(t *testing.T) {
	type want struct {
		attempts   int
		delay, max time.Duration
		jitter     float64
	}
	for name, tc := range map[string]struct {
		c    dove.ConsumerConfig
		want want
	}{
		"zero":         {dove.ConsumerConfig{}, want{math.MaxInt32, time.Second, 5 * time.Minute, 0.2}},
		"dead letters": {dove.ConsumerConfig{DeadLetter: dove.NewMemory()}, want{0, time.Second, 5 * time.Minute, 0.2}},
		"long delay":   {dove.ConsumerConfig{Backoff: resil.Retry{Delay: time.Hour}}, want{math.MaxInt32, time.Hour, time.Hour, 0.2}},
		"set": {dove.ConsumerConfig{MaxAttempts: 3, Backoff: resil.Retry{Delay: time.Minute, MaxDelay: 2 * time.Minute, Jitter: 0.5}},
			want{3, time.Minute, 2 * time.Minute, 0.5}},
	} {
		c := patient(tc.c)
		if got := (want{c.MaxAttempts, c.Backoff.Delay, c.Backoff.MaxDelay, c.Backoff.Jitter}); got != tc.want {
			t.Errorf("%s: %+v, want %+v", name, got, tc.want)
		}
	}
}
