package nats

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/resil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var noLog = slog.New(slog.DiscardHandler)

// subscriberFor returns a subscriber on js, whose stream it finds missing.
func subscriberFor(t *testing.T, cfg Config) *Subscriber {
	t.Helper()
	s, err := NewSubscriber(cfg, Subscription{Topic: "orders", Group: "payments"}, SubscriberOptions{Logger: noLog})
	requireOK(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// survivable requires an error that a dove.Consumer retries.
func survivable(t *testing.T, err error) {
	t.Helper()
	if err == nil || resil.IsStop(err) || errors.Is(err, errors.ErrUnsupported) || errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("a consumer would stop on %v", err)
	}
}

func TestSubscriberWaitsForStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		stream := &lateStream{fakeJS: js}
		cfg.JS = stream
		s := subscriberFor(t, cfg)
		var native jetstream.Consumer
		if s.As(&native) {
			t.Fatal("native consumer without a subscription")
		}
		handled := make(chan string, 1)
		c := dove.NewConsumer(s, func(_ context.Context, m dove.Message) error { handled <- m.ID; return nil },
			dove.ConsumerConfig{Logger: noLog, Backoff: resil.Retry{Delay: time.Second, MaxDelay: 5 * time.Minute}})
		requireOK(t, c.Start(t.Context()))
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		// 1, 2, 4, 8, 16 and then every 30 seconds.
		if n := stream.tries.Load(); n < 20 || n > 26 {
			t.Fatal(n, "tries in ten minutes")
		}
		stream.created.Store(true)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if !s.As(&native) || s.Describe() != (dove.SourceInfo{System: "nats", Topic: "orders", Group: "payments"}) || s.KeyOrdered() {
			t.Fatal(s.Describe())
		}
		requireOK(t, c.Shutdown(t.Context()))
		_, err := s.Fetch(t.Context(), 1)
		requireError(t, err, io.ErrClosedPipe)
	})
}

// A receipt keeps its subscription until it is settled, also when that ended.
func TestSubscriberSubscribesAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		cfg.Consumer = func(cc *jetstream.ConsumerConfig) { cc.DeliverPolicy = jetstream.DeliverNewPolicy }
		s := subscriberFor(t, cfg)
		canceled, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		_, err := s.Fetch(canceled, 1)
		requireError(t, err, context.DeadlineExceeded)
		first := js.consumers[0]
		msg := makeMsg()
		first.batch = []*batch{incoming(msg)}
		held := fetch(t, s, 1)[0]
		old := s.src.Load()

		synctest.Wait() // for the look at the stream's subjects
		first.err = jetstream.ErrConsumerDeleted
		_, err = s.Fetch(t.Context(), 1)
		survivable(t, err)
		if !strings.Contains(err.Error(), "consumer deleted") {
			t.Fatal(err)
		}
		js.failures["consumer"] = jetstream.ErrStreamNotFound
		_, err = s.Fetch(t.Context(), 1)
		survivable(t, err)
		if old.ctx.Err() != nil {
			t.Fatal("closed under a handler")
		}
		requireOK(t, held.Ack(t.Context()))
		if msg.ack != 1 {
			t.Fatal(msg.ack)
		}

		delete(js.failures, "consumer")
		_, err = s.Fetch(canceled, 1)
		requireError(t, err, context.DeadlineExceeded)
		ctx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		_, err = s.Fetch(ctx, 1)
		requireError(t, err, context.DeadlineExceeded)
		if old.ctx.Err() == nil || len(s.retired) != 0 {
			t.Fatal("the ended subscription stays open")
		}
		for _, cc := range js.cc {
			if cc.DeliverPolicy != jetstream.DeliverNewPolicy || cc.Durable != js.cc[0].Durable {
				t.Fatalf("%+v", cc)
			}
		}

		// Close returns what handlers hold, of an ended subscription too.
		last := js.consumers[len(js.consumers)-1]
		left, kept := makeMsg(), makeMsg()
		last.batch = []*batch{incoming(left)}
		fetch(t, s, 1)
		last.err = jetstream.ErrStreamNotFound
		_, err = s.Fetch(t.Context(), 1)
		survivable(t, err)
		_, err = s.Fetch(ctx, 1)
		requireError(t, err, context.DeadlineExceeded)
		ctx, stop = context.WithTimeout(t.Context(), time.Second)
		defer stop()
		_, err = s.Fetch(ctx, 1)
		requireError(t, err, context.DeadlineExceeded)
		js.consumers[len(js.consumers)-1].batch = []*batch{incoming(kept)}
		fetch(t, s, 1)
		requireOK(t, s.Close())
		requireOK(t, s.Close())
		if left.nak != 1 || kept.nak != 1 {
			t.Fatal(left.nak, kept.nak)
		}
	})
}

// A stream without the partitions' subjects may still be given them.
func TestSubscriberRetriesUnsupportedStream(t *testing.T) {
	js, cfg := fixture()
	cfg.Partitions = 2
	js.stream.cfg.Subjects = []string{"orders"}
	s := subscriberFor(t, cfg)
	_, err := s.Fetch(t.Context(), 1)
	survivable(t, err)
	if !s.KeyOrdered() {
		t.Fatal("partitions do not order keys")
	}
}

func TestSubscriberConnects(t *testing.T) {
	var conns []*natsgo.Conn
	var refuse error
	connect := func() (*natsgo.Conn, error) {
		if refuse != nil {
			return nil, refuse
		}
		conn, err := Connect(Connection{URL: "nats://127.0.0.1:1"}, ConnectOptions{Retry: true, Logger: noLog})
		conns = append(conns, conn)
		return conn, err
	}
	cfg := Config{Stream: "ORDERS", Timeout: 20 * time.Millisecond}
	sub := Subscription{Topic: "orders", Group: "payments"}
	s, err := NewSubscriber(cfg, sub, SubscriberOptions{Connect: connect})
	requireOK(t, err)
	_, err = s.Fetch(t.Context(), 1)
	survivable(t, err)
	if len(conns) != 1 {
		t.Fatal(len(conns), "connections while the first is open")
	}
	conns[0].Close()
	refuse = fail
	_, err = s.Fetch(t.Context(), 1)
	survivable(t, err)
	refuse = nil
	_, err = s.Fetch(t.Context(), 1)
	survivable(t, err)
	if len(conns) != 2 || conns[1].IsClosed() {
		t.Fatal(len(conns))
	}
	requireOK(t, s.Close())
	if !conns[1].IsClosed() {
		t.Fatal("the subscriber's connection stays open")
	}

	// What is wrong from the start fails at once.
	refuse = fail
	_, err = NewSubscriber(cfg, sub, SubscriberOptions{Connect: connect})
	requireError(t, err, fail)
	refuse = nil
	if _, err := NewSubscriber(cfg, Subscription{Topic: "orders"}, SubscriberOptions{Connect: connect}); err == nil || !conns[2].IsClosed() {
		t.Fatal(err)
	}
	if _, err := NewSubscriber(cfg, sub, SubscriberOptions{}); err == nil {
		t.Fatal("no connection accepted")
	}
}

// Close ends a subscription being made, and a Fetch waiting its turn.
func TestSubscriberCloseInterrupts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		js, cfg := fixture()
		slow := &slowJS{fakeJS: js}
		cfg.JS = slow
		s := subscriberFor(t, cfg)
		results := make(chan error, 2)
		for range 2 {
			go func() { _, err := s.Fetch(t.Context(), 1); results <- err }()
		}
		synctest.Wait()
		start := time.Now()
		requireOK(t, s.Close())
		requireError(t, <-results, io.ErrClosedPipe)
		requireError(t, <-results, io.ErrClosedPipe)
		if time.Since(start) != 0 || slow.lookups.Load() != 1 {
			t.Fatal(time.Since(start), slow.lookups.Load())
		}
	})
}

// lateStream has no stream until it is created.
type lateStream struct {
	*fakeJS
	tries   atomic.Int64
	created atomic.Bool
}

func (j *lateStream) CreateOrUpdateConsumer(ctx context.Context, stream string, c jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	j.tries.Add(1)
	if !j.created.Load() {
		return nil, jetstream.ErrStreamNotFound
	}
	return j.fakeJS.CreateOrUpdateConsumer(ctx, stream, c)
}

// slowJS answers no consumer lookup before its context ends.
type slowJS struct {
	*fakeJS
	lookups atomic.Int64
}

func (j *slowJS) Consumer(ctx context.Context, _, _ string) (jetstream.Consumer, error) {
	j.lookups.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// JetStream makes a consumer of a topic that the stream does not take, and
// nothing ever comes: the log says so.
func TestSubscriberWarnsOfForeignSubjects(t *testing.T) {
	for _, tc := range []struct {
		config     jetstream.StreamConfig
		warn       bool
		partitions int
	}{
		{jetstream.StreamConfig{Subjects: []string{"ward.events.>"}}, false, 0},
		{jetstream.StreamConfig{Subjects: []string{"other", "ward.*.shop.user.deleted"}}, false, 0},
		{jetstream.StreamConfig{Subjects: []string{"ward.event.>", "ward.events.*.deleted"}}, true, 0},
		{jetstream.StreamConfig{Subjects: []string{"ward.events"}}, true, 0},
		// Partitions are subjects below the topic.
		{jetstream.StreamConfig{Subjects: []string{"orders.>"}}, false, 2},
		{jetstream.StreamConfig{Mirror: &jetstream.StreamSource{Name: "A"}}, false, 0},
		{jetstream.StreamConfig{Sources: []*jetstream.StreamSource{{Name: "A"}}}, false, 0},
		{jetstream.StreamConfig{Subjects: []string{"a"}, SubjectTransform: &jetstream.SubjectTransformConfig{}}, false, 0},
	} {
		js, cfg := fixture()
		js.stream.cfg = tc.config
		sub := Subscription{Topic: "ward.events.*.*.deleted", Group: "bell"}
		if cfg.Partitions = tc.partitions; tc.partitions > 0 {
			sub.Topic = "orders"
		}
		var log lockedBuffer
		s, err := NewSubscriber(cfg, sub, SubscriberOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))})
		requireOK(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		_, _ = s.Fetch(ctx, 1)
		cancel()
		s.checks.Wait()
		requireOK(t, s.Close())
		if out := log.String(); !strings.Contains(out, "subscribed") || strings.Contains(out, "nothing will arrive") != tc.warn {
			t.Errorf("%+v:\n%s", tc.config, out)
		}
	}
}
