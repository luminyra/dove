//go:build integration

package nats_test

import (
	"context"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/nats"
	"github.com/luminyra/resil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// consumed runs a consumer of topic on a Subscriber and announces the IDs of
// the messages it handles.
func consumed(t *testing.T, cfg nats.Config, topic string, connect func() (*natsgo.Conn, error)) (*dove.Consumer, chan string) {
	t.Helper()
	sub, err := nats.NewSubscriber(cfg, nats.Subscription{Topic: topic, Group: "g"}, nats.SubscriberOptions{Connect: connect})
	if err != nil {
		t.Fatal(err)
	}
	ids := make(chan string, 64)
	c := dove.NewConsumer(sub, func(_ context.Context, m dove.Message) error { ids <- m.ID; return nil },
		dove.ConsumerConfig{Concurrency: 4, Backoff: resil.Retry{Delay: 100 * time.Millisecond, MaxDelay: time.Minute}})
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, ids
}

// durables waits until the stream has n durables.
func durables(t *testing.T, js jetstream.JetStream, stream string, n int) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if s, err := js.Stream(t.Context(), stream); err == nil && s.CachedInfo().State.Consumers == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("stream %s has not %d durables", stream, n)
		}
	}
}

func shutdownWithin(t *testing.T, c *dove.Consumer, limit time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationNATSSubscriberOutlivesStream(t *testing.T) {
	js, err := jetstream.New(integrationConn(t))
	if err != nil {
		t.Fatal(err)
	}
	const stream = "LATE"
	t.Cleanup(func() { _ = js.DeleteStream(context.Background(), stream) })
	create := func() {
		t.Helper()
		if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: stream, Subjects: []string{"late.>"}}); err != nil {
			t.Fatal(err)
		}
	}
	all := nats.Config{JS: js, Stream: stream}
	onlyNew := all
	onlyNew.Consumer = func(c *jetstream.ConsumerConfig) { c.DeliverPolicy = jetstream.DeliverNewPolicy }

	c1, first := consumed(t, all, "late.jobs", nil)
	time.Sleep(500 * time.Millisecond) // Some tries fail.
	create()
	publishTo(t, all, "late.jobs", "one")
	handled(t, first, "one")
	c2, late := consumed(t, onlyNew, "late.>", nil)
	durables(t, js, stream, 2)
	publishTo(t, all, "late.jobs", "two")
	handled(t, first, "two")
	if id := <-late; id != "two" {
		t.Fatal(id, "delivered to a group that starts with new messages")
	}

	deleteConsumers(t, all)
	for range 2 {
		if err := js.DeleteStream(t.Context(), stream); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		create()
		publishTo(t, all, "late.jobs", "again")
		handled(t, first, "again")
	}
	shutdownWithin(t, c1, 5*time.Second)
	shutdownWithin(t, c2, 5*time.Second)
}

func TestIntegrationNATSSubscriberReconnects(t *testing.T) {
	cfg := integrationStream(t, "OWNCONN", []string{"ownconn.>"})
	cfg.Partitions = 0
	var mu sync.Mutex
	var conns []*natsgo.Conn
	own := nats.Config{Stream: cfg.Stream}
	c, ids := consumed(t, own, "ownconn.jobs", func() (*natsgo.Conn, error) {
		conn, err := nats.Connect(nats.Connection{URL: os.Getenv("NATS_URL")}, nats.ConnectOptions{Name: "own"})
		mu.Lock()
		defer mu.Unlock()
		conns = append(conns, conn)
		return conn, err
	})
	opened := func() []*natsgo.Conn { mu.Lock(); defer mu.Unlock(); return slices.Clone(conns) }
	publishTo(t, cfg, "ownconn.jobs", "one")
	handled(t, ids, "one")
	opened()[0].Close()
	publishTo(t, cfg, "ownconn.jobs", "two")
	handled(t, ids, "two")
	shutdownWithin(t, c, 5*time.Second)
	if all := opened(); len(all) != 2 || !all[1].IsClosed() {
		t.Fatal(len(all), "connections")
	}
}

// A server that is away stops nothing, and a consumer shuts down in time
// while it is.
func TestIntegrationNATSSubscriberServerAway(t *testing.T) {
	server := restartableServer(t)
	conn := server.connect()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "AWAY", Subjects: []string{"away.>"}}); err != nil {
		t.Fatal(err)
	}
	cfg := nats.Config{JS: js, Stream: "AWAY"}
	shared, ids := consumed(t, cfg, "away.jobs", nil)
	own, ownIDs := consumed(t, nats.Config{Stream: "AWAY"}, "away.>", server.dial)
	publishTo(t, cfg, "away.jobs", "before")
	handled(t, ids, "before")
	handled(t, ownIDs, "before")
	server.docker("stop")
	time.Sleep(8 * time.Second)
	starting, _ := consumed(t, nats.Config{Stream: "AWAY"}, "away.jobs.other", server.dial)
	time.Sleep(time.Second)
	shutdownWithin(t, own, 2*time.Second)
	shutdownWithin(t, starting, 2*time.Second)
	server.docker("start")
	server.await(conn)
	publishTo(t, cfg, "away.jobs", "after")
	handled(t, ids, "after")
	shutdownWithin(t, shared, 5*time.Second)
}
