//go:build integration

package nats_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// account connects as user of testdata/permissions.conf, with an inbox of
// its own, and tells denied of what the server refuses.
func account(t *testing.T, user string, denied chan<- string) *natsgo.Conn {
	t.Helper()
	conn, err := nats.Connect(nats.Connection{URL: "nats://restarted:4222"}, nats.ConnectOptions{Name: user, Retry: true, Options: []natsgo.Option{
		natsgo.UserInfo(user, user), natsgo.CustomInboxPrefix("_INBOX." + user), natsgo.ReconnectWait(100 * time.Millisecond),
		natsgo.SetCustomDialer(containerDialer(os.Getenv("NATS_PERMISSIONS_CONTAINER"))),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
			if errors.Is(err, natsgo.ErrPermissionViolation) {
				denied <- err.Error()
			}
		}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	restartable{t: t}.await(conn)
	return conn
}

// An account that may filter the events of one app alone gets those, each
// once, also after it and the server were away, and none of another app's,
// however it asks.
func TestIntegrationNATSPermissionsOfOneApp(t *testing.T) {
	const prefix = "ward.events"
	denied := make(chan string, 64)
	wardConn, acmeConn := account(t, "ward", denied), account(t, "acme", denied)
	ward, err := jetstream.New(wardConn)
	if err != nil {
		t.Fatal(err)
	}
	acme, err := jetstream.New(acmeConn)
	if err != nil {
		t.Fatal(err)
	}
	pub := nats.NewStreamPublisher(ward, jetstream.StreamConfig{Name: "WARD_EVENTS", Subjects: []string{prefix + ".>"}, Duplicates: time.Minute})
	publish := func(id, app string) {
		t.Helper()
		m := dove.Message{ID: id, Topic: prefix + "." + app + ".user.deleted", Payload: []byte("{}")}
		for try := 0; ; try++ {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			err := pub.Publish(ctx, m)
			cancel()
			if err == nil {
				return
			}
			if try == 20 {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	ids := make(chan string, 64)
	// An acknowledgement lost with the connection has the event delivered
	// again, which the receiver drops by its ID.
	seen, err := dove.NewMemoryDedup(64)
	if err != nil {
		t.Fatal(err)
	}
	consume := func() *dove.Consumer {
		t.Helper()
		src, err := nats.NewSubscriber(nats.Config{JS: acme, Stream: "WARD_EVENTS"},
			nats.Subscription{Topic: prefix + ".acme.>", Group: "acme", Durable: "acme"}, nats.SubscriberOptions{})
		if err != nil {
			t.Fatal(err)
		}
		c := dove.NewConsumer(src, func(_ context.Context, m dove.Message) error { ids <- m.ID; return nil },
			dove.ConsumerConfig{Middleware: []dove.Middleware{dove.Dedup(seen, dove.DedupConfig{})}})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	// The apps other, acme.eu, "*" and "", as envelope.Subject writes them.
	others := []string{"other", "acme%2Eeu", "%2A", "_"}
	for i, app := range others {
		publish("other-"+string(rune('a'+i)), app)
	}
	publish("one", "acme")
	publish("one", "acme") // Published again after a crash.
	publish("two", "acme")
	c := consume()
	handled(t, ids, "one")
	handled(t, ids, "two")

	// Events of a time when the app is away, over a restart of the server.
	shutdownWithin(t, c, 5*time.Second)
	publish("away", "acme")
	if out, err := exec.Command("docker", "restart", "-t", "5", os.Getenv("NATS_PERMISSIONS_CONTAINER")).CombinedOutput(); err != nil {
		t.Fatalf("restart: %v: %s", err, out)
	}
	c = consume()
	handled(t, ids, "away")
	// Events of a time when its connection drops under a running consumer.
	if err := acmeConn.ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	publish("three", "acme")
	publish("three", "acme")
	publish("other-z", "other")
	publish("last", "acme")
	got := map[string]int{}
	for _, want := range []string{"three", "last"} {
		select {
		case id := <-ids:
			got[id]++
		case <-time.After(30 * time.Second):
			t.Fatal("no", want, "among", got)
		}
	}
	shutdownWithin(t, c, 10*time.Second)
	if len(ids) != 0 || got["three"] != 1 || got["last"] != 1 {
		t.Fatal(got, "and", len(ids), "more")
	}

	// What it may not do.
	for len(denied) > 0 {
		<-denied
	}
	refused := func(what string, do func(ctx context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		if err := do(ctx); err == nil {
			t.Errorf("%s: allowed", what)
			return
		}
		select {
		case d := <-denied:
			if !strings.Contains(d, "Violation") {
				t.Errorf("%s: %s", what, d)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s: failed, but not for lack of permission", what)
		}
	}
	create := func(cfg jetstream.ConsumerConfig) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := acme.CreateOrUpdateConsumer(ctx, "WARD_EVENTS", cfg)
			return err
		}
	}
	for _, filter := range []string{prefix + ".>", prefix + ".other.>", prefix + ".acme%2Eeu.>", prefix + ".*.user.deleted"} {
		refused("consumer of "+filter, create(jetstream.ConsumerConfig{Durable: "acme", FilterSubject: filter}))
	}
	refused("consumer without a filter", create(jetstream.ConsumerConfig{Durable: "acme"}))
	refused("consumer of two filters", create(jetstream.ConsumerConfig{Durable: "acme", FilterSubjects: []string{prefix + ".acme.>", prefix + ".other.>"}}))
	refused("consumer of another name", create(jetstream.ConsumerConfig{Durable: "other", FilterSubject: prefix + ".acme.>"}))
	refused("stream", func(ctx context.Context) error { _, err := acme.Stream(ctx, "WARD_EVENTS"); return err })
	refused("message by number", func(ctx context.Context) error {
		_, err := acmeConn.RequestWithContext(ctx, "$JS.API.STREAM.MSG.GET.WARD_EVENTS", []byte(`{"seq":1}`))
		return err
	})
	refused("another's messages", func(ctx context.Context) error {
		_, err := acmeConn.RequestWithContext(ctx, "$JS.API.CONSUMER.MSG.NEXT.WARD_EVENTS.other", []byte(`{"batch":1}`))
		return err
	})
	for _, subject := range []string{prefix + ".>", prefix + ".*.user.deleted", prefix + ".other.>", "_INBOX.>", ">"} {
		refused("subscription to "+subject, func(ctx context.Context) error {
			sub, err := acmeConn.SubscribeSync(subject)
			if err == nil {
				_, err = sub.NextMsgWithContext(ctx)
			}
			return err
		})
	}
	// A filter in the request other than that of its subject is no way around.
	msg, err := acmeConn.Request("$JS.API.CONSUMER.CREATE.WARD_EVENTS.acme.ward.events.acme.>",
		[]byte(`{"stream_name":"WARD_EVENTS","config":{"durable_name":"acme","ack_policy":"explicit","filter_subject":"ward.events.>"}}`), 5*time.Second)
	if err != nil || !strings.Contains(string(msg.Data), `"error"`) {
		t.Errorf("mismatched filter: %s, %v", msg.Data, err)
	}
}
