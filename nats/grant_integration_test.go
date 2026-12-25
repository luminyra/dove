//go:build integration

package nats_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/nats"
	"github.com/luminyra/resil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// account connects as user of testdata/accounts.conf, and tells denied of
// what the server refuses.
func account(t *testing.T, user string, denied chan<- string) *natsgo.Conn {
	t.Helper()
	conn, err := nats.Connect(nats.Connection{URL: "nats://restarted:4222"}, nats.ConnectOptions{Name: user, Retry: true, Options: []natsgo.Option{
		natsgo.UserInfo(user, user), natsgo.ReconnectWait(100 * time.Millisecond),
		natsgo.SetCustomDialer(containerDialer(os.Getenv("NATS_ACCOUNTS_CONTAINER"))),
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

// An app with a granted consumer gets the events of its own, each once, also
// after it and the server were away, and can neither get nor write another's.
func TestIntegrationNATSGrant(t *testing.T) {
	const prefix, stream = "ward.events", "WARD_EVENTS"
	denied := make(chan string, 256)
	wardConn, acme := account(t, "ward", denied), account(t, "acme", denied)
	ward, err := jetstream.New(wardConn)
	if err != nil {
		t.Fatal(err)
	}
	pub := nats.NewStreamPublisher(ward, jetstream.StreamConfig{Name: stream, Subjects: []string{prefix + ".>"}, Duplicates: time.Minute})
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
	grant := nats.Grant{Stream: stream, Consumer: "acme"}

	// Before the operator made the consumer there is nothing, and no end.
	src, err := nats.NewGrantSource(acme, grant)
	if err != nil {
		t.Fatal(err)
	}
	if ds, err := src.Fetch(t.Context(), 1); err == nil || resil.IsStop(err) {
		t.Fatalf("without a consumer: %d deliveries, %v", len(ds), err)
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}

	ids := make(chan string, 256)
	// An acknowledgement lost with the connection has the event delivered
	// again, which the receiver drops by its ID.
	seen, err := dove.NewMemoryDedup(1024)
	if err != nil {
		t.Fatal(err)
	}
	busy := true // The first event is refused twice by a policy.
	refusals := 0
	consume := func() *dove.Consumer {
		t.Helper()
		c, err := nats.NewGrantConsumer(acme, grant, func(_ context.Context, m dove.Message) error {
			if m.ID == "busy" && busy {
				refusals++
				busy = refusals < 2
				return fmt.Errorf("later: %w", resil.ErrRejected)
			}
			if m.Topic != prefix+".acme.user.deleted" {
				t.Errorf("%s on %s", m.ID, m.Topic)
			}
			ids <- m.ID
			return nil
		}, dove.ConsumerConfig{Logger: slog.New(slog.DiscardHandler), Concurrency: 1, MaxAttempts: 1, Middleware: []dove.Middleware{dove.Dedup(seen, dove.DedupConfig{})}})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	// The apps other, acme.eu, "*" and "", as envelope.Subject writes them.
	for i, app := range []string{"other", "acme%2Eeu", "%2A", "_"} {
		publish(fmt.Sprint("other-", i), app)
	}
	publish("busy", "acme")
	c := consume() // It waits for its consumer.
	for _, app := range []string{"acme", "other"} {
		if _, err := ward.CreateConsumer(t.Context(), stream, jetstream.ConsumerConfig{
			Durable: app, FilterSubject: prefix + "." + app + ".>", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
			MaxAckPending: 256, MaxWaiting: 16, MaxRequestBatch: 64, MaxRequestExpires: time.Minute,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// A policy's refusal does not use up the one attempt.
	handled(t, ids, "busy")
	publish("one", "acme")
	publish("one", "acme") // Published again after a crash.
	publish("two", "acme")
	handled(t, ids, "one")
	handled(t, ids, "two")

	// Events of a time when the app is away, over a restart of the server.
	shutdownWithin(t, c, 5*time.Second)
	for i := range 100 { // more than one pull takes
		publish(fmt.Sprint("away-", i), "acme")
	}
	if out, err := exec.Command("docker", "restart", "-t", "5", os.Getenv("NATS_ACCOUNTS_CONTAINER")).CombinedOutput(); err != nil {
		t.Fatalf("restart: %v: %s", err, out)
	}
	c = consume()
	for i := range 100 {
		handled(t, ids, fmt.Sprint("away-", i))
	}
	// Events of a time when its connection drops under a running consumer.
	if err := acme.ForceReconnect(); err != nil {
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
		case <-time.After(45 * time.Second):
			t.Fatal("no", want, "among", got)
		}
	}
	// The server goes away for a while under a running consumer.
	for _, args := range [][]string{{"stop", "-t", "5"}, {"start"}} {
		if out, err := exec.Command("docker", append(args, os.Getenv("NATS_ACCOUNTS_CONTAINER"))...).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", args[0], err, out)
		}
		if args[0] == "stop" {
			time.Sleep(3 * time.Second)
		}
	}
	publish("outage", "acme")
	handled(t, ids, "outage")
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
		case <-denied:
		case <-time.After(5 * time.Second):
			t.Errorf("%s: failed, but not for lack of permission", what)
		}
	}
	const own = `{"stream_name":"WARD_EVENTS","config":{"durable_name":"acme","ack_policy":"explicit","filter_subject":"ward.events.acme.>"}}`
	for _, subject := range []string{
		"CONSUMER.CREATE.WARD_EVENTS.acme.ward.events.acme.>", "CONSUMER.CREATE.WARD_EVENTS.acme", "CONSUMER.DURABLE.CREATE.WARD_EVENTS.acme",
		"CONSUMER.INFO.WARD_EVENTS.acme", "CONSUMER.DELETE.WARD_EVENTS.acme", "CONSUMER.MSG.NEXT.WARD_EVENTS.other",
		"STREAM.INFO.WARD_EVENTS", "STREAM.MSG.GET.WARD_EVENTS", "DIRECT.GET.WARD_EVENTS", "INFO",
	} {
		for _, api := range []string{"$JS.API.", nats.DefaultGrantPrefix + "."} {
			refused(api+subject, func(ctx context.Context) error {
				_, err := acme.RequestWithContext(ctx, api+subject, []byte(own))
				return err
			})
		}
	}
	for _, subject := range []string{prefix + ".>", prefix + ".acme.>", prefix + ".other.>", ">"} {
		refused("subscription to "+subject, func(ctx context.Context) error {
			sub, err := acme.SubscribeSync(subject)
			if err == nil {
				_, err = sub.NextMsgWithContext(ctx)
			}
			return err
		})
	}
	refused("an event of its own making", func(ctx context.Context) error {
		_, err := acme.RequestWithContext(ctx, prefix+".acme.user.deleted", []byte("{}"))
		return err
	})

	// The server sends to any reply subject. Of the app, that is one in its
	// own account, so what is delivered to it does not come into the stream.
	publish("bait", "acme")
	last := func() uint64 {
		t.Helper()
		s, err := ward.Stream(t.Context(), stream)
		if err != nil {
			t.Fatal(err)
		}
		return s.CachedInfo().State.LastSeq
	}
	before := last()
	pull := nats.DefaultGrantPrefix + ".CONSUMER.MSG.NEXT.WARD_EVENTS.acme"
	for _, reply := range []string{prefix + ".other.user.deleted", prefix + ".acme.user.deleted", pull, "$JS.API.STREAM.PURGE.WARD_EVENTS"} {
		for _, body := range []string{`{"batch":5,"no_wait":true}`, `{"batch":5,"expires":2000000000,"idle_heartbeat":500000000}`} {
			if err := acme.PublishRequest(pull, reply, []byte(body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := acme.PublishRequest("$JS.ACK.WARD_EVENTS.acme.1.1.1.1.1", prefix+".other.user.deleted", []byte("+NXT")); err != nil {
		t.Fatal(err)
	}
	if err := acme.Flush(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if after := last(); after != before {
		s, _ := ward.Stream(t.Context(), stream)
		m, _ := s.GetMsg(t.Context(), after)
		t.Fatalf("%d messages came into the stream, the last on %s: %s", after-before, m.Subject, strings.TrimSpace(string(m.Data)))
	}
}
