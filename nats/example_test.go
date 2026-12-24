package nats_test

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/nats"
	"github.com/luminyra/resil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func ExampleNewBroker() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := natsgo.Connect(natsgo.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		log.Fatal(err)
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "ORDERS", Subjects: []string{"orders.>"}, AllowMsgSchedules: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	broker, err := nats.NewBroker(nats.Config{JS: js, Stream: "ORDERS", Partitions: 4})
	if err != nil {
		log.Fatal(err)
	}
	defer broker.Close()
	if err := broker.Publish(ctx, dove.Message{
		ID: "paid-42", Topic: "orders.paid", Key: "42", DeliverAt: time.Now().Add(time.Minute),
	}); err != nil {
		log.Fatal(err)
	}
}

func ExampleNewStreamPublisher() {
	conn, err := nats.Connect(nats.Connection{URL: natsgo.DefaultURL}, nats.ConnectOptions{Name: "orders", Retry: true})
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		log.Fatal(err)
	}
	// The first publication creates the stream, and so does the one that
	// follows a failure because it was deleted. Give the publisher to an
	// outbox relay, which publishes again.
	publisher := nats.NewStreamPublisher(js, jetstream.StreamConfig{
		Name: "ORDERS", Subjects: []string{"orders.>"}, MaxAge: 7 * 24 * time.Hour,
	})
	if err := publisher.Publish(context.Background(), dove.Message{Topic: "orders.paid", Key: "42"}); err != nil {
		log.Print(err)
	}
}

// A service consumes the events of another. It starts before the stream
// exists, and an event waits out an outage of what its handler needs.
func ExampleNewConsumer() {
	conn, err := nats.Connect(nats.Connection{URL: natsgo.DefaultURL}, nats.ConnectOptions{Name: "payments", Retry: true})
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		log.Fatal(err)
	}
	charge := func(_ context.Context, msg dove.Message) error {
		var order struct{ ID string }
		if err := json.Unmarshal(msg.Payload, &order); err != nil {
			return dove.Permanent(err) // no retry can read it
		}
		log.Print("charge ", order.ID)
		return nil
	}
	consumer, err := nats.NewConsumer(nats.Config{JS: js, Stream: "ORDERS"},
		nats.Subscription{Topic: "orders.paid", Group: "payments"}, charge, dove.ConsumerConfig{Concurrency: 4})
	if err != nil {
		log.Fatal(err)
	}
	// Give it to srv.Serve, or start and shut it down like this.
	if err := consumer.Start(context.Background()); err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := consumer.Shutdown(ctx); err != nil {
		log.Print(consumer.Close())
	}
}

func ExampleNewSubscriber() {
	subscriber, err := nats.NewSubscriber(nats.Config{
		Stream: "ORDERS",
		// A new group takes the orders from now on, not the whole stream.
		Consumer: func(c *jetstream.ConsumerConfig) { c.DeliverPolicy = jetstream.DeliverNewPolicy },
	}, nats.Subscription{Topic: "orders.>", Group: "payments"}, nats.SubscriberOptions{
		Connect: func() (*natsgo.Conn, error) {
			return nats.Connect(nats.Connection{URL: natsgo.DefaultURL}, nats.ConnectOptions{Name: "payments", Retry: true})
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	// The consumer starts without the stream, and runs on when it is deleted.
	consumer := dove.NewConsumer(subscriber, func(_ context.Context, msg dove.Message) error {
		log.Print(msg.ID)
		return nil
	}, dove.ConsumerConfig{MaxAttempts: 100, Backoff: resil.Retry{Delay: time.Second, MaxDelay: 5 * time.Minute}})
	if err := consumer.Start(context.Background()); err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := consumer.Shutdown(ctx); err != nil {
		log.Print(consumer.Close())
	}
}

func ExampleNewDirect() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := natsgo.Connect(natsgo.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	direct, err := nats.NewDirect(nats.DirectConfig{Conn: conn, Prefix: "im.push"})
	if err != nil {
		log.Fatal(err)
	}
	defer direct.Close()
	// The access node node-7 receives on im.push.node-7.
	receiver, err := direct.Listen("node-7", "")
	if err != nil {
		log.Fatal(err)
	}
	inbox := dove.NewInbox(receiver, func(ctx context.Context, msg dove.Message) error {
		log.Printf("push %s to the connections of conversation %s", msg.ID, msg.Key)
		return nil
	}, dove.InboxConfig{Concurrency: 16, Ordering: dove.OrderByKey})
	if err := inbox.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer inbox.Shutdown(ctx)
	// A chat service that looked up the recipient's node pushes to it.
	if err := direct.Publish(ctx, dove.Message{Topic: "node-7", Key: "conv-42", Payload: []byte("hello")}); err != nil {
		log.Fatal(err)
	}
}
