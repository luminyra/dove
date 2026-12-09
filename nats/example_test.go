package nats_test

import (
	"context"
	"log"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/nats"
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
