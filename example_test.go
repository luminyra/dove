package dove_test

import (
	"context"
	"fmt"

	"github.com/luminyra/dove"
)

func ExampleMemory() {
	ctx := context.Background()
	broker := dove.NewMemory()
	payments, err := broker.Subscribe("orders.created", "payments")
	if err != nil {
		panic(err)
	}
	defer payments.Close()
	if err := broker.Publish(ctx, dove.Message{Topic: "orders.created", Key: "order-7", Payload: []byte("USD 19")}); err != nil {
		panic(err)
	}
	events, err := payments.Fetch(ctx, 1)
	if err != nil {
		panic(err)
	}
	event := events[0]
	fmt.Println(event.Message().Key, string(event.Message().Payload), event.Attempt())
	if err := event.Ack(ctx); err != nil {
		panic(err)
	}
	// Output: order-7 USD 19 1
}

func ExampleFromContext() {
	ctx := context.Background()
	broker := dove.NewMemory()
	defer broker.Close()
	source, err := broker.Subscribe("orders.created", "payments")
	if err != nil {
		panic(err)
	}
	processed := make(chan dove.HandlerInfo, 1)
	consumer := dove.NewConsumer(source, func(ctx context.Context, _ dove.Message) error {
		info, _ := dove.FromContext(ctx)
		processed <- info
		return nil
	}, dove.ConsumerConfig{})
	if err := consumer.Start(ctx); err != nil {
		panic(err)
	}
	defer consumer.Close()
	if err := broker.Publish(ctx, dove.Message{Topic: "orders.created", ID: "order-7"}); err != nil {
		panic(err)
	}
	info := <-processed
	fmt.Println(info.System, info.Topic, info.Group, info.MessageID, info.Attempt)
	if err := consumer.Shutdown(ctx); err != nil {
		panic(err)
	}
	// Output: memory orders.created payments order-7 1
}
