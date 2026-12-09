// Command orders publishes an order and waits for a payment handler to acknowledge it.
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/luminyra/dove"
)

func main() {
	ctx := context.Background()
	m := dove.NewMemory()
	paid := make(chan string, 1)
	source, err := m.Subscribe("orders.created", "payments")
	if err != nil {
		log.Fatal(err)
	}
	c := dove.NewConsumer(source, func(_ context.Context, msg dove.Message) error {
		paid <- msg.Key
		return nil
	}, dove.ConsumerConfig{})
	if err := c.Start(ctx); err != nil {
		log.Fatal(err)
	}
	if err := m.Publish(ctx, dove.Message{Topic: "orders.created", Key: "order-7"}); err != nil {
		log.Fatal(err)
	}
	fmt.Println("paid", <-paid)
	if err := c.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
}
