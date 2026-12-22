package dove_test

import (
	"context"
	"encoding/json"
	"errors"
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

func ExampleEventHandler() {
	// handle is what a webhook receiver of the same events calls.
	malformed := errors.New("malformed event body")
	handle := func(_ context.Context, id string, body []byte) error {
		var event struct{ Type string }
		if err := json.Unmarshal(body, &event); err != nil {
			return fmt.Errorf("%w: %w", malformed, err)
		}
		fmt.Println(id, event.Type)
		return nil
	}
	// A consumer drops a body that no retry can read.
	handler := dove.EventHandler(handle, malformed)
	_ = handler(context.Background(), dove.Message{ID: "evt_1", Payload: []byte(`{"type":"order.paid"}`)})
	fmt.Println(handler(context.Background(), dove.Message{ID: "evt_2", Payload: []byte("[]")}) != nil)
	// Output:
	// evt_1 order.paid
	// true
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

func ExampleDirect() {
	ctx := context.Background()
	direct := dove.NewDirect(dove.DirectConfig{})
	defer direct.Close()
	// The access node that holds the recipient's connection listens on its own inbox.
	receiver, err := direct.Listen("node-7", "")
	if err != nil {
		panic(err)
	}
	pushed := make(chan string, 1)
	inbox := dove.NewInbox(receiver, func(_ context.Context, msg dove.Message) error {
		pushed <- msg.Key + ": " + string(msg.Payload)
		return nil
	}, dove.InboxConfig{Ordering: dove.OrderByKey, Concurrency: 8})
	if err := inbox.Start(ctx); err != nil {
		panic(err)
	}
	// A chat service pushes a message to the node, at most once.
	if err := direct.Publish(ctx, dove.Message{Topic: "node-7", Key: "conv-42", Payload: []byte("hello")}); err != nil {
		panic(err)
	}
	fmt.Println(<-pushed)
	if err := inbox.Shutdown(ctx); err != nil {
		panic(err)
	}
	// Output: conv-42: hello
}
