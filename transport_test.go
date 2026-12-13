package dove_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/luminyra/dove"
)

// sourceOnly exercises the mandatory Source interface without a description.
type sourceOnly struct{ dove.Source }

func TestHandlerInfoReachesHandlers(t *testing.T) {
	for _, batch := range []bool{false, true} {
		for _, described := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				broker := dove.NewMemory()
				source, err := broker.Subscribe("orders", "payments")
				if err != nil {
					t.Fatal(err)
				}
				want := dove.HandlerInfo{Topic: "orders"}
				if described {
					want.System, want.Group = "memory", "payments"
				} else {
					source = sourceOnly{source}
				}
				got := make(chan dove.HandlerInfo, 1)
				observe := func(ctx context.Context) error {
					info, ok := dove.FromContext(ctx)
					if !ok {
						t.Error("handler context missing delivery information")
					}
					got <- info
					return nil
				}
				var consumer *dove.Consumer
				if batch {
					consumer = dove.NewBatchConsumer(source, func(ctx context.Context, _ []dove.Message) error { return observe(ctx) }, dove.BatchConfig{MaxSize: 1})
				} else {
					want.MessageID, want.Attempt = "42", 1
					consumer = dove.NewConsumer(source, func(ctx context.Context, _ dove.Message) error { return observe(ctx) }, dove.ConsumerConfig{})
				}
				if err := consumer.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := broker.Publish(t.Context(), dove.Message{Topic: "orders", ID: "42"}); err != nil {
					t.Fatal(err)
				}
				if info := <-got; info != want {
					t.Errorf("FromContext = %+v, want %+v", info, want)
				}
				if err := consumer.Shutdown(t.Context()); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestPublisherSystem(t *testing.T) {
	if got := dove.PublisherSystem(dove.NewMemory()); got != "memory" {
		t.Fatal(got)
	}
	if got := dove.PublisherSystem(sourceOnlyPublisher{}); got != "" {
		t.Fatal(got)
	}
}

type sourceOnlyPublisher struct{ dove.Publisher }
