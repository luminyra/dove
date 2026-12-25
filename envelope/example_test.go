package envelope_test

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/luminyra/dove/envelope"
)

// OrderPaid and OrderData are what a shop's event package declares.
const OrderPaid envelope.Type = "order.paid"

type OrderData struct {
	AppID   string `json:"appId"`
	UserID  string `json:"userId"`
	OrderID string `json:"orderId"`
}

// Events are the functions told of the shop's events, as its SDK declares
// them.
type Events struct {
	OrderPaid func(ctx context.Context, m envelope.Message[OrderData]) error
}

// Handle gives the event of body to the function of its type.
func (e Events) Handle(ctx context.Context, id string, body []byte) error {
	t, err := envelope.TypeOf(body)
	if err != nil {
		return err
	}
	switch t {
	case OrderPaid:
		return envelope.Deliver(ctx, id, body, e.OrderPaid)
	}
	return nil // A type added later.
}

func Example() {
	body, _ := json.Marshal(envelope.Message[OrderData]{
		Type: OrderPaid, Timestamp: time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC), Data: OrderData{AppID: "acme", UserID: "ada", OrderID: "o7"},
	})
	fmt.Println(envelope.Subject("shop.events", "acme", OrderPaid))
	fmt.Println(string(body))

	events := Events{OrderPaid: func(_ context.Context, m envelope.Message[OrderData]) error {
		fmt.Println(m.ID, "paid", m.Data.OrderID)
		return nil
	}}
	// A webhook handler calls Handle itself; a dove consumer takes
	// dove.EventHandler(events.Handle, envelope.ErrMalformed).
	_ = events.Handle(context.Background(), "evt_1", body)
	fmt.Println(events.Handle(context.Background(), "evt_2", []byte("[]")) != nil)
	// Output:
	// shop.events.acme.order.paid
	// {"type":"order.paid","timestamp":"2026-12-15T08:00:00Z","data":{"appId":"acme","userId":"ada","orderId":"o7"}}
	// evt_1 paid o7
	// true
}

func ExampleType_MatchesAny() {
	fmt.Println(OrderPaid.MatchesAny([]string{"invoice.*", "order.*"}))
	fmt.Println(OrderPaid.MatchesAny([]string{"invoice.*"}))
	// Output:
	// true
	// false
}

func ExampleFilter() {
	fmt.Println(envelope.Filter("shop.events", "acme", "order.>"))
	fmt.Println(envelope.Filter("shop.events", "", string(OrderPaid)))
	// Output:
	// shop.events.acme.order.>
	// shop.events.*.order.paid
}
