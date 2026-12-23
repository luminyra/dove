package dove

import (
	"errors"
	"fmt"
	"testing"
)

func TestInboxDeliveriesNeedNoSettlement(t *testing.T) {
	d := NewDirect(DirectConfig{})
	defer d.Close()
	r, err := d.Listen("node-1", "")
	if err != nil {
		t.Fatal(err)
	}
	src := &inboxSource{r: r}
	var parent *Direct
	if !src.As(&parent) || parent != d {
		t.Fatal("inbox source hid its receiver's native handle")
	}
	delivery := inboxDelivery{Message{ID: "m"}}
	if delivery.Nack(t.Context(), 0) != nil || delivery.Ack(t.Context()) != nil || delivery.As(new(Message)) || delivery.Attempt() != 1 {
		t.Fatal("inbox deliveries should settle as no-ops")
	}
}

// The turns of a group end with its last receiver, or inboxes that come and
// go, one per request or session, would leave their counters behind.
func TestDirectForgetsTurns(t *testing.T) {
	d := NewDirect(DirectConfig{})
	defer func() { _ = d.Close() }()
	listen := func(inbox, group string) Receiver {
		r, err := d.Listen(inbox, group)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	for i := range 100 {
		inbox := fmt.Sprint("session.", i)
		a, b, other := listen(inbox, "g"), listen(inbox, "g"), listen(inbox, "")
		publish := func() {
			t.Helper()
			if err := d.Publish(t.Context(), Message{Topic: inbox}); err != nil {
				t.Fatal(err)
			}
		}
		publish()
		if err := a.Drain(); err != nil {
			t.Fatal(err)
		}
		publish()
		if turn := d.turns[[2]string{inbox, "g"}]; turn != 2 {
			t.Fatalf("the group lost its turn with a member left: %d", turn)
		}
		if err := errors.Join(b.Close(), a.Close()); err != nil {
			t.Fatal(err)
		}
		publish()
		if err := other.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(d.turns) != 0 || len(d.inboxes) != 0 {
		t.Fatalf("%d turns and %d inboxes left", len(d.turns), len(d.inboxes))
	}
}
