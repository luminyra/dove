package dove

import "testing"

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
