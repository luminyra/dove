package nats

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"testing"

	"github.com/luminyra/dove"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func (j *fakeJS) Conn() *natsgo.Conn { return nil }

func TestNativeBatches(t *testing.T) {
	for v, want := range map[string]bool{"": false, "2.11.8": false, "2.12.0": false, "2.12.1": true, "2.13.0": true, "3.0.0": true} {
		if supportsBatchIDs(v) != want {
			t.Errorf("server %s", v)
		}
	}
	js, cfg := fixture()
	js.stream.cfg.AllowAtomicPublish = true
	b := brokerFor(t, cfg).(*broker)
	a, bmsg := dove.Message{Topic: "orders", ID: "a"}, dove.Message{Topic: "orders.one", ID: "b"}
	requireError(t, b.PublishAtomic(t.Context(), a), dove.ErrUnsupported)
	n := 0
	b.atomicRequest = func(ctx context.Context, msg *natsgo.Msg) (*natsgo.Msg, error) {
		n++
		if msg.Header.Get("Nats-Batch-Sequence") != strconv.Itoa(n) || msg.Header.Get(jetstream.ExpectedStreamHeader) != cfg.Stream || msg.Header.Get(jetstream.MsgIDHeader) == "" {
			t.Fatal(msg.Header)
		}
		if msg.Header.Get("Nats-Batch-Commit") == "" {
			return &natsgo.Msg{}, nil
		}
		return &natsgo.Msg{Data: fmt.Appendf(nil, `{"stream":"ORDERS","seq":2,"batch":%q,"count":2}`, msg.Header.Get("Nats-Batch-Id"))}, nil
	}
	if !dove.Supports(b, dove.CapAtomic) {
		t.Fatal("missing capability")
	}
	requireError(t, b.PublishAtomic(t.Context(), a, dove.Message{Topic: "elsewhere"}), dove.ErrUnsupported)
	if n != 0 {
		t.Fatal("partial publication")
	}
	requireOK(t, b.PublishAtomic(t.Context(), a, bmsg))
	if n != 2 {
		t.Fatal("missing commit")
	}
	for _, response := range []string{"bad", "{}", `{"error":{"code":400,"err_code":10177,"description":"header rejected"}}`} {
		b.atomicRequest = func(context.Context, *natsgo.Msg) (*natsgo.Msg, error) {
			return &natsgo.Msg{Data: []byte(response)}, nil
		}
		err := b.PublishAtomic(t.Context(), a)
		if err == nil {
			t.Fatal(response)
		}
		var api *jetstream.APIError
		if response[0] == '{' && len(response) > 2 && (!errors.As(err, &api) || api.ErrorCode != 10177) {
			t.Fatal(err)
		}
	}
	b.atomicRequest = func(context.Context, *natsgo.Msg) (*natsgo.Msg, error) { return nil, fail }
	requireError(t, b.PublishAtomic(t.Context(), a, bmsg), fail)
	b.atomicRequest = func(context.Context, *natsgo.Msg) (*natsgo.Msg, error) { return nil, natsgo.ErrMaxPayload }
	if err := b.PublishAtomic(t.Context(), a); !permanent(err) || !errors.Is(err, dove.ErrTooLarge) {
		t.Fatal(err)
	}
	requireOK(t, b.Close())
	requireError(t, b.PublishAtomic(t.Context(), a), io.ErrClosedPipe)
}
