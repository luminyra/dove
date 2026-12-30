package nats

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
	natsgo "github.com/nats-io/nats.go"
)

func exchangeFor(t *testing.T, cfg ExchangeConfig) (*Exchange, *fakeConn) {
	t.Helper()
	conn := newFakeConn()
	conn.max = 1 << 20
	x, err := newExchange(conn, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return x, conn
}

func TestExchangeContract(t *testing.T) {
	t.Parallel()
	dovetest.RunRequest(t, func(t *testing.T) dove.RequestBroker {
		x, _ := exchangeFor(t, ExchangeConfig{})
		return x
	})
}

func TestExchangeWireFormat(t *testing.T) {
	ctx := t.Context()
	x, conn := exchangeFor(t, ExchangeConfig{Prefix: "im.rpc"})
	defer x.Close()
	if x.System() != "nats" {
		t.Fatal(x.System())
	}
	calls, err := x.Answer("chat", "rpc")
	requireOK(t, err)
	var sub *natsgo.Subscription
	if calls.As(&sub) || calls.Describe().Topic != "chat" {
		t.Fatal("a fake subscription is not a native one")
	}
	result := make(chan error, 1)
	go func() {
		_, err := x.Request(ctx, dove.Message{Topic: "chat", ID: "r1", Headers: map[string]string{"Im-User": "u1", "Dove-Id": "forged"}})
		result <- err
	}()
	in, err := calls.Receive(ctx)
	requireOK(t, err)
	if m := in.Message(); m.ID != "r1" || m.Topic != "chat" || m.Headers["Im-User"] != "u1" {
		t.Fatalf("request %+v", m)
	}
	requireOK(t, in.Reply(ctx, dove.Message{Topic: "chat", Headers: map[string]string{
		dove.HeaderError: "no such chat", dove.HeaderErrorCode: "NOT_FOUND",
	}}))
	if err := <-result; !errors.Is(err, dove.ErrRemote) || err.Error() != "no such chat" {
		t.Fatalf("Request = %v", err)
	}
	req, reply := conn.sent[0], conn.sent[1]
	if req.Subject != "im.rpc.chat" || req.Reply == "" || req.Header.Get("Dove-Id") != "r1" || req.Header.Get("Im-User") != "u1" {
		t.Fatalf("wire request %s %s %v", req.Subject, req.Reply, req.Header)
	}
	if reply.Subject != req.Reply || reply.Header.Get("dove-error-code") != "NOT_FOUND" || reply.Header.Get("Dove-Id") == "" {
		t.Fatalf("wire reply %s %v", reply.Subject, reply.Header)
	}
	// A reply without envelope headers takes the request's subject.
	go func() {
		reply, err := x.Request(ctx, dove.Message{Topic: "chat"})
		if err == nil && (reply.Topic != "chat" || string(reply.Payload) != "bare") {
			err = errors.New("unexpected reply " + reply.Topic)
		}
		result <- err
	}()
	in, err = calls.Receive(ctx)
	requireOK(t, err)
	bare := natsgo.NewMsg(in.(*call).to)
	bare.Data = []byte("bare")
	requireOK(t, conn.PublishMsg(bare))
	requireOK(t, <-result)
	// A request published without a reply subject is answered into the void.
	requireOK(t, conn.PublishMsg(natsgo.NewMsg("im.rpc.chat")))
	in, err = calls.Receive(ctx)
	requireOK(t, err)
	requireOK(t, in.Reply(ctx, dove.Message{Payload: []byte("unheard")}))
}

func TestExchangeRefusals(t *testing.T) {
	ctx := t.Context()
	for _, cfg := range []ExchangeConfig{{Prefix: "bad..prefix"}, {Timeout: -1}} {
		if _, err := newExchange(newFakeConn(), cfg); err == nil {
			t.Errorf("accepted %+v", cfg)
		}
	}
	if _, err := NewExchange(ExchangeConfig{}); err == nil {
		t.Error("accepted a missing connection")
	}
	x, conn := exchangeFor(t, ExchangeConfig{PendingMsgs: 10})
	for _, subject := range []string{"svc.*", "svc 1", ">"} {
		if _, err := x.Request(ctx, dove.Message{Topic: subject}); err == nil {
			t.Errorf("requested %q", subject)
		}
		if _, err := x.Answer(subject, ""); err == nil {
			t.Errorf("answered %q", subject)
		}
	}
	conn.failures["request"] = natsgo.ErrConnectionReconnecting
	if _, err := x.Request(ctx, dove.Message{Topic: "svc"}); !errors.Is(err, natsgo.ErrConnectionReconnecting) || permanent(err) {
		t.Fatalf("Request while reconnecting = %v", err)
	}
	conn.failures["request"] = natsgo.ErrBadHeaderMsg
	if _, err := x.Request(ctx, dove.Message{Topic: "svc"}); !errors.Is(err, natsgo.ErrBadHeaderMsg) || !permanent(err) {
		t.Fatalf("Request with a bad header key = %v", err)
	}
	conn.failures["request"] = natsgo.ErrMaxPayload
	if _, err := x.Request(ctx, dove.Message{Topic: "svc"}); !errors.Is(err, dove.ErrTooLarge) || !errors.Is(err, natsgo.ErrMaxPayload) || !permanent(err) {
		t.Fatalf("oversized Request = %v", err)
	}
	delete(conn.failures, "request")
	calls, err := x.Answer("svc", "")
	requireOK(t, err)
	conn.failures["publish"] = natsgo.ErrConnectionClosed
	go func() { _, _ = x.Request(ctx, dove.Message{Topic: "svc"}) }()
	in, err := calls.Receive(ctx)
	requireOK(t, err)
	if err := in.Reply(ctx, dove.Message{}); !errors.Is(err, natsgo.ErrConnectionClosed) {
		t.Fatalf("Reply on a closed connection = %v", err)
	}
	delete(conn.failures, "publish")
	conn.failures["next"] = natsgo.ErrConnectionClosed
	if _, err := calls.Receive(ctx); !permanent(err) {
		t.Fatalf("Receive on a closed connection = %v", err)
	}
	requireOK(t, x.Close())
	if _, err := x.Request(ctx, dove.Message{Topic: "svc"}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Request after Close = %v", err)
	}
}

func TestExchangeResponderStopsOnClosedConnection(t *testing.T) {
	ctx := t.Context()
	x, conn := exchangeFor(t, ExchangeConfig{})
	defer x.Close()
	calls, err := x.Answer("svc", "rpc")
	requireOK(t, err)
	conn.failures["next"] = natsgo.ErrConnectionClosed
	r := dove.NewResponder(calls, func(context.Context, dove.Message) (dove.Message, error) { return dove.Message{}, nil }, dove.ResponderConfig{})
	requireOK(t, r.Start(ctx))
	if err := r.Wait(); !errors.Is(err, natsgo.ErrConnectionClosed) {
		t.Fatalf("Wait = %v", err)
	}
}

func TestExchangeOnNativeConnection(t *testing.T) {
	conn, err := natsgo.Connect("nats://127.0.0.1:1", natsgo.RetryOnFailedConnect(true), natsgo.MaxReconnects(-1), natsgo.ReconnectWait(time.Hour))
	requireOK(t, err)
	defer conn.Close()
	x, err := NewExchange(ExchangeConfig{Conn: conn, Timeout: 10 * time.Millisecond})
	requireOK(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	// Before it has met a server, the client cannot send headers.
	if _, err := x.Request(ctx, dove.Message{Topic: "svc"}); err == nil {
		t.Fatal("Request succeeded without a server")
	}
	requireOK(t, x.Close())
}
