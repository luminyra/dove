package nats

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/resil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// pullServer speaks enough of the NATS protocol to answer the pulls of a
// grant as script says, and to record what else is published.
type pullServer struct {
	net.Listener
	// script returns the answers to the pull of body: "404 No Messages" for a
	// status, "" for silence, and "msg SEQ DELIVERED" for a message.
	script func(body string) []string
	// mute leaves acknowledgements without the answer that they are stored.
	mute atomic.Bool
	// doubled counts the requests whose answer has more than one subscription.
	doubled atomic.Int32
	mu      sync.Mutex
	sent    []string // SUBJECT BODY
}

func newPullServer(t *testing.T, script func(string) []string) (*pullServer, *natsgo.Conn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &pullServer{Listener: l, script: script}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		conn, err := l.Accept()
		if err == nil {
			s.serve(conn)
		}
	}()
	nc, err := natsgo.Connect("nats://" + l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return s, nc
}

func (s *pullServer) serve(conn net.Conn) {
	defer conn.Close()
	_, _ = io.WriteString(conn, `INFO {"server_id":"test","version":"2.12.0","proto":1,"max_payload":1048576,"headers":true}`+"\r\n")
	subs := map[string]string{}
	for r := bufio.NewReader(conn); ; {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		f := strings.Fields(line)
		switch f[0] {
		case "PING":
			_, _ = io.WriteString(conn, "PONG\r\n")
		case "SUB":
			subs[strings.TrimSuffix(f[1], "*")] = f[len(f)-1]
		case "PUB":
			n := 0
			_, _ = fmt.Sscan(f[len(f)-1], &n)
			body := make([]byte, n+2)
			if _, err := io.ReadFull(r, body); err != nil {
				return
			}
			subject, text := f[1], string(body[:n])
			s.mu.Lock()
			s.sent = append(s.sent, subject+" "+text)
			s.mu.Unlock()
			if len(f) < 4 {
				continue
			}
			sid, listening := "", 0
			for prefix, id := range subs {
				if strings.HasPrefix(f[2], prefix) {
					sid = id
					listening++
				}
			}
			if listening > 1 {
				s.doubled.Add(1) // A server sends to each of them.
			}
			if strings.HasPrefix(subject, "$JS.ACK.") {
				if s.mute.Load() {
					continue
				}
				fmt.Fprintf(conn, "MSG %s %s 0\r\n\r\n", f[2], sid)
				continue
			}
			for _, a := range s.script(text) {
				var seq, delivered int
				if n, _ := fmt.Sscanf(a, "msg %d %d", &seq, &delivered); n == 2 {
					fmt.Fprintf(conn, "MSG shop.events.acme.paid %s $JS.ACK.SHOP.acme.%d.%d.1.1766000000000000000.0 2\r\n{}\r\n", sid, delivered, seq)
				} else if a != "" {
					h := "NATS/1.0 " + a + "\r\n\r\n"
					fmt.Fprintf(conn, "HMSG %s %s %d %d\r\n%s\r\n", f[2], sid, len(h), len(h), h)
				}
			}
		}
	}
}

func (s *pullServer) published(t *testing.T, want string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		s.mu.Lock()
		all := strings.Join(s.sent, "\n")
		s.mu.Unlock()
		if strings.Contains(all, want) {
			return
		}
	}
	t.Errorf("%s was not published", want)
}

func TestGrantValidation(t *testing.T) {
	conn := new(natsgo.Conn)
	for _, g := range []Grant{{}, {Stream: "S"}, {Consumer: "c"}, {Stream: "S", Consumer: "a.b"}, {Stream: "S.>", Consumer: "c"},
		{Stream: "S", Consumer: "c", AckWait: -1}, {Stream: "S", Consumer: "c", APIPrefix: "a.*"}} {
		if _, err := NewGrantSource(conn, g); err == nil {
			t.Errorf("%+v was taken", g)
		}
		if _, err := NewGrantConsumer(conn, g, nil, dove.ConsumerConfig{}); err == nil {
			t.Errorf("a consumer of %+v was taken", g)
		}
	}
	if _, err := NewGrantSource(nil, Grant{Stream: "S", Consumer: "c"}); err == nil {
		t.Error("no connection was taken")
	}
}

func TestGrantPullAndSettle(t *testing.T) {
	pulls := 0
	s, conn := newPullServer(t, func(body string) []string {
		pulls++
		switch pulls {
		case 1:
			return []string{"404 No Messages"} // so that Fetch waits
		case 2:
			if !strings.Contains(body, `"expires"`) || !strings.Contains(body, `"idle_heartbeat"`) {
				t.Errorf("a waiting pull of %s", body)
			}
			return []string{"100 Idle Heartbeat", "msg 7 1"}
		case 3:
			if !strings.Contains(body, `"batch":64`) || !strings.Contains(body, `"no_wait":true`) {
				t.Errorf("a pull of %s", body)
			}
			return []string{"msg 7 2", "msg 8 1", "msg 9 1", "408 Request Timeout"}
		}
		return []string{"msg 10 1", "409 Consumer Deleted"}
	})
	src, err := NewGrantSource(conn, Grant{Stream: "SHOP", Consumer: "acme", APIPrefix: "shop.api."})
	if err != nil {
		t.Fatal(err)
	}
	if i := src.Describe(); i.Topic != "SHOP" || i.Group != "acme" || src.KeyOrdered() {
		t.Error(i)
	}
	ctx := t.Context()
	ds, err := src.Fetch(ctx, 200)
	if err != nil || len(ds) != 1 {
		t.Fatal(ds, err)
	}
	s.published(t, "shop.api.CONSUMER.MSG.NEXT.SHOP.acme ")
	d := ds[0].(dove.RejectableDelivery)
	if m := d.Message(); m.Topic != "shop.events.acme.paid" || string(m.Payload) != "{}" || m.ID == "" || m.Time.IsZero() || d.Attempt() != 1 || d.Rejected() != 0 {
		t.Errorf("%+v", m)
	}
	if err := d.Reject(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	s.published(t, `$JS.ACK.SHOP.acme.1.7.1.1766000000000000000.0 -NAK {"delay": 1000000000}`)
	if ds, err = src.Fetch(ctx, 200); err != nil || len(ds) != 3 {
		t.Fatal(ds, err)
	}
	if r := ds[0].(dove.RejectableDelivery); r.Attempt() != 2 || r.Rejected() != 1 {
		t.Error("the rejection was not counted:", r.Attempt(), r.Rejected())
	}
	src.renew()
	s.published(t, "$JS.ACK.SHOP.acme.1.9.1.1766000000000000000.0 +WPI")
	if err := ds[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	s.published(t, "$JS.ACK.SHOP.acme.2.7.1.1766000000000000000.0 +ACK")
	if len(src.grant.rejected) != 0 {
		t.Error("an acknowledged message is still counted")
	}
	if n := conn.NumSubscriptions(); n != 1 {
		t.Fatalf("%d subscriptions after an acknowledgement, want that of its answer", n)
	}
	if err := ds[1].Nack(ctx, 0); err != nil {
		t.Fatal(err)
	}
	s.published(t, "$JS.ACK.SHOP.acme.1.8.1.1766000000000000000.0 -NAK")
	var raw jetstream.Msg
	if !ds[2].(interface{ As(any) bool }).As(&raw) {
		t.Fatal("no native message")
	}
	if raw.Subject() == "" || raw.Reply() == "" || raw.Headers() != nil {
		t.Error(raw)
	}
	for _, do := range []func() error{raw.Ack, raw.Term, func() error { return raw.TermWithReason("") }, func() error { return raw.TermWithReason("bad") }} {
		if err := do(); err != nil {
			t.Error(err)
		}
	}
	s.published(t, "+TERM bad")
	// What came before the end of a pull is not lost with it.
	if ds, err = src.Fetch(ctx, 200); err != nil || len(ds) != 1 {
		t.Fatal(ds, err)
	}
	if n := s.doubled.Load(); n != 0 {
		t.Errorf("the messages of %d pulls come twice", n)
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
	s.published(t, "$JS.ACK.SHOP.acme.1.10.1.1766000000000000000.0 -NAK") // Close gives it back.
	if _, err := src.Fetch(ctx, 1); !errors.Is(err, io.ErrClosedPipe) {
		t.Error("after Close:", err)
	}
}

// What the operator has to mend is told, and does not end a dove.Consumer.
func TestGrantFailures(t *testing.T) {
	t.Parallel()
	for answer, want := range map[string]string{"503": "does not exist", "": "does not exist", "409 Consumer Deleted": "409 Consumer Deleted", "400 Bad Request": "400 Bad Request"} {
		t.Run(answer, func(t *testing.T) {
			_, conn := newPullServer(t, func(string) []string { return []string{answer} })
			src, err := NewGrantSource(conn, Grant{Stream: "SHOP", Consumer: "acme"})
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			if ds, err := src.Fetch(t.Context(), 1); err == nil || !strings.Contains(err.Error(), want) || resil.IsStop(err) || len(ds) != 0 {
				t.Errorf("%d deliveries, %v", len(ds), err)
			}
		})
	}
}

// An acknowledgement counts once the server has it stored.
func TestGrantAckWaitsForServer(t *testing.T) {
	s, conn := newPullServer(t, func(string) []string { return []string{"msg 7 1"} })
	src, err := NewGrantSource(conn, Grant{Stream: "SHOP", Consumer: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	ds, err := src.Fetch(t.Context(), 1)
	if err != nil || len(ds) != 1 {
		t.Fatal(ds, err)
	}
	s.mute.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := ds[0].Ack(ctx); err == nil {
		t.Error("acknowledged, though the server did not say so")
	}
	s.published(t, "+ACK")
}

// Messages that had come when a Fetch is canceled go back at once.
func TestGrantCanceledFetchReturnsMessages(t *testing.T) {
	s, conn := newPullServer(t, func(string) []string { return []string{"msg 7 1"} }) // and no end of the pull
	src, err := NewGrantSource(conn, Grant{Stream: "SHOP", Consumer: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		for conn.Stats().InMsgs == 0 && t.Context().Err() == nil {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	if ds, err := src.Fetch(ctx, 5); !errors.Is(err, context.Canceled) || len(ds) != 0 {
		t.Fatal(ds, err)
	}
	s.published(t, "$JS.ACK.SHOP.acme.1.7.1.1766000000000000000.0 -NAK")
}

// While there is no connection no pull is made, not even for later: the server
// would answer it when nobody listens.
func TestGrantWithoutConnection(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	conn, err := Connect(Connection{URL: "nats://" + addr}, ConnectOptions{Retry: true, Logger: slog.New(slog.DiscardHandler),
		Options: []natsgo.Option{natsgo.ReconnectWait(10 * time.Millisecond), natsgo.ReconnectJitter(0, 0)}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	src, err := NewGrantSource(conn, Grant{Stream: "SHOP", Consumer: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for range 3 {
		if ds, err := src.Fetch(t.Context(), 1); !errors.Is(err, errAway) || resil.IsStop(err) || len(ds) != 0 {
			t.Fatalf("%d deliveries, %v", len(ds), err)
		}
	}
	if l, err = net.Listen("tcp", addr); err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var pulls atomic.Int32
	s := &pullServer{Listener: l, script: func(string) []string { pulls.Add(1); return []string{"msg 1 1"} }}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	for deadline := time.Now().Add(10 * time.Second); !conn.IsConnected(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no connection")
		}
	}
	if ds, err := src.Fetch(t.Context(), 1); err != nil || len(ds) != 1 || pulls.Load() != 1 {
		t.Errorf("%d deliveries after %d pulls, %v", len(ds), pulls.Load(), err)
	}
}

func TestGrantFetchIsCanceled(t *testing.T) {
	asked := make(chan struct{}, 8)
	_, conn := newPullServer(t, func(body string) []string {
		if strings.Contains(body, "no_wait") {
			return []string{"404 No Messages"}
		}
		asked <- struct{}{}
		return []string{"100 Idle Heartbeat"}
	})
	src, err := NewGrantSource(conn, Grant{Stream: "SHOP", Consumer: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	ctx, cancel := context.WithCancel(t.Context())
	go func() { <-asked; cancel() }()
	if _, err := src.Fetch(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	conn.Close()
	if _, err := src.Fetch(t.Context(), 1); !resil.IsStop(err) {
		t.Error("a connection that its owner closed goes on:", err)
	}
}
