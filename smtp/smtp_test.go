package smtp

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"fmt"
	"log/slog"
	"net"
	"net/mail"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/smtp/smtptest"
)

func message(t *testing.T, id string, m Mail) dove.Message {
	t.Helper()
	msg, err := Message("app.email", m)
	if err != nil {
		t.Fatal(err)
	}
	msg.ID = id
	return msg
}

func TestMessage(t *testing.T) {
	msg := message(t, "", Mail{To: "Ada@Example.test", Subject: "Hi", Text: "Hello"})
	var m Mail
	if err := json.Unmarshal(msg.Payload, &m); err != nil {
		t.Fatal(err)
	}
	if msg.Topic != "app.email" || msg.Key != "ada@example.test" || m != (Mail{To: "Ada@Example.test", Subject: "Hi", Text: "Hello"}) {
		t.Fatalf("got %+v with %+v", msg, m)
	}
}

func TestPublish(t *testing.T) {
	server := smtptest.Start(t)
	server.Reject["gone@example.test"] = true
	var logs bytes.Buffer
	p, err := New(Config{Addr: server.Addr, From: "Shop <no-reply@example.test>", Security: Plaintext}, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	err = p.Publish(t.Context(),
		message(t, "1", Mail{To: "ada@example.test", Subject: "Grüße\r\nBcc: evil@example.test", Text: "line one\nline two with a very long tail " + strings.Repeat("x", 100) + "\n"}),
		dove.Message{ID: "2", Payload: []byte("not json")},
		message(t, "3", Mail{To: "gone@example.test", Subject: "x", Text: "x"}),
		message(t, "4", Mail{To: "not an address", Subject: "x", Text: "x"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	got := server.Messages()
	if len(got) != 1 {
		t.Fatalf("got %d messages, want only the deliverable one", len(got))
	}
	m := got[0]
	if m.From != "no-reply@example.test" || len(m.To) != 1 || m.To[0] != "ada@example.test" || m.Subject != "Grüße Bcc: evil@example.test" ||
		!strings.HasPrefix(m.Text, "line one\nline two") || !strings.Contains(m.Text, strings.Repeat("x", 100)) {
		t.Fatalf("got %+v", m)
	}
	out := logs.String()
	for _, want := range []string{`msg="mail sent" id=1`, `msg="mail dropped: unreadable message" id=2`, `msg="mail refused by the server" id=3 code=550`, `id=4 code=501`} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "ada@") {
		t.Errorf("the log names the recipient:\n%s", out)
	}
	select {
	case <-server.Arrived():
	default:
		t.Error("Arrived did not signal the delivery")
	}
}

func TestPublishFailuresAreRetried(t *testing.T) {
	server := smtptest.Start(t)
	for name, cfg := range map[string]Config{
		"no listener":      {Addr: "127.0.0.1:1", Security: Plaintext, Timeout: time.Second},
		"STARTTLS missing": {Addr: server.Addr, Security: StartTLS},
		"TLS not spoken":   {Addr: server.Addr, Security: ImplicitTLS, Timeout: time.Second},
		"auth without TLS": {Addr: server.Addr, Security: Plaintext, Username: "u", Password: "p"},
	} {
		cfg.From = "no-reply@example.test"
		p, err := New(cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Publish(t.Context(), message(t, "1", Mail{To: "ada@example.test", Subject: "x", Text: "x"})); err == nil {
			t.Errorf("%s: the delivery did not fail", name)
		}
	}
	if len(server.Messages()) != 0 {
		t.Fatal("a failed delivery arrived")
	}
}

func TestMiddlewareWrapsEachDelivery(t *testing.T) {
	server := smtptest.Start(t)
	var order []string
	mark := func(name string) dove.Middleware {
		return func(next dove.Handler) dove.Handler {
			return func(ctx context.Context, msg dove.Message) error {
				order = append(order, name+":"+msg.ID)
				return next(ctx, msg)
			}
		}
	}
	p, err := New(Config{Addr: server.Addr, From: "no-reply@example.test", Security: Plaintext}, nil, mark("outer"), mark("inner"))
	if err != nil {
		t.Fatal(err)
	}
	if p.logger != slog.Default() {
		t.Error("a nil logger is not slog.Default")
	}
	if err := p.Publish(t.Context(), message(t, "1", Mail{To: "ada@example.test"}), message(t, "2", Mail{To: "bob@example.test"})); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(order, " "); got != "outer:1 inner:1 outer:2 inner:2" {
		t.Fatalf("order %s", got)
	}
}

func TestNew(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no address":   {From: "a@example.test", Security: StartTLS},
		"no sender":    {Addr: "mail.example.test:587", Security: StartTLS},
		"no port":      {Addr: "mail.example.test", From: "a@example.test", Security: StartTLS},
		"bad sender":   {Addr: "mail.example.test:587", From: "nope", Security: StartTLS},
		"bad security": {Addr: "mail.example.test:587", From: "a@example.test", Security: "ssl"},
	} {
		if _, err := New(cfg, nil); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	p, err := New(Config{Addr: "mail.example.test:465", From: "Shop <a@example.test>", Security: ImplicitTLS}, nil)
	if err != nil || p.host != "mail.example.test" || p.cfg.Timeout != 30*time.Second || p.from.Address != "a@example.test" {
		t.Fatalf("defaults: %+v, %v", p, err)
	}
}

func TestValidateReportsEveryProblem(t *testing.T) {
	if err := (Config{Security: Plaintext}).Validate(); err != nil {
		t.Fatalf("missing values are the required tags' job: %v", err)
	}
	err := Config{Addr: "nope", From: "nope", Security: "ssl"}.Validate()
	for _, want := range []string{"addr must be host:port", "from must be", "security must be one of starttls, tls, none"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want %q", err, want)
		}
	}
}

func TestCompose(t *testing.T) {
	p, err := New(Config{Addr: "mail.example.test:25", From: "Shop <no-reply@shop.example>", Security: Plaintext}, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw := p.compose(&mail.Address{Address: "ada@example.test"}, Mail{Subject: "Hi", Text: "a\nb"})
	msg, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if id := msg.Header.Get("Message-ID"); !strings.HasSuffix(id, "@shop.example>") {
		t.Errorf("Message-ID %q", id)
	}
	if _, err := msg.Header.Date(); err != nil {
		t.Errorf("Date: %v", err)
	}
}

// scripted serves one connection: it greets, then answers each line the
// client sends with the next reply, and hangs up when the replies run out.
func scripted(t *testing.T, greeting string, replies ...string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if greeting == "" {
			return
		}
		fmt.Fprintf(conn, "%s\r\n", greeting)
		lines := bufio.NewReader(conn)
		for _, reply := range replies {
			if _, err := lines.ReadString('\n'); err != nil {
				return
			}
			fmt.Fprintf(conn, "%s\r\n", reply)
		}
	}()
	return l.Addr().String()
}

// A failure on the way, before the message is accepted, is returned for the
// relay to retry, and a 4xx reply is not mistaken for a refusal for good.
func TestSendFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		security Security
		greeting string
		replies  []string
	}{
		"hang-up before the greeting": {Plaintext, "", nil},
		"STARTTLS refused":            {StartTLS, "220 hi", []string{"250-hi\r\n250 STARTTLS", "454 TLS not available"}},
		"MAIL deferred":               {Plaintext, "220 hi", []string{"250 hi", "451 try later"}},
		"DATA deferred":               {Plaintext, "220 hi", []string{"250 hi", "250 ok", "250 ok", "451 try later"}},
		"hang-up during DATA":         {Plaintext, "220 hi", []string{"250 hi", "250 ok", "250 ok", "354 go ahead"}},
	} {
		t.Run(name, func(t *testing.T) {
			addr := scripted(t, tc.greeting, tc.replies...)
			p, err := New(Config{Addr: addr, From: "no-reply@example.test", Security: tc.security, Timeout: 5 * time.Second}, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			msg, _ := Message("mail", Mail{To: "ann@example.test", Subject: "Hi", Text: strings.Repeat("x", 1<<20)})
			if err := p.Publish(t.Context(), msg); err == nil {
				t.Fatal("the failure was dropped instead of returned")
			}
		})
	}
}

func TestMessageRejectsInvalidUTF8(t *testing.T) {
	if _, err := Message("mail", Mail{To: "ann@example.test", Subject: "\xff"}); err == nil {
		t.Fatal("invalid UTF-8 was encoded")
	}
}
