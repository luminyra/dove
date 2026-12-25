package smtp

import (
	"bufio"
	"bytes"
	"context"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net"
	"net/mail"
	"net/textproto"
	"slices"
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
	if err := p.Publish(t.Context(), message(t, "1", Mail{To: "ada@example.test", Subject: "Grüße\r\nBcc: evil@example.test", Text: "line one\nline two with a very long tail " + strings.Repeat("x", 100) + "\n"})); err != nil {
		t.Fatal(err)
	}
	for _, msg := range []dove.Message{
		{ID: "2", Payload: []byte("not json")},
		message(t, "3", Mail{To: "gone@example.test", Subject: "x", Text: "x"}),
		// Message refuses a malformed recipient; a row staged before it did
		// fails for good.
		{ID: "4", Payload: []byte(`{"to":"not an address","subject":"x","text":"x"}`)},
	} {
		err := p.Publish(t.Context(), msg, message(t, "5", Mail{To: "ada@example.test", Subject: "x", Text: "x"}))
		if !isPermanent(err) || strings.Contains(err.Error(), "@") {
			t.Fatalf("%s: %v", msg.ID, err)
		}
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
	for _, want := range []string{`msg="mail sent" id=1`, `msg="mail cannot be sent: unreadable message" id=2`, `msg="mail refused by the server" id=3 stage="RCPT TO" code=550`, `id=4 stage="RCPT TO" code=501`} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "ada@") || strings.Contains(out, "reply=") {
		t.Errorf("the log names the recipient or quotes the server:\n%s", out)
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

// A 5xx reply before RCPT TO says the session or the configuration is at
// fault, such as rotated credentials, a blocked address or a refused
// sender, so the mail is kept for a retry instead of dropped.
func TestSessionRefusalsAreRetried(t *testing.T) {
	for _, tc := range []struct {
		stage, reply string
	}{
		{"greeting", "554 5.7.1 your address is blocked"},
		{"EHLO", "550 go away"},
		{"AUTH", "535 5.7.8 authentication credentials invalid"},
		{"MAIL", "550 5.7.1 sender refused"},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			server := smtptest.Start(t)
			server.Auth = true
			server.Fail(tc.stage, tc.reply)
			var logs bytes.Buffer
			p, err := New(Config{Addr: server.Addr, From: "no-reply@example.test", Security: Plaintext, Username: "u", Password: "rotated"},
				slog.New(slog.NewTextHandler(&logs, nil)))
			if err != nil {
				t.Fatal(err)
			}
			err = p.Publish(t.Context(), message(t, "1", Mail{To: "ada@example.test", Subject: "x", Text: "x"}))
			reply, ok := errors.AsType[*textproto.Error](err)
			if !ok || !strings.HasPrefix(tc.reply, fmt.Sprint(reply.Code)) {
				t.Fatalf("err = %v, want the %s reply returned", err, tc.stage)
			}
			if strings.Contains(logs.String(), "refused") || len(server.Messages()) != 0 {
				t.Fatalf("the mail was dropped or sent:\n%s", logs.String())
			}
		})
	}
}

// A 5xx reply to RCPT TO or DATA refuses this message for good: it is
// logged with the stage and the code and fails with a permanent error, for
// the relay to make a dead letter. The server's reply, which may quote the
// recipient, is logged only at debug level.
func TestMessageRefusalsFailForGood(t *testing.T) {
	for _, tc := range []struct {
		stage, reply, logged string
	}{
		{"RCPT", "550 5.1.1 mailbox unavailable", `stage="RCPT TO" code=550 reply="5.1.1 mailbox unavailable"`},
		{"DATA", "554 5.5.1 no valid recipients", `stage=DATA code=554 reply="5.5.1 no valid recipients"`},
		{".", "554 5.7.1 message looks like spam", `stage=DATA code=554 reply="5.7.1 message looks like spam"`},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			server := smtptest.Start(t)
			server.Fail(tc.stage, tc.reply)
			var logs bytes.Buffer
			p, err := New(Config{Addr: server.Addr, From: "no-reply@example.test", Security: Plaintext},
				slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
			if err != nil {
				t.Fatal(err)
			}
			if err := p.Publish(t.Context(), message(t, "1", Mail{To: "ada@example.test", Subject: "x", Text: "x"})); !isPermanent(err) {
				t.Fatalf("the refused mail did not fail for good: %v", err)
			}
			if want := `level=DEBUG msg="mail refused by the server" id=1 ` + tc.logged; !strings.Contains(logs.String(), want) {
				t.Errorf("log lacks %q:\n%s", want, logs.String())
			}
			warn := tc.logged[:strings.Index(tc.logged, " reply=")]
			if want := `level=WARN msg="mail refused by the server" id=1 ` + warn + "\n"; !strings.Contains(logs.String(), want) {
				t.Errorf("log lacks %q:\n%s", want, logs.String())
			}
			if len(server.Messages()) != 0 {
				t.Error("the refused mail arrived")
			}
		})
	}
}

// Once the server accepts the data the mail is sent: a server that hangs up
// instead of answering QUIT must not get it again.
func TestQuitFailureAfterAcceptedData(t *testing.T) {
	server := smtptest.Start(t)
	server.Fail("QUIT", "")
	p, err := New(Config{Addr: server.Addr, From: "no-reply@example.test", Security: Plaintext}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(t.Context(), message(t, "1", Mail{To: "ada@example.test", Subject: "x", Text: "x"})); err != nil {
		t.Fatalf("an accepted mail was reported as failed: %v", err)
	}
	if n := len(server.Messages()); n != 1 {
		t.Fatalf("%d messages arrived", n)
	}
}

// The Message-ID that a server gives the mail, as Cloudflare Email Service
// does, comes back from Send and is in the log.
func TestSendReturnsTheAssignedMessageID(t *testing.T) {
	for reply, want := range map[string]string{
		"250 2.0.0 Ok <jZTWt0pQO4p2@shop.example>": "<jZTWt0pQO4p2@shop.example>",
		"250 2.0.0 Ok":                                 "",
		"250 2.0.0 Ok: queued as <4F2A1>":              "",
		"250-2.0.0 Ok\r\n250 <a.b-1@c.example>":        "<a.b-1@c.example>",
		"250 accepted for <Ada@example.test> as <a@x>": "<a@x>",
		"250 accepted for <ada@example.test>":          "",
		// Callers store it, so only a short one of printable ASCII is one.
		"250 Ok <a\x00b@x>":                             "",
		"250 Ok <\xff\xfe@x>":                           "",
		"250 Ok <\x1b[31m@x>":                           "",
		"250 Ok <信@x>":                                  "",
		"250 Ok <" + strings.Repeat("a", 251) + "@x>":   "<" + strings.Repeat("a", 251) + "@x>",
		"250 Ok <" + strings.Repeat("a", 252) + "@x>":   "",
		"250 Ok <" + strings.Repeat("a", 1<<20) + "@x>": "",
	} {
		server := smtptest.Start(t)
		server.Fail(".", reply)
		var logs bytes.Buffer
		p, err := New(Config{Addr: server.Addr, From: "no-reply@example.test", Security: Plaintext}, slog.New(slog.NewTextHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		id, err := p.Send(t.Context(), "m-1", Mail{To: "ada@example.test", Subject: "Hi", Text: "x"})
		if err != nil || id != want {
			t.Errorf("%q: got %q, %v; want %q", reply, id, err, want)
		}
		if got := strings.Contains(logs.String(), "message_id="); got != (want != "") {
			t.Errorf("%q: logged %s", reply, logs.String())
		}
	}
}

// Send tells a refusal for good from a failure that may pass, as Publish does.
func TestSendTellsRefusalsFromFailures(t *testing.T) {
	for reply, permanent := range map[string]bool{
		"451 4.7.1 daily sending limit exceeded": false,
		"421 try again later":                    false,
		"":                                       false,
		"554 5.7.1 recipient is suppressed":      true,
	} {
		server := smtptest.Start(t)
		server.Fail(".", reply)
		p, err := New(Config{Addr: server.Addr, From: "no-reply@example.test", Security: Plaintext}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		id, err := p.Send(t.Context(), "m-1", Mail{To: "ada@example.test", Subject: "Hi", Text: "x"})
		if err == nil || id != "" || isPermanent(err) != permanent {
			t.Errorf("%q: got %q, %v; want permanent %v", reply, id, err, permanent)
		}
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
	if err := p.Publish(t.Context(), message(t, "1", Mail{To: "ada@example.test", Subject: "x", Text: "x"}), message(t, "2", Mail{To: "bob@example.test", Subject: "x", Text: "x"})); err != nil {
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

// An unset Security is StartTLS, never plain text: the server here offers no
// STARTTLS, so nothing may reach it.
func TestSecurityDefault(t *testing.T) {
	cfg := Config{Addr: "mail.example.test:587", From: "a@example.test", Username: "u"}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	server := smtptest.Start(t)
	cfg.Addr, cfg.Username = server.Addr, ""
	p, err := New(cfg, nil)
	if err != nil || p.cfg.Security != StartTLS {
		t.Fatalf("security %q, %v", p.cfg.Security, err)
	}
	msg, err := Message("mail", Mail{To: "ann@example.test", Subject: "Hi", Text: "Hello"})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(t.Context(), msg); err == nil {
		t.Fatal("the mail went out without TLS")
	}
	if n := len(server.Messages()); n != 0 {
		t.Fatalf("%d mails reached the server", n)
	}
}

func TestValidateReportsEveryProblem(t *testing.T) {
	if err := (Config{Security: Plaintext}).Validate(); err != nil {
		t.Fatalf("missing values are the required tags' job: %v", err)
	}
	err := Config{Addr: "nope", From: "nope", Security: "ssl", LocalName: "a\r\nRSET"}.Validate()
	for _, want := range []string{"addr must be host:port", "from must be", "security must be one of starttls, tls, none", "local_name must be a host name"} {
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
	raw := p.compose(&mail.Address{Address: "ada@example.test"}, Mail{Subject: "Hi", Text: "a\nb"}, "")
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

func TestComposeHTML(t *testing.T) {
	p, err := New(Config{Addr: "mail.example.test:25", From: "Shop <no-reply@shop.example>", Security: Plaintext}, nil)
	if err != nil {
		t.Fatal(err)
	}
	html := "<p>Grüße, <b>Ada</b></p>\n<p>" + strings.Repeat("y", 100) + "</p>"
	raw := p.compose(&mail.Address{Address: "ada@example.test"}, Mail{Subject: "Hi", Text: "Grüße, Ada", HTML: html}, "m-1")
	msg, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	media, params, err := mime.ParseMediaType(msg.Header.Get("Content-Type"))
	if err != nil || media != "multipart/alternative" {
		t.Fatalf("Content-Type %q: %v", msg.Header.Get("Content-Type"), err)
	}
	r := multipart.NewReader(msg.Body, params["boundary"])
	want := [][2]string{{"text/plain", "Grüße, Ada"}, {"text/html", strings.ReplaceAll(html, "\n", "\r\n")}}
	for i, w := range want {
		part, err := r.NextPart() // Decodes quoted-printable.
		if err != nil {
			t.Fatalf("part %d: %v", i, err)
		}
		body, _ := io.ReadAll(part)
		if ct := part.Header.Get("Content-Type"); ct != w[0]+"; charset=utf-8" || string(body) != w[1] {
			t.Errorf("part %d: %s %q", i, ct, body)
		}
	}
	if _, err := r.NextPart(); err != io.EOF {
		t.Errorf("a third part: %v", err)
	}
	if again := p.compose(&mail.Address{Address: "ada@example.test"}, Mail{Subject: "Hi", Text: "x", HTML: "y"}, "m-1"); !bytes.Contains(again, []byte(params["boundary"])) {
		t.Error("the boundary is not stable for a message ID")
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

// PLAIN authentication in the clear works only with a server on this
// machine, so any other is refused at once rather than on every delivery.
func TestValidateRefusesInsecureAuth(t *testing.T) {
	for addr, ok := range map[string]bool{"mail.example.test:25": false, "localhost:25": true, "127.0.0.1:25": true, "[::1]:25": true} {
		err := Config{Addr: addr, From: "a@example.test", Security: Plaintext, Username: "u"}.Validate()
		if (err == nil) != ok || err != nil && !strings.Contains(err.Error(), "username needs security starttls or tls") {
			t.Errorf("%s: %v", addr, err)
		}
	}
	if err := (Config{Addr: "mail.example.test:587", From: "a@example.test", Security: StartTLS, Username: "u"}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestMailValidate(t *testing.T) {
	if err := (Mail{To: "Ada <ada@example.test>", Subject: "Hi", Text: "Hello"}).Validate(); err != nil {
		t.Fatal(err)
	}
	_, err := Message("app.email", Mail{To: "not an address"})
	for _, want := range []string{"smtp: ", "to must be an email address", "subject is required", "text is required"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want %q", err, want)
		}
	}
	if err := (Mail{Subject: "x", Text: "x"}).Validate(); err == nil || !strings.Contains(err.Error(), "to is required") {
		t.Fatal(err)
	}
}

// Handle reports a message that can never be sent as a permanent failure,
// which a dove.Consumer dead-letters at once, and other failures as they are.
func TestHandle(t *testing.T) {
	server := smtptest.Start(t)
	server.Reject["gone@example.test"] = true
	p, err := New(Config{Addr: server.Addr, From: "no-reply@example.test", Security: Plaintext, LocalName: "mailer.example.test"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Handle(t.Context(), message(t, "1", Mail{To: "ada@example.test", Subject: "x", Text: "x"})); err != nil {
		t.Fatal(err)
	}
	if got := server.Messages(); len(got) != 1 || got[0].Hello != "mailer.example.test" {
		t.Fatalf("got %+v", got)
	}
	if _, dropped := errors.AsType[*dropError](p.Handle(t.Context(), dove.Message{ID: "2", Payload: []byte("not json")})); !dropped {
		t.Fatal("unreadable message not dropped")
	}
	server.Fail("MAIL", "451 try later")
	err = p.Handle(t.Context(), message(t, "3", Mail{To: "ada@example.test", Subject: "x", Text: "x"}))
	if reply, ok := errors.AsType[*textproto.Error](err); !ok || reply.Code != 451 {
		t.Fatal(err)
	}
	if _, dropped := errors.AsType[*dropError](err); dropped {
		t.Fatal("transient failure dropped")
	}
	server.Fail("MAIL", "250 ok")

	broker := dove.NewMemory()
	src, err := broker.Subscribe("app.email", "mailer")
	if err != nil {
		t.Fatal(err)
	}
	dead, err := broker.Subscribe("app.email.dlq", "audit")
	if err != nil {
		t.Fatal(err)
	}
	if err := broker.Publish(t.Context(), message(t, "4", Mail{To: "gone@example.test", Subject: "x", Text: "x"})); err != nil {
		t.Fatal(err)
	}
	c := dove.NewConsumer(src, p.Handle, dove.ConsumerConfig{DeadLetter: broker, Logger: slog.New(slog.DiscardHandler)})
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ds, err := dead.Fetch(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if h := ds[0].Message().Headers; h["dove-attempt"] != "1" || h["dove-error"] != "smtp: RCPT TO refused with 550" {
		t.Fatalf("dead letter %+v", h)
	}
}

// Ending the context interrupts a delivery blocked on the server, such as
// when a relay stops, without waiting for the timeout.
func TestCancellationInterruptsDelivery(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		conn, err := l.Accept()
		if err == nil {
			defer conn.Close()
			_, _ = conn.Read(make([]byte, 1)) // Never greet.
		}
	}()
	p, err := New(Config{Addr: l.Addr().String(), From: "no-reply@example.test", Security: Plaintext, Timeout: time.Minute}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.Publish(ctx, message(t, "1", Mail{To: "ada@example.test", Subject: "x", Text: "x"})); err == nil {
		t.Fatal("hung delivery succeeded")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("waited %v", d)
	}
}

// isPermanent reports an error marked with dove.Permanent around a message
// that can never be sent.
func isPermanent(err error) bool {
	_, dropped := errors.AsType[*dropError](err)
	_, direct := err.(*dropError)
	return dropped && !direct && strings.HasSuffix(fmt.Sprintf("%T", err), "stopError")
}

func TestRetryMessageID(t *testing.T) {
	server := smtptest.Start(t)
	p, err := New(Config{Addr: server.Addr, From: "a@example.test", Security: Plaintext}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"abc", "abc", "different", "", ""} {
		if err := p.Publish(t.Context(), message(t, id, Mail{To: "b@example.test", Subject: "retry", Text: "hello"})); err != nil {
			t.Fatal(err)
		}
	}
	m := server.Messages()
	if m[0].MessageID == "" || m[0].MessageID != m[1].MessageID || m[0].MessageID == m[2].MessageID || m[3].MessageID == m[4].MessageID {
		t.Error("unstable Message-ID")
	}
}

func TestDial(t *testing.T) {
	server := smtptest.Start(t)
	blocked := errors.New("blocked")
	var asked []string
	refuse := true
	p, err := New(Config{Addr: "mail.example.com:25", Security: Plaintext, From: "shop@example.com",
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			asked = append(asked, network+" "+address)
			if refuse {
				return nil, blocked
			}
			return (&net.Dialer{}).DialContext(ctx, network, server.Addr)
		}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mail := Mail{To: "ada@example.com", Subject: "Hello", Text: "Hi"}
	if _, err := p.Send(t.Context(), "m-1", mail); !errors.Is(err, blocked) {
		t.Errorf("a refused address: %v", err)
	}
	refuse = false
	if _, err := p.Send(t.Context(), "m-1", mail); err != nil {
		t.Error(err)
	}
	if want := []string{"tcp mail.example.com:25", "tcp mail.example.com:25"}; !slices.Equal(asked, want) {
		t.Errorf("dialled %q, want %q", asked, want)
	}
}
