// Package smtp delivers email over SMTP as a dove.Publisher.
//
// Stage a [Mail] with [Message], typically through a transactional outbox,
// and let the outbox relay publish to a [Publisher], which sends each
// message to the mail server:
//
//	msg, err := smtp.Message("app.email", smtp.Mail{To: to, Subject: subject, Text: text})
//	...
//	mailer, err := smtp.New(cfg.SMTP, logger)
//	relay := box.Relay(mailer, outbox.RelayConfig{})
package smtp

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	netsmtp "net/smtp"
	"net/textproto"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/veto"
)

// Security says how SMTP connections are protected.
type Security string

const (
	// StartTLS upgrades a plain connection, usually on port 587, and fails
	// if the server cannot.
	StartTLS Security = "starttls"
	// ImplicitTLS connects with TLS from the start, usually on port 465.
	ImplicitTLS Security = "tls"
	// Plaintext sends everything in the clear. Use it only with a local
	// relay or a development mail catcher.
	Plaintext Security = "none"
)

// Config locates the mail server. Its tags let github.com/luminyra/conf and
// TOML decoders fill it.
type Config struct {
	// Addr is host:port.
	Addr string `toml:"addr" json:"addr" env:"ADDR" required:"true" usage:"mail server host:port"`
	// Security defaults to StartTLS, also when it is empty.
	Security Security `toml:"security" json:"security" env:"SECURITY" default:"starttls" usage:"starttls, tls or none"`
	// Username, when set, logs in with PLAIN authentication, which net/smtp
	// allows only over TLS or to localhost.
	Username string `toml:"username" json:"username" env:"USERNAME" usage:"SMTP login; empty sends without one"`
	Password string `toml:"password" json:"password" env:"PASSWORD" secret:"true" usage:"SMTP password"`
	// From is the sender, such as "Shop <no-reply@shop.example>".
	From string `toml:"from" json:"from" env:"FROM" required:"true" usage:"sender, such as Shop <no-reply@shop.example>"`
	// Timeout bounds each delivery. Zero means 30 seconds.
	Timeout time.Duration `toml:"timeout" json:"timeout" env:"TIMEOUT" default:"30s" usage:"time allowed for one delivery"`
	// LocalName is the host name sent in EHLO. Empty means the machine's
	// host name, or localhost when it has none. Servers that check it want
	// a name that resolves to the sending address.
	LocalName string `toml:"local_name" json:"local_name" env:"LOCAL_NAME" usage:"host name sent in EHLO; empty uses the machine's"`
	// Dial opens the connection to Addr. Set it in code where others choose
	// the mail server, such as to the DialContext of a Guard of
	// github.com/luminyra/trans/client, which refuses internal addresses. Nil
	// dials with a net.Dialer.
	Dial func(ctx context.Context, network, address string) (net.Conn, error) `toml:"-" json:"-"`
}

// Validate reports every malformed setting. A missing address or sender is
// left to the required tags, which github.com/luminyra/conf reports, and to
// New, which reports it with the rest.
func (cfg Config) Validate() error {
	return veto.All(
		veto.Field("addr", cfg.Addr, func(addr string) error {
			if _, _, err := net.SplitHostPort(addr); addr != "" && err != nil {
				return veto.Fail("INVALID_ADDR", "must be host:port")
			}
			return nil
		}),
		veto.Field("from", cfg.From, func(from string) error {
			if _, err := mail.ParseAddress(from); from != "" && err != nil {
				return veto.Fail("INVALID_FROM", "must be an address such as Shop <no-reply@shop.example>")
			}
			return nil
		}),
		veto.Field("security", cmp.Or(cfg.Security, StartTLS), veto.OneOf(StartTLS, ImplicitTLS, Plaintext)),
		veto.Field("username", cfg.Username, func(username string) error {
			// net/smtp refuses PLAIN authentication in the clear to any
			// server but this machine, on every delivery.
			host, _, _ := net.SplitHostPort(cfg.Addr)
			if username != "" && cfg.Security == Plaintext && host != "localhost" && host != "127.0.0.1" && host != "::1" {
				return veto.Fail("INSECURE_AUTH", "needs security starttls or tls, unless the server is on localhost")
			}
			return nil
		}),
		veto.Field("local_name", cfg.LocalName, func(name string) error {
			if strings.ContainsAny(name, " \t\r\n") {
				return veto.Fail("INVALID_LOCAL_NAME", "must be a host name")
			}
			return nil
		}),
	)
}

// Mail is a plain-text email, as a message's JSON payload carries it.
type Mail struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Text    string `json:"text"`
	// HTML, when set, is sent with Text as multipart/alternative, for
	// clients that show HTML; Text remains the version for the others.
	// It is sent as it is: escape what it quotes.
	HTML string `json:"html,omitempty"`
}

// Validate reports a recipient that is not an email address and a missing
// subject or text, naming each field.
func (m Mail) Validate() error {
	return veto.All(
		veto.Field("to", m.To, veto.Required, func(to string) error {
			if _, err := mail.ParseAddress(to); to != "" && err != nil {
				return veto.Fail("INVALID_TO", "must be an email address")
			}
			return nil
		}),
		veto.Field("subject", m.Subject, veto.Required),
		veto.Field("text", m.Text, veto.Required),
	)
}

// Message returns a message on topic that carries m, after checking m with
// Validate, so that a mail that could never be sent fails where it is
// staged rather than in the relay. Its key is the recipient, so that mail
// that keeps failing holds back only its own recipient's.
func Message(topic string, m Mail) (dove.Message, error) {
	if err := m.Validate(); err != nil {
		return dove.Message{}, fmt.Errorf("smtp: %w", err)
	}
	payload, err := json.Marshal(m)
	if err != nil {
		return dove.Message{}, err
	}
	return dove.Message{Topic: topic, Key: strings.ToLower(m.To), Payload: payload}, nil
}

// Publisher sends each message it publishes as an email. It is safe for
// concurrent use.
type Publisher struct {
	cfg       Config
	from      *mail.Address
	host      string
	localName string
	logger    *slog.Logger
	deliver   dove.Handler
}

// New checks cfg without connecting. A nil logger means slog.Default.
// middleware wraps the delivery of each message, the first outermost, such
// as tracing it as the consumer of the span that staged it.
func New(cfg Config, logger *slog.Logger, middleware ...dove.Middleware) (*Publisher, error) {
	err := veto.All(
		veto.Field("addr", cfg.Addr, veto.Required),
		veto.Field("from", cfg.From, veto.Required),
		cfg.Validate(),
	)
	if err != nil {
		return nil, fmt.Errorf("smtp: %w", err)
	}
	cfg.Security = cmp.Or(cfg.Security, StartTLS)
	host, _, _ := net.SplitHostPort(cfg.Addr)
	from, _ := mail.ParseAddress(cfg.From)
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.Dial == nil {
		cfg.Dial = (&net.Dialer{}).DialContext
	}
	if logger == nil {
		logger = slog.Default()
	}
	localName := cfg.LocalName
	if localName == "" {
		if localName, _ = os.Hostname(); localName == "" {
			localName = "localhost"
		}
	}
	p := &Publisher{cfg: cfg, from: from, host: host, localName: localName, logger: logger}
	p.deliver = p.deliverOne
	for _, m := range slices.Backward(middleware) {
		p.deliver = m(p.deliver)
	}
	return p, nil
}

// Publish sends each message in turn and stops at the first failure. A
// message that can never be sent, because its payload is not a Mail, its
// recipient is malformed or the server refuses its recipient or its content
// for good with a 5xx reply to RCPT TO or DATA, is logged and fails with an
// error marked with dove.Permanent, which an outbox relay makes a dead
// letter. Its text names the stage and the reply code but not the server's
// reply, which may quote the recipient. Any other failure is returned as it
// is, so that the relay tries again later. That includes a 5xx reply to the
// greeting, EHLO, STARTTLS, AUTH or MAIL FROM, which says the session or the
// configuration is at fault, such as rotated credentials or a blocked
// address, rather than the message.
func (p *Publisher) Publish(ctx context.Context, msgs ...dove.Message) error {
	for _, msg := range msgs {
		if err := p.deliver(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

// Handle sends one message as an email, as a dove.Handler, so that a
// dove.Consumer with its retries, dead letters and deduplication can drive
// the Publisher rather than an outbox relay. Like Publish, it reports a
// message that can never be sent with an error marked with dove.Permanent.
// Middleware given to New does not wrap it; configure the consumer's instead.
func (p *Publisher) Handle(ctx context.Context, msg dove.Message) error {
	if err := p.handle(ctx, msg); err != nil {
		if _, ok := errors.AsType[*dropError](err); ok {
			return dove.Permanent(err)
		}
		return err
	}
	return nil
}

// Send sends m now and returns the Message-ID that the server names in its
// reply to the data, in angle brackets, or "" when it names none. Servers
// that replace the mail's own Message-ID, as Cloudflare Email Service does,
// name theirs there, which their logs and delivery events then use. id is
// what the ID of a message is to Publish: the same for each attempt at the
// same mail. Errors are those of Publish. Middleware given to New does not
// wrap it. Its log holds neither the subject nor the server's reply, which
// may quote the mail; a *textproto.Error in the error has the reply.
func (p *Publisher) Send(ctx context.Context, id string, m Mail) (string, error) {
	assigned, err := p.attempt(ctx, id, m)
	if err == nil {
		p.logSent(ctx, id, assigned)
	}
	return assigned, p.settle(ctx, id, err)
}

// dropError is the failure of a message that can never be sent.
type dropError struct {
	err   error
	stage string // empty for an unreadable message
	code  int
}

// Error leaves out the server's reply, which may quote the recipient.
func (e *dropError) Error() string {
	if e.stage == "" {
		return e.err.Error()
	}
	return fmt.Sprintf("smtp: %s refused with %d", e.stage, e.code)
}

func (e *dropError) Unwrap() error { return e.err }

// handle sends one message, returning a *dropError for a message that can
// never be sent. The server's reply, which may quote the recipient, is
// logged only at debug level.
func (p *Publisher) handle(ctx context.Context, msg dove.Message) error {
	var m Mail
	if err := json.Unmarshal(msg.Payload, &m); err != nil {
		return &dropError{err: fmt.Errorf("smtp: unreadable message: %w", err)}
	}
	assigned, err := p.attempt(ctx, msg.ID, m)
	if err == nil {
		p.logSent(ctx, msg.ID, assigned, slog.String("subject", m.Subject))
	}
	if dropped, ok := errors.AsType[*dropError](err); ok {
		if reply, ok := errors.AsType[*textproto.Error](err); ok {
			p.logger.DebugContext(ctx, "mail refused by the server", slog.String("id", msg.ID), slog.String("stage", dropped.stage),
				slog.Int("code", reply.Code), slog.String("reply", reply.Msg))
		}
	}
	return err
}

// attempt sends m once, as handle does, and returns the Message-ID that the
// server gave it.
func (p *Publisher) attempt(ctx context.Context, id string, m Mail) (string, error) {
	assigned, err := p.send(ctx, m, id)
	if failed, ok := errors.AsType[*stageError](err); ok {
		if reply, ok := failed.refusal(); ok {
			return "", &dropError{err: err, stage: failed.stage, code: reply.Code}
		}
	}
	return assigned, err
}

// logSent logs a mail that the server took.
func (p *Publisher) logSent(ctx context.Context, id, assigned string, attrs ...slog.Attr) {
	attrs = append([]slog.Attr{slog.String("id", id)}, attrs...)
	if assigned != "" {
		attrs = append(attrs, slog.String("message_id", assigned))
	}
	p.logger.LogAttrs(ctx, slog.LevelInfo, "mail sent", attrs...)
}

// deliverOne sends one message for Publish. It logs why a message can never
// be sent before failing it permanently. The recipient stays out of the log,
// and so does the server's reply, which may quote it, except at debug level:
// the message ID leads to it for whoever may read the outbox.
func (p *Publisher) deliverOne(ctx context.Context, msg dove.Message) error {
	return p.settle(ctx, msg.ID, p.handle(ctx, msg))
}

// settle logs err, the outcome of an attempt at the message id, when it can
// never be sent, and marks it permanent.
func (p *Publisher) settle(ctx context.Context, id string, err error) error {
	dropped, ok := errors.AsType[*dropError](err)
	switch {
	case !ok:
		return err
	case dropped.stage == "":
		p.logger.ErrorContext(ctx, "mail cannot be sent: unreadable message", slog.String("id", id), slog.Any("error", dropped.err))
	default:
		p.logger.WarnContext(ctx, "mail refused by the server", slog.String("id", id), slog.String("stage", dropped.stage), slog.Int("code", dropped.code))
	}
	return dove.Permanent(err)
}

// The stages of a delivery that a stageError names.
const (
	stageConnect  = "connect"
	stageGreeting = "greeting"
	stageEHLO     = "EHLO"
	stageStartTLS = "STARTTLS"
	stageAuth     = "AUTH"
	stageMail     = "MAIL FROM"
	stageRcpt     = "RCPT TO"
	stageData     = "DATA"
)

// stageError is a delivery failure with the stage it happened in, so that
// deliverOne can tell a refusal of the message from a failed session.
type stageError struct {
	stage string
	err   error
}

func (e *stageError) Error() string { return "smtp: " + e.stage + ": " + e.err.Error() }

func (e *stageError) Unwrap() error { return e.err }

// refusal returns the reply that refuses this message for good: a 5xx reply
// to RCPT TO or DATA, including the reply after the data. A 5xx reply at any
// earlier stage is about the session, not the message.
func (e *stageError) refusal() (*textproto.Error, bool) {
	reply, ok := errors.AsType[*textproto.Error](e.err)
	if !ok || reply.Code < 500 || (e.stage != stageRcpt && e.stage != stageData) {
		return nil, false
	}
	return reply, true
}

func (p *Publisher) send(ctx context.Context, m Mail, messageID string) (string, error) {
	to, err := mail.ParseAddress(m.To)
	if err != nil {
		return "", &stageError{stageRcpt, &textproto.Error{Code: 501, Msg: "invalid recipient"}}
	}
	ctx, cancel := context.WithTimeout(ctx, p.cfg.Timeout)
	defer cancel()
	conn, err := p.cfg.Dial(ctx, "tcp", p.cfg.Addr)
	if err != nil {
		return "", &stageError{stageConnect, err}
	}
	// Closing the connection interrupts a blocked read or write when ctx
	// ends, such as when a relay stops, before the deadline.
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	tlsConfig := &tls.Config{ServerName: p.host, MinVersion: tls.VersionTLS12}
	if p.cfg.Security == ImplicitTLS {
		conn = tls.Client(conn, tlsConfig)
	}
	c, err := netsmtp.NewClient(conn, p.host)
	if err != nil {
		conn.Close()
		return "", &stageError{stageGreeting, err}
	}
	defer c.Close()
	// Calling Hello makes a failed EHLO show as such rather than as the
	// failure of the command that follows.
	if err := c.Hello(p.localName); err != nil {
		return "", &stageError{stageEHLO, err}
	}
	if p.cfg.Security == StartTLS {
		if ok, _ := c.Extension("STARTTLS"); !ok {
			return "", errors.New("smtp: the server does not offer STARTTLS")
		}
		if err := c.StartTLS(tlsConfig); err != nil {
			return "", &stageError{stageStartTLS, err}
		}
	}
	if p.cfg.Username != "" {
		if err := c.Auth(netsmtp.PlainAuth("", p.cfg.Username, p.cfg.Password, p.host)); err != nil {
			return "", &stageError{stageAuth, err}
		}
	}
	if err := c.Mail(p.from.Address); err != nil {
		return "", &stageError{stageMail, err}
	}
	if err := c.Rcpt(to.Address); err != nil {
		return "", &stageError{stageRcpt, err}
	}
	reply, err := data(c.Text, p.compose(to, m, messageID))
	if err != nil {
		return "", &stageError{stageData, err}
	}
	// The server has accepted the message, so a failed QUIT must not send it
	// again.
	if err := c.Quit(); err != nil {
		p.logger.DebugContext(ctx, "QUIT failed after the mail was accepted", slog.Any("error", err))
	}
	return assigned(reply, to.Address), nil
}

// maxMessageID bounds the bytes of a Message-ID that a server names.
const maxMessageID = 255

// assignedID matches a Message-ID of printable ASCII.
var assignedID = regexp.MustCompile(`<[!-;=?A-~]+@[!-;=?A-~]+>`)

// assigned returns the Message-ID in a reply such as
// "2.0.0 Ok <jZTWt0pQO4p2LG7B@shop.example>", and nothing when the reply has
// none or one that is too long or not printable ASCII: callers store it. The
// address to, which a reply may name as well, is not one.
func assigned(reply, to string) string {
	for _, id := range assignedID.FindAllString(reply, -1) {
		if strings.EqualFold(id, "<"+to+">") {
			continue
		}
		if len(id) > maxMessageID {
			return ""
		}
		return id
	}
	return ""
}

// data sends body with DATA and returns the server's reply to it, which the
// Data method of net/smtp does not give.
func data(conn *textproto.Conn, body []byte) (string, error) {
	if err := conn.PrintfLine("DATA"); err != nil {
		return "", err
	}
	if _, _, err := conn.ReadResponse(354); err != nil {
		return "", err
	}
	w := conn.DotWriter()
	if _, err := w.Write(body); err != nil {
		return "", err
	}
	if err := w.Close(); err != nil {
		return "", err
	}
	_, reply, err := conn.ReadResponse(250)
	return reply, err
}

// compose writes a plain-text message, or a multipart/alternative one when
// m has HTML. Header values are encoded and the subject loses its line
// breaks, so no value can add a header.
func (p *Publisher) compose(to *mail.Address, m Mail, messageID string) []byte {
	var b bytes.Buffer
	id := sha256.Sum256([]byte(messageID))
	if messageID == "" {
		rand.Read(id[:])
	}
	subject := strings.Join(strings.Fields(m.Subject), " ")
	fmt.Fprintf(&b, "From: %s\r\n", p.from.String())
	fmt.Fprintf(&b, "To: %s\r\n", to.String())
	fmt.Fprintf(&b, "Subject: %s\r\n", mime.QEncoding.Encode("utf-8", subject))
	fmt.Fprintf(&b, "Date: %s\r\n", time.Now().Format(time.RFC1123Z))
	fmt.Fprintf(&b, "Message-ID: <%s@%s>\r\n", hex.EncodeToString(id[:16]), domainOf(p.from.Address))
	b.WriteString("MIME-Version: 1.0\r\n")
	if m.HTML == "" {
		writePart(&b, "text/plain", m.Text)
		return b.Bytes()
	}
	// The boundary derives from the message ID, and quoted-printable bodies
	// never contain "--=_" at a line start, so it cannot occur in a part.
	boundary := "=_" + hex.EncodeToString(id[16:])
	fmt.Fprintf(&b, "Content-Type: multipart/alternative; boundary=\"%s\"\r\n\r\n", boundary)
	for _, part := range [][2]string{{"text/plain", m.Text}, {"text/html", m.HTML}} {
		fmt.Fprintf(&b, "--%s\r\n", boundary)
		writePart(&b, part[0], part[1])
		b.WriteString("\r\n")
	}
	fmt.Fprintf(&b, "--%s--\r\n", boundary)
	return b.Bytes()
}

// writePart writes a part's headers and its body in quoted-printable.
func writePart(b *bytes.Buffer, contentType, body string) {
	fmt.Fprintf(b, "Content-Type: %s; charset=utf-8\r\n", contentType)
	b.WriteString("Content-Transfer-Encoding: quoted-printable\r\n\r\n")
	qp := quotedprintable.NewWriter(b)
	qp.Write([]byte(body)) // Writes line breaks as CRLF.
	qp.Close()
}

// domainOf returns the domain of address, or address when it has no '@'.
func domainOf(address string) string {
	if _, domain, ok := strings.CutLast(address, "@"); ok {
		return domain
	}
	return address
}
