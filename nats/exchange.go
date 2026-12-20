package nats

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/envelope"
	"github.com/luminyra/errs"
	natsgo "github.com/nats-io/nats.go"
)

// ExchangeConfig selects the core NATS connection and subjects of an Exchange.
type ExchangeConfig struct {
	// Conn is the application's NATS connection. The caller owns it.
	Conn *natsgo.Conn `json:"-"`
	// Prefix comes before the subject of each request, <prefix>.<subject>.
	// Every requester and responder must use the same one. Empty selects
	// dove.rpc. No stream should cover these subjects.
	Prefix string `json:"prefix" env:"NATS_RPC_PREFIX" default:"dove.rpc"`
	// Timeout bounds the round trip with which Answer confirms a
	// subscription. Zero selects five seconds.
	Timeout time.Duration `json:"timeout" env:"NATS_TIMEOUT" default:"5s"`
	// PendingMsgs limits the requests that each receiver buffers before it
	// drops, and the connection's SubChanLen, 65536 by default, also does.
	// Zero keeps the client default; a negative value removes the limit.
	PendingMsgs int `json:"pending_msgs" env:"NATS_RPC_PENDING_MSGS"`
	// PendingBytes limits the bytes that each receiver buffers before it
	// drops. Zero keeps the client default; a negative value removes the limit.
	PendingBytes int `json:"pending_bytes" env:"NATS_RPC_PENDING_BYTES"`
}

// Exchange is a dove.RequestBroker over core NATS request and reply: a
// request to subject goes to <prefix>.<subject> with a reply subject under
// the connection's shared response inbox, and the first reply wins.
// Responders that share a group form a NATS queue group. The server's
// no-responders status fails a request at once with dove.ErrNoResponders.
type Exchange struct{ d *Direct }

var _ dove.RequestBroker = (*Exchange)(nil)

// NewExchange checks the configuration and returns an Exchange on its connection.
func NewExchange(cfg ExchangeConfig) (*Exchange, error) {
	if cfg.Conn == nil {
		return nil, errors.New("dove/nats: missing connection")
	}
	return newExchange(natsConn{cfg.Conn}, cfg)
}

func newExchange(conn directConn, cfg ExchangeConfig) (*Exchange, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = "dove.rpc"
	}
	d, err := newDirect(conn, DirectConfig{Prefix: cfg.Prefix, Timeout: cfg.Timeout, PendingMsgs: cfg.PendingMsgs, PendingBytes: cfg.PendingBytes})
	if err != nil {
		return nil, errors.New("dove/nats: invalid exchange configuration")
	}
	return &Exchange{d: d}, nil
}

// System returns "nats", the OpenTelemetry messaging.system of NATS.
func (x *Exchange) System() string { return "nats" }

// Request sends req to the subject that its Topic names and waits within
// ctx for the first reply. A request larger than the server accepts fails
// with dove.ErrTooLarge, marked with dove.Permanent, as does one with a
// header key the client cannot encode. It refuses a future
// DeliverAt with dove.ErrUnsupported.
func (x *Exchange) Request(ctx context.Context, req dove.Message) (dove.Message, error) {
	x.d.mu.Lock()
	closed := x.d.closed
	x.d.mu.Unlock()
	if closed {
		return dove.Message{}, io.ErrClosedPipe
	}
	subject, err := x.d.subject(req.Topic)
	if err != nil {
		return dove.Message{}, err
	}
	if req.DeliverAt.After(time.Now()) {
		return dove.Message{}, unavailable("delay")
	}
	req.ID, req.Time = envelope.Stamp(req.ID, req.Time)
	raw, err := x.d.conn.request(ctx, encode(req, subject))
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return dove.Message{}, ctx.Err()
	case errors.Is(err, natsgo.ErrNoResponders):
		return dove.Message{}, errs.Wrap(dove.ErrNoResponders, "dove/nats: request "+subject)
	case errors.Is(err, natsgo.ErrMaxPayload):
		return dove.Message{}, tooLarge("request", err)
	default:
		return dove.Message{}, badHeader("request", err)
	}
	reply := decode(raw.Header, raw.Data)
	if reply.Topic == "" {
		reply.Topic = req.Topic
	}
	if err := dove.ReplyError(reply); err != nil {
		return dove.Message{}, err
	}
	return reply, nil
}

// Answer subscribes to the subject of requests, in the queue group named
// group when it is not empty, and returns once the server has confirmed the
// subscription, so that later requests reach it.
func (x *Exchange) Answer(subject, group string) (dove.CallReceiver, error) {
	r, err := x.d.listen(subject, group)
	if err != nil {
		return nil, err
	}
	return &callReceiver{r}, nil
}

// Close closes every receiver and refuses further use. It leaves the
// connection open, so requests already waiting end with their context.
func (x *Exchange) Close() error { return x.d.Close() }

// callReceiver reads the requests of one subscription.
type callReceiver struct{ *receiver }

// Receive returns the next request, reporting drops and failures as
// receiver.Receive does.
func (c *callReceiver) Receive(ctx context.Context) (dove.Call, error) {
	m, raw, err := c.next(ctx)
	if err != nil {
		return nil, err
	}
	return &call{conn: c.d.conn, to: raw.Reply, msg: m}, nil
}

// call is a request waiting for its reply on the subject to.
type call struct {
	conn directConn
	to   string
	msg  dove.Message
}

func (c *call) Message() dove.Message { return c.msg }

// Reply publishes reply to the requester's reply subject without waiting
// for the server. A request that was published rather than sent with
// Request has no reply subject, and its reply is discarded.
func (c *call) Reply(_ context.Context, reply dove.Message) error {
	if c.to == "" {
		return nil
	}
	reply.ID, reply.Time = envelope.Stamp(reply.ID, reply.Time)
	err := c.conn.PublishMsg(encode(reply, c.to))
	if errors.Is(err, natsgo.ErrMaxPayload) {
		return tooLarge("reply", err)
	}
	return badHeader("reply", err)
}

// tooLarge marks a message the server refused for its size, matching both
// dove.ErrTooLarge and the client's error.
func tooLarge(what string, err error) error {
	return dove.Permanent(errs.Wrap(fmt.Errorf("%w: %w", dove.ErrTooLarge, err), "dove/nats: "+what))
}

// badHeader marks a header key the client refuses to encode with
// dove.Permanent, as every retry of the message fails the same way. It
// returns other errors unchanged.
func badHeader(what string, err error) error {
	if errors.Is(err, natsgo.ErrBadHeaderMsg) {
		return dove.Permanent(errs.Wrap(err, "dove/nats: "+what+" header"))
	}
	return err
}
