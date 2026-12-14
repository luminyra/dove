package dove

import (
	"context"
	"errors"
	"io"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/luminyra/dove/internal/envelope"
	"github.com/luminyra/errs"
)

// ExchangeConfig controls an in-process RequestBroker.
type ExchangeConfig struct {
	// Pending bounds the requests that each receiver buffers. A request
	// that finds the buffer full is dropped. Zero selects 1024.
	Pending int
	// MaxPayload bounds the size of a request or reply, its payload and
	// headers. Zero selects 1 MiB, the NATS default.
	MaxPayload int
}

// Exchange is an in-process RequestBroker for tests and single-process
// applications. Its receivers are those of a Direct: a full buffer drops
// requests and reports them from the next Receive, and groups take turns.
type Exchange struct {
	d       *Direct
	max     int
	mu      sync.Mutex
	next    uint64
	waiting map[string]chan Message // closed by Close
	closed  bool
}

var _ RequestBroker = (*Exchange)(nil)

// replyToHeader carries the token of an in-process request's waiting requester.
const replyToHeader = "dove-reply-to"

// NewExchange creates an in-process RequestBroker.
func NewExchange(cfg ExchangeConfig) *Exchange {
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = 1 << 20
	}
	return &Exchange{
		d: NewDirect(DirectConfig{Pending: cfg.Pending}), max: cfg.MaxPayload,
		waiting: make(map[string]chan Message),
	}
}

// System returns "memory", the messaging system of in-process brokers.
func (x *Exchange) System() string { return "memory" }

func (x *Exchange) tooLarge(m Message, what string) error {
	size := len(m.Payload)
	for k, v := range m.Headers {
		size += len(k) + len(v)
	}
	if size > x.max {
		return Permanent(errs.Wrap(ErrTooLarge, "dove: "+what+" too large"))
	}
	return nil
}

// Request sends req to the receivers of its subject and waits for the first
// reply within ctx. It refuses a future DeliverAt with ErrUnsupported.
func (x *Exchange) Request(ctx context.Context, req Message) (Message, error) {
	if req.Topic == "" {
		return Message{}, errors.New("dove: empty topic")
	}
	if req.DeliverAt.After(time.Now()) {
		return Message{}, unsupported("delay")
	}
	if err := x.tooLarge(req, "request"); err != nil {
		return Message{}, err
	}
	if err := ctx.Err(); err != nil {
		return Message{}, err
	}
	req.ID, req.Time = envelope.Stamp(req.ID, req.Time)
	ch := make(chan Message, 1)
	x.mu.Lock()
	if x.closed {
		x.mu.Unlock()
		return Message{}, io.ErrClosedPipe
	}
	x.next++
	token := strconv.FormatUint(x.next, 10)
	x.waiting[token] = ch
	x.mu.Unlock()
	defer func() {
		x.mu.Lock()
		delete(x.waiting, token)
		x.mu.Unlock()
	}()
	req.Headers = maps.Clone(req.Headers)
	if req.Headers == nil {
		req.Headers = make(map[string]string, 1)
	}
	req.Headers[replyToHeader] = token
	x.d.mu.Lock()
	n := x.d.route(req) // A closed Direct has no receivers left.
	x.d.mu.Unlock()
	if n == 0 {
		return Message{}, errs.Wrap(ErrNoResponders, "dove: request "+req.Topic)
	}
	select {
	case reply, ok := <-ch:
		if !ok {
			return Message{}, io.ErrClosedPipe
		}
		if err := ReplyError(reply); err != nil {
			return Message{}, err
		}
		return reply, nil
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}
}

// Answer opens a receiver for subject. A receiver gets only the requests
// sent after Answer returns.
func (x *Exchange) Answer(subject, group string) (CallReceiver, error) {
	r, err := x.d.Listen(subject, group)
	if err != nil {
		return nil, err
	}
	return &callReceiver{x: x, r: r}, nil
}

// Close closes every receiver, fails waiting requests with io.ErrClosedPipe
// and refuses further requests and receivers.
func (x *Exchange) Close() error {
	x.mu.Lock()
	x.closed = true
	for token, ch := range x.waiting {
		close(ch)
		delete(x.waiting, token)
	}
	x.mu.Unlock()
	return x.d.Close()
}

// callReceiver turns the messages of a direct receiver into calls.
type callReceiver struct {
	x *Exchange
	r Receiver
}

func (c *callReceiver) Receive(ctx context.Context) (Call, error) {
	msg, err := c.r.Receive(ctx)
	if err != nil {
		return nil, err
	}
	token := msg.Headers[replyToHeader]
	delete(msg.Headers, replyToHeader) // The receiver's own copy.
	return &memoryCall{x: c.x, token: token, msg: msg}, nil
}

func (c *callReceiver) Describe() SourceInfo { return c.r.Describe() }
func (c *callReceiver) Drain() error         { return c.r.Drain() }
func (c *callReceiver) Close() error         { return c.r.Close() }

// As exposes the parent broker through a **Exchange.
func (c *callReceiver) As(target any) bool {
	if p, ok := target.(**Exchange); ok && p != nil {
		*p = c.x
		return true
	}
	return false
}

type memoryCall struct {
	x     *Exchange
	token string
	msg   Message
}

func (c *memoryCall) Message() Message { return c.msg }

// Reply hands a snapshot of reply to the requester if it is still waiting
// and no other responder has replied.
func (c *memoryCall) Reply(_ context.Context, reply Message) error {
	if err := c.x.tooLarge(reply, "reply"); err != nil {
		return err
	}
	reply = cloneMessage(reply)
	reply.ID, reply.Time = envelope.Stamp(reply.ID, reply.Time)
	c.x.mu.Lock()
	defer c.x.mu.Unlock()
	select {
	case c.x.waiting[c.token] <- reply:
	default: // Answered already, or the requester stopped waiting.
	}
	return nil
}
