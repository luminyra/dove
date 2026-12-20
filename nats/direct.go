package nats

import (
	"context"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/envelope"
	natsgo "github.com/nats-io/nats.go"
)

// DirectConfig selects the core NATS connection and subjects of a Direct.
type DirectConfig struct {
	// Conn is the application's NATS connection. The caller owns it.
	Conn *natsgo.Conn `json:"-"`
	// Prefix comes before the inbox in each subject, <prefix>.<inbox>.
	// Every publisher and receiver must use the same one. Empty selects
	// dove.direct. No stream should cover these subjects.
	Prefix string `json:"prefix" env:"NATS_DIRECT_PREFIX" default:"dove.direct"`
	// Timeout bounds the round trip with which Listen confirms a
	// subscription. Zero selects five seconds.
	Timeout time.Duration `json:"timeout" env:"NATS_TIMEOUT" default:"5s"`
	// PendingMsgs limits the messages that each receiver buffers before it
	// drops, and the connection's SubChanLen, 65536 by default, also does.
	// Zero keeps the client default; a negative value removes the limit.
	PendingMsgs int `json:"pending_msgs" env:"NATS_DIRECT_PENDING_MSGS"`
	// PendingBytes limits the bytes that each receiver buffers before it
	// drops. Zero keeps the client default; a negative value removes the limit.
	PendingBytes int `json:"pending_bytes" env:"NATS_DIRECT_PENDING_BYTES"`
}

// directConn is the part of a core NATS connection that Direct uses.
type directConn interface {
	PublishMsg(*natsgo.Msg) error
	FlushTimeout(time.Duration) error
	subscribe(subject, queue string) (directSub, error)
	request(ctx context.Context, msg *natsgo.Msg) (*natsgo.Msg, error)
}

// directSub is the part of a synchronous subscription that a receiver uses.
type directSub interface {
	NextMsgWithContext(context.Context) (*natsgo.Msg, error)
	Dropped() (int, error)
	SetPendingLimits(msgs, bytes int) error
	Drain() error
	Unsubscribe() error
}

type natsConn struct{ *natsgo.Conn }

func (c natsConn) request(ctx context.Context, msg *natsgo.Msg) (*natsgo.Msg, error) {
	return c.RequestMsgWithContext(ctx, msg)
}

func (c natsConn) subscribe(subject, queue string) (directSub, error) {
	sub, err := c.QueueSubscribeSync(subject, queue)
	if err != nil {
		return nil, err
	}
	return sub, nil
}

// Direct is a dove.DirectBroker over core NATS publish and subscribe: a
// message to inbox goes to the subject <prefix>.<inbox> and reaches whoever
// subscribes at that moment, without JetStream. Delivery is at most once.
// Messages from one connection reach a receiver in publication order.
type Direct struct {
	conn      directConn
	cfg       DirectConfig
	mu        sync.Mutex
	closed    bool
	receivers map[*receiver]struct{}
}

var _ dove.DirectBroker = (*Direct)(nil)

// NewDirect checks the configuration and returns a Direct on its connection.
func NewDirect(cfg DirectConfig) (*Direct, error) {
	if cfg.Conn == nil {
		return nil, errors.New("dove/nats: missing connection")
	}
	return newDirect(natsConn{cfg.Conn}, cfg)
}

func newDirect(conn directConn, cfg DirectConfig) (*Direct, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = "dove.direct"
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	if !validSubject(cfg.Prefix) || cfg.Timeout < 0 {
		return nil, errors.New("dove/nats: invalid direct configuration")
	}
	return &Direct{conn: conn, cfg: cfg, receivers: make(map[*receiver]struct{})}, nil
}

// System returns "nats", the OpenTelemetry messaging.system of NATS.
func (d *Direct) System() string { return "nats" }

func (d *Direct) subject(inbox string) (string, error) {
	if !validSubject(inbox) {
		return "", errors.New("dove/nats: invalid inbox")
	}
	return d.cfg.Prefix + "." + inbox, nil
}

// Publish hands each message to the connection, which sends it to the
// subject of its inbox, and returns without waiting for the server. It checks
// the whole batch first and refuses a future DeliverAt with dove.ErrUnsupported.
// A message larger than the server accepts, or with a header key the client
// cannot encode, fails with dove.Permanent; the messages before it are sent.
func (d *Direct) Publish(ctx context.Context, msgs ...dove.Message) error {
	d.mu.Lock()
	closed := d.closed
	d.mu.Unlock()
	if closed {
		return io.ErrClosedPipe
	}
	now := time.Now()
	raw, err := coll.TryMap(msgs, func(m dove.Message) (*natsgo.Msg, error) {
		subject, err := d.subject(m.Topic)
		if err != nil {
			return nil, err
		}
		if m.DeliverAt.After(now) {
			return nil, unavailable("delay")
		}
		m.ID, m.Time = envelope.Stamp(m.ID, m.Time)
		return encode(m, subject), nil
	})
	if err != nil {
		return err
	}
	for _, msg := range raw {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := d.conn.PublishMsg(msg); err != nil {
			if errors.Is(err, natsgo.ErrMaxPayload) {
				return dove.Permanent(err)
			}
			return badHeader("message", err)
		}
	}
	return nil
}

// Listen subscribes to the subject of inbox, in the queue group named group
// when it is not empty, and returns once the server has confirmed the
// subscription, so that later publications reach it.
func (d *Direct) Listen(inbox, group string) (dove.Receiver, error) {
	r, err := d.listen(inbox, group)
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (d *Direct) listen(inbox, group string) (*receiver, error) {
	subject, err := d.subject(inbox)
	if err != nil {
		return nil, err
	}
	if strings.ContainsAny(group, " \t\r\n") {
		return nil, errors.New("dove/nats: invalid group")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, io.ErrClosedPipe
	}
	sub, err := d.conn.subscribe(subject, group)
	if err != nil {
		return nil, err
	}
	if d.cfg.PendingMsgs != 0 || d.cfg.PendingBytes != 0 {
		msgs, bytes := d.cfg.PendingMsgs, d.cfg.PendingBytes
		if msgs == 0 {
			msgs = natsgo.DefaultSubPendingMsgsLimit
		}
		if bytes == 0 {
			bytes = natsgo.DefaultSubPendingBytesLimit
		}
		if err := sub.SetPendingLimits(msgs, bytes); err != nil {
			return nil, errors.Join(err, sub.Unsubscribe())
		}
	}
	if err := d.conn.FlushTimeout(d.cfg.Timeout); err != nil {
		return nil, errors.Join(err, sub.Unsubscribe())
	}
	r := &receiver{d: d, sub: sub, info: dove.SourceInfo{System: "nats", Topic: inbox, Group: group}}
	d.receivers[r] = struct{}{}
	return r, nil
}

// Close closes every receiver and refuses further use. It leaves the connection open.
func (d *Direct) Close() error {
	d.mu.Lock()
	d.closed = true
	receivers := slices.Collect(maps.Keys(d.receivers))
	d.mu.Unlock()
	var failures []error
	for _, r := range receivers {
		if err := r.Close(); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// receiver reads one synchronous subscription.
type receiver struct {
	d        *Direct
	sub      directSub
	info     dove.SourceInfo
	closed   atomic.Bool
	mu       sync.Mutex
	reported int // drops already reported, guarded by mu
}

// drops returns the messages that the client dropped since the last call.
func (r *receiver) drops() int {
	n, err := r.sub.Dropped()
	if err != nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delta := n - r.reported
	r.reported = n
	return delta
}

// Receive returns the next message. It reports the messages that the client
// dropped for a full buffer first, matching dove.ErrDropped. A closed
// connection fails with dove.Permanent; a closed or drained receiver
// reports io.ErrClosedPipe.
func (r *receiver) Receive(ctx context.Context) (dove.Message, error) {
	m, _, err := r.next(ctx)
	return m, err
}

// next returns the next message and the raw one it came from.
func (r *receiver) next(ctx context.Context) (dove.Message, *natsgo.Msg, error) {
	for {
		if r.closed.Load() {
			return dove.Message{}, nil, io.ErrClosedPipe
		}
		if n := r.drops(); n > 0 {
			return dove.Message{}, nil, dove.Dropped(n)
		}
		msg, err := r.sub.NextMsgWithContext(ctx)
		switch {
		case err == nil:
			m := decode(msg.Header, msg.Data)
			if m.Topic == "" {
				m.Topic = strings.TrimPrefix(msg.Subject, r.d.cfg.Prefix+".")
			}
			return m, msg, nil
		case errors.Is(err, natsgo.ErrSlowConsumer):
			continue // The client dropped messages; report them.
		case r.closed.Load() || errors.Is(err, natsgo.ErrBadSubscription):
			return dove.Message{}, nil, io.ErrClosedPipe
		case errors.Is(err, natsgo.ErrConnectionClosed) || errors.Is(err, natsgo.ErrPermissionViolation):
			return dove.Message{}, nil, dove.Permanent(err)
		default:
			return dove.Message{}, nil, err
		}
	}
}

// Describe returns the receiver's system, inbox and group.
func (r *receiver) Describe() dove.SourceInfo { return r.info }

// As stores the subscription in a **natsgo.Subscription.
func (r *receiver) As(target any) bool {
	p, ok := target.(**natsgo.Subscription)
	if !ok || p == nil {
		return false
	}
	sub, ok := r.sub.(*natsgo.Subscription)
	if ok {
		*p = sub
	}
	return ok
}

// Drain unsubscribes and lets Receive return the messages the client
// already holds, then io.ErrClosedPipe.
func (r *receiver) Drain() error {
	if r.closed.Load() {
		return nil
	}
	return quiet(r.sub.Drain())
}

// Close unsubscribes, discarding buffered messages, and unblocks Receive.
func (r *receiver) Close() error {
	if r.closed.Swap(true) {
		return nil
	}
	r.d.mu.Lock()
	delete(r.d.receivers, r)
	r.d.mu.Unlock()
	return quiet(r.sub.Unsubscribe())
}

// quiet ignores the errors of a subscription that is already gone.
func quiet(err error) error {
	if errors.Is(err, natsgo.ErrBadSubscription) || errors.Is(err, natsgo.ErrConnectionClosed) {
		return nil
	}
	return err
}
