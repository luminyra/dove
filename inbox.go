package dove

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/errs"
)

// Receiver supplies the direct messages addressed to one inbox, at most once:
// a message published while no receiver listens, or that arrives while the
// receiver's buffer is full, is lost. See DirectBroker.
//
// Once a Receiver is closed, by its Close method or by closing its
// DirectBroker, every Receive, including one blocked when it closed, returns
// an error matching io.ErrClosedPipe.
type Receiver interface {
	// Receive waits for the next message. An error matching ErrDropped
	// reports messages that the receiver discarded since the previous call
	// because it fell behind; the next call continues with the messages it kept.
	Receive(ctx context.Context) (Message, error)
	// Describe returns the receiver's messaging system, inbox, as the
	// Topic, and group.
	Describe() SourceInfo
	// As stores a native handle in target.
	As(target any) bool
	// Drain stops new messages from arriving. Receive returns those already
	// buffered and then an error matching io.ErrClosedPipe.
	Drain() error
	// Close discards buffered messages and unblocks Receive.
	Close() error
}

// DirectBroker sends messages straight to the receivers listening on an
// inbox, such as the node that holds a user's connection, without storing
// them. Each message's Topic names its inbox. Delivery is at most once:
// nothing is retried or acknowledged, so a message is lost when no receiver
// listens, when the receiver falls behind, or when the connection drops.
// Messages from one publisher reach one receiver in publication order, as
// long as they travel over one connection; messages from different
// publishers have no order. Use a Broker when a message must not be lost.
type DirectBroker interface {
	// Publish sends each message to the receivers of its inbox and returns
	// once they are handed to the transport, without waiting for delivery.
	// A message without receivers is discarded without an error.
	Publisher
	// Listen opens a receiver for inbox. Receivers with an empty group each
	// get every message; receivers that share a group get one copy between them.
	Listen(inbox, group string) (Receiver, error)
	// Close closes every receiver and refuses further use.
	Close() error
}

// DropCount is the number of messages that an ErrDropped error reports.
const DropCount errs.Key[int] = "dropped"

// ErrDropped identifies messages that a Receiver discarded because it fell
// behind. It carries the code DOVE_DROPPED and, as a sentinel, no stack trace.
var ErrDropped = errs.Sentinel("dove: messages dropped", errs.Code.Attr("DOVE_DROPPED"))

// Dropped returns an error matching ErrDropped that reports n discarded
// messages through DropCount, for a Receiver to return.
func Dropped(n int) error {
	return errs.Wrap(ErrDropped, fmt.Sprintf("dove: %d messages dropped", n), DropCount.Attr(n))
}

// InboxConfig controls the handlers of an Inbox.
type InboxConfig struct {
	// Concurrency limits simultaneous handlers. Zero selects one, which
	// keeps the order in which the receiver supplies messages.
	Concurrency int
	// HandlerTimeout bounds the context passed to each handler. Zero selects 30s.
	HandlerTimeout time.Duration
	// Ordering selects the ordering guarantee. OrderByKey handles the
	// messages of one key one at a time, in order, while Concurrency lanes
	// run in parallel.
	Ordering Ordering
	// Middleware wraps the handler, with the first entry outermost.
	Middleware []Middleware
	// OnDrop, when set, receives the number of messages that the receiver
	// discarded, such as to count them in a metric. Drops are also logged.
	OnDrop func(ctx context.Context, n int)
	// Logger receives failures and drops. Nil uses slog.Default.
	Logger *slog.Logger
}

// Inbox runs a handler for each message of a Receiver and implements the srv
// Endpoint method set. A message is handled once: a handler error or panic
// is logged and the message is gone. Handlers that are busy hold back
// Receive, so a receiver that falls behind drops messages, which the inbox
// logs and reports to OnDrop.
//
// Shutdown drains the receiver: it stops new messages, handles those already
// received and waits for running handlers. Close cancels running handlers
// and closes the receiver without waiting; Wait does.
type Inbox struct {
	src     *inboxSource
	c       *Consumer
	mu      sync.Mutex
	started bool
}

// NewInbox constructs a single-use inbox. Start validates the configuration.
func NewInbox(r Receiver, h Handler, cfg InboxConfig) *Inbox {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	src := &inboxSource{r: r, cfg: cfg, drained: make(chan struct{})}
	if r != nil {
		src.info = r.Describe()
	}
	var source Source
	if r != nil {
		source = src
	}
	middleware := slices.Concat([]Middleware{src.contain}, cfg.Middleware)
	if h == nil {
		middleware = cfg.Middleware // Let Start refuse the missing handler.
	}
	c := NewConsumer(source, h, ConsumerConfig{
		Concurrency: cfg.Concurrency, HandlerTimeout: cfg.HandlerTimeout, MaxAttempts: 1,
		Ordering: cfg.Ordering, Middleware: middleware, Logger: cfg.Logger,
	})
	return &Inbox{src: src, c: c}
}

// Start starts receiving and returns after validation.
func (i *Inbox) Start(ctx context.Context) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if err := i.c.Start(ctx); err != nil {
		return err
	}
	i.started = true
	return nil
}

// Wait waits for termination and returns the fatal receiver error, if any.
func (i *Inbox) Wait() error { return i.c.Wait() }

// Shutdown drains the receiver and waits, within ctx, for the messages it
// had buffered and for running handlers.
func (i *Inbox) Shutdown(ctx context.Context) error {
	i.mu.Lock()
	drain := i.started && i.src.draining.CompareAndSwap(false, true)
	i.mu.Unlock()
	if drain {
		if err := i.src.r.Drain(); err != nil {
			i.src.cfg.Logger.WarnContext(ctx, "inbox drain failed", "inbox", i.src.info.Topic, "group", i.src.info.Group, "err", err)
		} else {
			select {
			case <-i.src.drained:
			case <-i.c.done:
			case <-ctx.Done():
			}
		}
	}
	return i.c.Shutdown(ctx)
}

// Close cancels running handlers and closes the receiver immediately.
func (i *Inbox) Close() error { return i.c.Close() }

// inboxSource adapts a Receiver to a Consumer, whose deliveries need no settlement.
type inboxSource struct {
	r         Receiver
	cfg       InboxConfig
	info      SourceInfo
	draining  atomic.Bool
	drained   chan struct{}
	drainOnce sync.Once
}

func (s *inboxSource) Fetch(ctx context.Context, _ int) ([]Delivery, error) {
	for {
		msg, err := s.r.Receive(ctx)
		if err == nil {
			return []Delivery{inboxDelivery{msg}}, nil
		}
		if n, ok := DropCount.From(err); ok && errors.Is(err, ErrDropped) {
			s.cfg.Logger.WarnContext(ctx, "messages dropped", "inbox", s.info.Topic, "group", s.info.Group, "dropped", n)
			if s.cfg.OnDrop != nil {
				s.cfg.OnDrop(ctx, n)
			}
			continue
		}
		if errors.Is(err, io.ErrClosedPipe) && s.draining.Load() {
			// Drained: stay idle until Shutdown stops the consumer cleanly.
			s.drainOnce.Do(func() { close(s.drained) })
			<-ctx.Done()
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
}

// contain logs a failed handler, whose message is not redelivered, so that
// outer middleware still sees the failure and the consumer settles nothing.
func (s *inboxSource) contain(next Handler) Handler {
	return func(ctx context.Context, msg Message) error {
		var err error
		if recovered := errs.Recover(func() { err = next(ctx, msg) }); recovered != nil {
			err = recovered
		}
		if err != nil {
			s.cfg.Logger.ErrorContext(ctx, "direct message failed", "inbox", msg.Topic, "message_id", msg.ID,
				"group", s.info.Group, "err", err)
		}
		return nil
	}
}

func (s *inboxSource) Describe() SourceInfo { return s.info }
func (s *inboxSource) KeyOrdered() bool     { return true }
func (s *inboxSource) As(target any) bool   { return s.r.As(target) }
func (s *inboxSource) Close() error         { return s.r.Close() }

type inboxDelivery struct{ msg Message }

func (d inboxDelivery) Message() Message                          { return d.msg }
func (d inboxDelivery) Attempt() int                              { return 1 }
func (d inboxDelivery) Ack(context.Context) error                 { return nil }
func (d inboxDelivery) Nack(context.Context, time.Duration) error { return nil }
func (d inboxDelivery) As(any) bool                               { return false }
