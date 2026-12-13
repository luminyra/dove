package dove

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

// Message carries one event and its propagation headers.
type Message struct {
	// ID identifies the event across redeliveries. Publish generates a UUIDv7 when empty.
	ID string
	// Topic is the destination of the event.
	Topic string
	// Key selects a partition or ordering group.
	Key string
	// Payload contains the application-defined event body.
	Payload []byte
	// Headers carries application metadata, including trace propagation.
	Headers map[string]string
	// Time is the publication time. Publish sets it when zero.
	Time time.Time
	// DeliverAt delays delivery until this instant. Zero or past times are due immediately.
	DeliverAt time.Time
}

// Publisher sends one or more messages.
type Publisher interface {
	// Publish may send a prefix of msgs before reporting failure. A failure
	// that no retry can clear, such as a message that the destination refuses
	// for good, should be marked with Permanent or match ErrUnsupported, so
	// that callers such as an outbox relay make it a dead letter rather than
	// try again.
	Publish(ctx context.Context, msgs ...Message) error
}

// SystemPublisher is a Publisher that reports its messaging system, the
// OpenTelemetry messaging.system value, such as "nats". A decorator of a
// Publisher, such as one that traces it, should implement it by returning
// PublisherSystem of the publisher it wraps.
type SystemPublisher interface {
	Publisher
	// System returns the messaging system, or "" when it is unknown.
	System() string
}

// PublisherSystem returns the messaging system that p reports through
// SystemPublisher, or "" when it reports none.
func PublisherSystem(p Publisher) string {
	if s, ok := p.(SystemPublisher); ok {
		return s.System()
	}
	return ""
}

// Broker publishes messages and opens group subscriptions.
type Broker interface {
	Publisher
	// Subscribe opens a topic subscription shared by replicas of group.
	Subscribe(topic, group string) (Source, error)
	// As stores a native handle or the configured []Capability in target.
	As(target any) bool
	// Close releases the broker and unblocks its subscriptions.
	Close() error
}

// Source represents a subscription to one topic by a consumer group.
//
// Once a Source is closed, by its Close method or by closing its Broker,
// every Fetch, including one blocked when it closed, must return an error
// matching io.ErrClosedPipe. A Consumer retries every other Fetch error
// except those marked with Permanent or matching ErrUnsupported, so a source
// that reports its closing otherwise keeps a Consumer retrying until the
// Consumer itself is shut down. dovetest.Run checks this.
type Source interface {
	// Fetch waits for at least one delivery and returns at most max. max must be positive.
	// A Consumer retries a failed Fetch unless the error is marked with
	// Permanent, matches ErrUnsupported, or matches io.ErrClosedPipe.
	Fetch(ctx context.Context, max int) ([]Delivery, error)
	// As stores a native handle in target.
	As(target any) bool
	// Close releases subscription resources and unblocks Fetch, which then
	// returns an error matching io.ErrClosedPipe.
	Close() error
}

// Delivery controls acknowledgement of one fetched message.
type Delivery interface {
	// Message returns the delivered event.
	Message() Message
	// Attempt is the delivery count, starting at one.
	Attempt() int
	// Ack confirms successful processing.
	Ack(ctx context.Context) error
	// Nack schedules redelivery after delay and increments the delivery count.
	Nack(ctx context.Context, delay time.Duration) error
	// As stores the delivery's native representation in target.
	As(target any) bool
}

// RejectableDelivery can redeliver policy rejections without exhausting the
// dead-letter budget. Rejection counts belong to the subscription group.
type RejectableDelivery interface {
	Delivery
	// Rejected reports the number of previous rejections for this delivery.
	Rejected() int
	// Reject schedules redelivery after delay, incrementing Attempt and Rejected.
	// Message headers on redelivery exclude the backend's rejection bookkeeping.
	Reject(ctx context.Context, delay time.Duration) error
}

// RevocableDelivery is a delivery that its broker can withdraw before it is
// settled, such as when the replica loses the partition lease that the
// delivery depends on. A Consumer cancels the handler's context when Revoked
// is closed and, once the handler has returned, calls Abandon instead of Ack
// or Nack, since another replica may already own the message. A wrapper of
// a Delivery should implement RevocableDelivery when the wrapped one does.
type RevocableDelivery interface {
	Delivery
	// Revoked returns a channel that is closed when the broker withdraws the
	// delivery, or nil when it never will.
	Revoked() <-chan struct{}
	// Abandon drops the local state of a withdrawn delivery without settling it.
	Abandon(ctx context.Context) error
}

// SourceInfo identifies the subscription that supplies deliveries.
type SourceInfo struct {
	// System is the backend's OpenTelemetry messaging.system value.
	System string
	// Topic is the subscribed destination.
	Topic string
	// Group is the subscription's consumer group.
	Group string
}

// DescribedSource reports its subscription to consumers.
type DescribedSource interface {
	Source
	// Describe returns the subscription's backend, topic and consumer group.
	Describe() SourceInfo
}

// Handler processes a delivery. Handlers should make side effects idempotent.
type Handler func(context.Context, Message) error

// Middleware wraps a single-message handler.
type Middleware func(Handler) Handler

// Permanent marks err for immediate dead-letter processing. A nil error stays nil.
// Returned by Source.Fetch, it marks a failure that stops a Consumer.
func Permanent(err error) error { return resil.Stop(err) }

// AtomicPublisher makes a batch visible as a single operation.
type AtomicPublisher interface {
	// PublishAtomic publishes the entire batch or leaves every message unpublished.
	PublishAtomic(ctx context.Context, msgs ...Message) error
}

// KeyOrderedSource routes each key to one replica in publication order.
type KeyOrderedSource interface {
	Source
	// KeyOrdered reports whether this subscription supports ordered processing.
	KeyOrdered() bool
}

// Capability identifies an optional broker operation.
type Capability int

const (
	// CapDelay schedules messages by DeliverAt.
	CapDelay Capability = iota + 1
	// CapAtomic publishes a batch atomically.
	CapAtomic
	// CapKeyOrder supplies key-ordered subscriptions.
	CapKeyOrder
	// CapPublishDedup deduplicates independent publishes by message ID.
	CapPublishDedup
)

// Supports reports whether the broker's current configuration provides c.
func Supports(b Broker, c Capability) bool {
	var caps []Capability
	return b != nil && b.As(&caps) && slices.Contains(caps, c)
}

// Feature identifies an unavailable operation on an ErrUnsupported error.
const Feature errs.Key[string] = "feature"

// ErrUnsupported identifies unavailable broker features and matches errors.ErrUnsupported.
// It carries the code DOVE_UNSUPPORTED and, as a sentinel, no stack trace.
var ErrUnsupported error = fmt.Errorf("%w: %w", errs.Sentinel("dove", errs.Code.Attr("DOVE_UNSUPPORTED")), errors.ErrUnsupported)

func unsupported(feature string) error {
	return errs.Wrap(ErrUnsupported, "dove: "+feature, Feature.Attr(feature))
}

// HandlerInfo identifies the subscription and delivery being handled.
type HandlerInfo struct {
	// System is the OpenTelemetry messaging.system value, when the source provides it.
	System string
	// Topic is the subscribed destination.
	Topic string
	// Group is the consumer group, when the source provides it.
	Group string
	// MessageID identifies a single delivery. It is empty for batches.
	MessageID string
	// Attempt is the one-based processing attempt. It is zero for batches.
	Attempt int
}

type handlerInfoKey struct{}

// FromContext returns the delivery information supplied by a Consumer to its handler.
func FromContext(ctx context.Context) (info HandlerInfo, ok bool) {
	info, ok = ctx.Value(handlerInfoKey{}).(HandlerInfo)
	return info, ok
}

// LogAttrs returns delivery attributes from a handler context, including
// messaging.system when available. It returns nil outside a handler.
func LogAttrs(ctx context.Context) []slog.Attr {
	info, ok := FromContext(ctx)
	if !ok {
		return nil
	}
	attrs := []slog.Attr{
		slog.String("topic", info.Topic), slog.String("message_id", info.MessageID),
		slog.Int("attempt", info.Attempt), slog.String("group", info.Group),
	}
	if info.System != "" {
		attrs = append(attrs, slog.String("messaging.system", info.System))
	}
	return attrs
}
