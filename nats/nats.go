// Package nats implements dove publishing and durable pull subscriptions with
// JetStream, and direct, at-most-once delivery to named inboxes over core NATS.
package nats

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/envelope"
	"github.com/luminyra/errs"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Config selects the existing stream, its connection and optional key
// partitions, settings shared by a Broker and its sources. NewSubscription
// takes what one subscription consumes separately, in a Subscription.
type Config struct {
	// JS is the application's JetStream connection. The caller owns it.
	JS jetstream.JetStream `json:"-"`
	// Stream contains the destination subjects and any scheduling subjects.
	Stream string `json:"stream" env:"NATS_STREAM"`
	// Topic is the logical destination for NewSource.
	//
	// Deprecated: Use Subscription.Topic with NewSubscription.
	Topic string `json:"topic" env:"NATS_TOPIC"`
	// Group identifies the durable subscriber group for NewSource.
	//
	// Deprecated: Use Subscription.Group with NewSubscription.
	Group string `json:"group" env:"NATS_GROUP"`
	// Durable names the JetStream consumer of an unpartitioned NewSource.
	// Empty derives a name from Group and Topic, such as
	// payments_orders-created_1a2b3c4d. NewBroker ignores it.
	//
	// Deprecated: Use Subscription.Durable with NewSubscription.
	Durable string `json:"durable" env:"NATS_DURABLE"`
	// Timeout bounds setup and internal requests. Zero selects five seconds.
	Timeout time.Duration `json:"timeout" env:"NATS_TIMEOUT" default:"5s"`
	// AckWait sets the durable acknowledgement deadline. Zero uses the server default.
	AckWait time.Duration `json:"ack_wait" env:"NATS_ACK_WAIT"`
	// Partitions routes keys across this many numbered subjects. Zero uses the original subject.
	Partitions int `json:"partitions" env:"NATS_PARTITIONS"`
	// Consumer, when set, adjusts the configuration of each durable consumer
	// that NewSubscription, NewSource or Subscribe creates or updates, such as DeliverPolicy,
	// so that a new group starts with new messages rather than the whole
	// stream, or fields that operators tune. Durable, FilterSubject,
	// FilterSubjects, AckPolicy, AckWait and, with partitions, MaxAckPending
	// are set after it.
	Consumer func(*jetstream.ConsumerConfig) `json:"-"`
}

// Subscription selects what one source consumes: a topic, as its durable
// group, and optionally the name of its durable.
type Subscription struct {
	// Topic is the logical destination.
	Topic string `json:"topic" env:"NATS_TOPIC"`
	// Group identifies the durable subscriber group.
	Group string `json:"group" env:"NATS_GROUP"`
	// Durable names the JetStream consumer of an unpartitioned subscription.
	// Empty derives a name from Group and Topic, such as
	// payments_orders-created_1a2b3c4d. Set it to the bare group name to
	// keep the position of a durable created before that default.
	Durable string `json:"durable" env:"NATS_DURABLE"`
}

func (cfg *Config) validate() error {
	if cfg.JS == nil || cfg.Stream == "" || cfg.Partitions < 0 || cfg.AckWait < 0 || cfg.Timeout < 0 {
		return errors.New("dove/nats: invalid stream configuration")
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	return nil
}

func unavailable(feature string) error {
	return errs.Wrap(dove.ErrUnsupported, "dove/nats: "+feature, dove.Feature.Attr(feature))
}

func token(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:%s", len(p), p)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

type broker struct {
	cfg           Config
	info          jetstream.StreamConfig
	atomicRequest func(context.Context, *natsgo.Msg) (*natsgo.Msg, error)
	mu            sync.RWMutex
	closed        bool
	sources       map[*Source]struct{}
}

// NewBroker opens the configured stream and discovers its enabled publishing capabilities.
func NewBroker(cfg Config) (dove.Broker, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()
	stream, err := cfg.JS.Stream(ctx, cfg.Stream)
	if err != nil {
		return nil, err
	}
	b := &broker{cfg: cfg, info: stream.CachedInfo().Config, sources: make(map[*Source]struct{})}
	if b.info.AllowAtomicPublish {
		conn := cfg.JS.Conn()
		if supportsBatchIDs(conn.ConnectedServerVersion()) {
			b.atomicRequest = conn.RequestMsgWithContext
		}
	}
	return b, nil
}

func (b *broker) As(target any) bool {
	switch p := target.(type) {
	case *jetstream.JetStream:
		if p != nil {
			*p = b.cfg.JS
			return true
		}
	case *[]dove.Capability:
		if p != nil {
			caps := []dove.Capability{dove.CapPublishDedup}
			if b.info.AllowMsgSchedules {
				caps = append(caps, dove.CapDelay)
			}
			if b.atomicRequest != nil {
				caps = append(caps, dove.CapAtomic)
			}
			if b.cfg.Partitions > 0 {
				caps = append(caps, dove.CapKeyOrder)
			}
			*p = caps
			return true
		}
	}
	return false
}

func (b *broker) Subscribe(topic, group string) (dove.Source, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, io.ErrClosedPipe
	}
	cfg := b.cfg
	cfg.Topic, cfg.Group, cfg.Durable = topic, group, ""
	s, err := newSource(context.Background(), cfg, &b.info, false)
	if err != nil {
		return nil, err
	}
	b.sources[s] = struct{}{}
	s.onClose = func() { b.mu.Lock(); delete(b.sources, s); b.mu.Unlock() }
	return s, nil
}

// isClosed reports whether Close was called. Publications check it without
// holding the lock while they wait for the server, so that a slow
// publication holds back neither Close nor other publications.
func (b *broker) isClosed() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.closed
}

func (b *broker) Close() error {
	b.mu.Lock()
	b.closed = true
	sources := slices.Collect(maps.Keys(b.sources))
	b.mu.Unlock()
	var failures []error
	for _, s := range sources {
		if err := s.Close(); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// Publisher sends messages using the application's JetStream connection.
type Publisher struct {
	js         jetstream.JetStream
	partitions int
	// stream is the stream to make sure of before publishing, or nil, and
	// ensured whether it was found or created since it was last missing.
	stream  *jetstream.StreamConfig
	ensured atomic.Bool
}

// NewPublisher creates a publisher without binding it to one stream. It
// publishes to each message's topic itself; use NewPartitionedPublisher for
// topics that partitioned sources consume.
func NewPublisher(js jetstream.JetStream) *Publisher { return &Publisher{js: js} }

// NewPartitionedPublisher creates a publisher that routes each message by its
// key to one of partitions numbered subjects under its topic, as a Broker,
// or a Source, configured with the same Partitions expects. Messages that a
// plain Publisher sends to such a topic reach no partitioned source.
func NewPartitionedPublisher(js jetstream.JetStream, partitions int) *Publisher {
	return &Publisher{js: js, partitions: partitions}
}

// NewStreamPublisher creates a publisher for a service that owns its stream:
// it makes sure of stream, as EnsureStream does, before its first publication,
// so the service can start before NATS. A publication that finds no stream, as
// after it was deleted, fails, and the next one makes sure again, so publish
// through an outbox or retry. Other failures, such as a timeout or a lost
// connection, cost no lookup of the stream.
func NewStreamPublisher(js jetstream.JetStream, stream jetstream.StreamConfig) *Publisher {
	return &Publisher{js: js, stream: &stream}
}

// EnsureStream creates the stream that cfg describes when there is none of
// its name. It leaves an existing stream as its owner configured it, also
// when that differs from cfg.
func EnsureStream(ctx context.Context, js jetstream.JetStream, cfg jetstream.StreamConfig) error {
	_, err := js.Stream(ctx, cfg.Name)
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return err
	}
	_, err = js.CreateStream(ctx, cfg)
	if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		return nil // Another replica was first.
	}
	return err
}

// System returns "nats", the OpenTelemetry messaging.system of NATS.
func (p *Publisher) System() string { return "nats" }

// System returns "nats", the OpenTelemetry messaging.system of NATS.
func (b *broker) System() string { return "nats" }

// Publish sends each message and waits for its stream acknowledgement.
func (p *Publisher) Publish(ctx context.Context, msgs ...dove.Message) error {
	if p.js == nil {
		return errors.New("dove/nats: missing JetStream")
	}
	if p.partitions < 0 {
		return errors.New("dove/nats: negative partition count")
	}
	if p.stream == nil {
		return p.publish(ctx, msgs)
	}
	// Publications that find the stream unchecked at once each check it,
	// which is harmless.
	if !p.ensured.Load() {
		if err := EnsureStream(ctx, p.js, *p.stream); err != nil {
			return err
		}
		p.ensured.Store(true)
	}
	err := p.publish(ctx, msgs)
	// The last is of a message due later, whose stream is looked up.
	if errors.Is(err, jetstream.ErrNoStreamResponse) || errors.Is(err, natsgo.ErrNoResponders) || errors.Is(err, jetstream.ErrStreamNotFound) {
		p.ensured.Store(false)
	}
	return err
}

func (p *Publisher) publish(ctx context.Context, msgs []dove.Message) error {
	raw := make([]*natsgo.Msg, 0, len(msgs))
	for _, m := range msgs {
		var info *jetstream.StreamConfig
		if m.DeliverAt.After(time.Now()) {
			if !validSubject(m.Topic) {
				return errInvalidTopic
			}
			name, err := p.js.StreamNameBySubject(ctx, m.Topic)
			if err != nil {
				return err
			}
			st, err := p.js.Stream(ctx, name)
			if err != nil {
				return err
			}
			info = &st.CachedInfo().Config
		}
		msg, err := wireMessage(m, p.partitions, info)
		if err != nil {
			return err
		}
		raw = append(raw, msg)
	}
	return publish(ctx, p.js, raw)
}

func (b *broker) Publish(ctx context.Context, msgs ...dove.Message) error {
	if b.isClosed() {
		return io.ErrClosedPipe
	}
	raw, err := b.prepare(msgs)
	if err != nil {
		return err
	}
	return publish(ctx, b.cfg.JS, raw)
}

func (b *broker) prepare(ms []dove.Message) ([]*natsgo.Msg, error) {
	return coll.TryMap(ms, func(m dove.Message) (*natsgo.Msg, error) {
		return wireMessage(m, b.cfg.Partitions, &b.info)
	})
}

// publishError marks failures that a retry cannot fix with dove.Permanent:
// a message larger than the server accepts and a header key the client
// refuses to encode.
func publishError(err error) error {
	if errors.Is(err, natsgo.ErrMaxPayload) {
		return tooLarge("message", err)
	}
	return badHeader("message", err)
}

func publish(ctx context.Context, js jetstream.JetStream, raw []*natsgo.Msg) error {
	for _, msg := range raw {
		if _, err := js.PublishMsg(ctx, msg); err != nil {
			return publishError(err)
		}
	}
	return nil
}

func matches(subject, filter string) bool {
	parts, pattern := strings.Split(subject, "."), strings.Split(filter, ".")
	for i, t := range pattern {
		if i >= len(parts) {
			return false
		}
		if t == ">" {
			return true
		}
		if t != "*" && t != parts[i] {
			return false
		}
	}
	return len(parts) == len(pattern)
}

func containsSubject(cfg *jetstream.StreamConfig, subject string) bool {
	return slices.ContainsFunc(cfg.Subjects, func(filter string) bool { return matches(subject, filter) })
}

// validSubject reports whether s is a literal subject: dot-separated,
// non-empty tokens without wildcards or white space.
func validSubject(s string) bool {
	return s != "" && !strings.ContainsAny(s, "*> \t\r\n") && !slices.Contains(strings.Split(s, "."), "")
}

// encode carries a stamped message to subject with dove's envelope headers.
func encode(m dove.Message, subject string) *natsgo.Msg {
	raw := natsgo.NewMsg(subject)
	raw.Data = m.Payload
	for k, v := range m.Headers {
		if !protocolHeader(k) {
			raw.Header.Set(k, v)
		}
	}
	raw.Header.Set("Dove-Id", m.ID)
	raw.Header.Set("Dove-Key", m.Key)
	raw.Header.Set("Dove-Time", m.Time.Format(time.RFC3339Nano))
	raw.Header.Set("Dove-Topic", m.Topic)
	return raw
}

// decode reads dove's envelope headers. Fields that the headers lack stay
// empty, Time among them, for the caller to fill.
func decode(h natsgo.Header, data []byte) dove.Message {
	tm, _ := time.Parse(time.RFC3339Nano, h.Get("Dove-Time"))
	due, _ := time.Parse(time.RFC3339Nano, h.Get("Dove-Deliver-At"))
	m := dove.Message{ID: h.Get("Dove-Id"), Key: h.Get("Dove-Key"), Topic: h.Get("Dove-Topic"), Time: tm, DeliverAt: due, Payload: slices.Clone(data), Headers: make(map[string]string)}
	for k := range h {
		if !protocolHeader(k) {
			m.Headers[k] = h.Get(k)
		}
	}
	return m
}

var errInvalidTopic = dove.Permanent(errors.New("dove/nats: invalid topic"))

func wireMessage(m dove.Message, parts int, info *jetstream.StreamConfig) (*natsgo.Msg, error) {
	if !validSubject(m.Topic) {
		return nil, errInvalidTopic
	}
	dest := m.Topic
	if parts > 0 {
		h := fnv.New32a()
		_, _ = h.Write([]byte(m.Key))
		dest += "." + strconv.FormatUint(uint64(h.Sum32())%uint64(parts), 10)
	}
	if info != nil && !containsSubject(info, dest) {
		return nil, unavailable("stream")
	}
	m.ID, m.Time = envelope.Stamp(m.ID, m.Time)
	raw := encode(m, dest)
	id := token(m.Topic, m.ID)
	raw.Header.Set(jetstream.MsgIDHeader, id)
	if !m.DeliverAt.IsZero() {
		raw.Header.Set("Dove-Deliver-At", m.DeliverAt.Format(time.RFC3339Nano))
	}
	if m.DeliverAt.After(time.Now()) {
		schedule := m.Topic + dueToken + id
		if info != nil && !containsSubject(info, schedule) && containsSubject(info, m.Topic+legacyDueToken+id) {
			// A stream not yet given the new subjects keeps scheduling.
			schedule = m.Topic + legacyDueToken + id
		}
		if info == nil || !info.AllowMsgSchedules || !containsSubject(info, schedule) {
			return nil, unavailable("delay")
		}
		raw.Subject = schedule
		// JetStream's one-shot scheduler uses whole seconds. Round towards
		// the future to preserve the earliest-delivery contract.
		due := m.DeliverAt.UTC().Round(0)
		if due.Nanosecond() != 0 {
			due = due.Truncate(time.Second).Add(time.Second)
		}
		raw.Header.Set(jetstream.ScheduleHeader, "@at "+due.Format(time.RFC3339))
		raw.Header.Set(jetstream.ScheduleTargetHeader, dest)
	}
	return raw, nil
}

// dueToken separates a topic from the IDs of the schedules that deliver to
// it: a message due later is published to <topic>._dove_due.<id> and the
// server moves it to the topic when it is due.
const dueToken = "._dove_due."

// legacyDueToken is the token of releases before dove/nats v0.2.0. Their
// schedules still fire, as the server delivers them to their target; a
// stream whose subjects cover only this token is still scheduled to. It
// goes in the release after every replica has been upgraded and the old
// schedules have fired.
const legacyDueToken = "._mq_due."

func protocolHeader(k string) bool {
	k = strings.ToLower(k)
	switch k {
	case "dove-id", "dove-key", "dove-time", "dove-topic", "dove-deliver-at":
		return true
	}
	return strings.HasPrefix(k, "nats-")
}
