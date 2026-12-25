package nats

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/luminyra/dove"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// SubscriberOptions are the parts of a Subscriber that most programs leave
// zero.
type SubscriberOptions struct {
	// Connect opens a connection of the subscriber's own, in place of
	// Config.JS. NewSubscriber calls it, and Fetch does again whenever the
	// connection was closed for good; Close closes the connection. Nil uses
	// Config.JS, whose connection the caller owns and keeps open.
	Connect func() (*natsgo.Conn, error)
	// Logger receives each subscription at Info. Nil uses slog.Default. A
	// dove.Consumer logs the failures with its own logger.
	Logger *slog.Logger
}

// Subscriber is a subscription that outlives its stream, for a service that
// consumes the events of another and serves on without them. The stream need
// not exist yet, and when the durable or the stream is deleted, or the
// connection of SubscriberOptions.Connect closed, the subscriber subscribes
// again.
//
// Each Fetch without a subscription tries once to make it and returns why it
// could not. A dove.Consumer waits its Backoff, at most 30 seconds, between
// tries and does not stop before its Shutdown or Close, as only Close ends a
// Subscriber.
//
// A durable made again starts where Config.Consumer sets DeliverPolicy: with
// the default, at the beginning of the stream, and with
// jetstream.DeliverNewPolicy, after what was published in the meantime.
type Subscriber struct {
	cfg  Config
	opts SubscriberOptions
	conn *natsgo.Conn
	// fetching is held by the Fetch or Close that runs, and guards conn,
	// retired and changes of src.
	fetching chan struct{}
	src      atomic.Pointer[Source]
	// retired are ended subscriptions with receipts that a handler still
	// holds, whose leases and acknowledgement deadlines they extend.
	retired []*Source
	ctx     context.Context
	stop    context.CancelCauseFunc
	checks  sync.WaitGroup
	close   func() error
}

// NewSubscriber returns a subscriber to sub on the stream of cfg. It fails
// when the configuration is invalid or Connect fails, and otherwise makes the
// subscription on the first Fetch. It ignores the deprecated Topic, Group and
// Durable of cfg.
func NewSubscriber(cfg Config, sub Subscription, opts SubscriberOptions) (*Subscriber, error) {
	cfg.Topic, cfg.Group, cfg.Durable = sub.Topic, sub.Group, sub.Durable
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	s := &Subscriber{cfg: cfg, opts: opts, fetching: make(chan struct{}, 1)}
	if opts.Connect != nil {
		if err := s.connect(); err != nil {
			return nil, err
		}
	}
	if err := s.cfg.validateSource(); err != nil {
		s.conn.Close()
		return nil, err
	}
	s.ctx, s.stop = context.WithCancelCause(context.Background())
	s.close = sync.OnceValue(s.shutdown)
	return s, nil
}

func (s *Subscriber) connect() error {
	conn, err := s.opts.Connect()
	if err != nil {
		return fmt.Errorf("dove/nats: connect: %w", err)
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return err
	}
	s.conn, s.cfg.JS = conn, js
	return nil
}

// Fetch waits for one or more deliveries, returning at most max, as
// Source.Fetch does, and subscribes first when there is no subscription. It
// returns io.ErrClosedPipe only after Close, and no other error that stops a
// dove.Consumer.
func (s *Subscriber) Fetch(ctx context.Context, max int) ([]dove.Delivery, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	interrupt := context.AfterFunc(s.ctx, func() { cancel(context.Cause(s.ctx)) })
	defer func() { interrupt(); cancel(nil) }()
	select {
	case s.fetching <- struct{}{}:
		defer func() { <-s.fetching }()
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	// Close may have ended s.ctx without interrupt having run yet.
	if err := cmp.Or(context.Cause(s.ctx), context.Cause(ctx)); err != nil {
		return nil, err
	}
	s.retired = slices.DeleteFunc(s.retired, func(src *Source) bool {
		if !src.idle() {
			return false
		}
		_ = src.Close()
		return true
	})
	src := s.src.Load()
	if src == nil {
		var err error
		if src, err = s.subscribe(ctx); err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, s.ended(err)
		}
	}
	ds, err := src.Fetch(ctx, max)
	if err == nil || ctx.Err() != nil || !fatal(err) {
		return ds, err
	}
	s.src.Store(nil)
	s.retired = append(s.retired, src)
	return nil, s.ended(err)
}

func (s *Subscriber) subscribe(ctx context.Context) (*Source, error) {
	if s.conn != nil && s.conn.IsClosed() {
		if err := s.connect(); err != nil {
			return nil, err
		}
	}
	src, err := newSource(ctx, s.cfg, nil, true)
	if err != nil {
		return nil, err
	}
	s.src.Store(src)
	s.opts.Logger.InfoContext(ctx, "subscribed", "stream", s.cfg.Stream, "topic", s.cfg.Topic, "group", s.cfg.Group)
	if s.cfg.Partitions == 0 { // the source has checked the subjects of partitions.
		js := s.cfg.JS // which another connection replaces
		s.checks.Go(func() { s.checkSubjects(js) })
	}
	return src, nil
}

// checkSubjects warns when the stream takes no subject of the topic. JetStream
// makes a consumer with such a filter, too, and nothing ever comes of it. An
// account that may not look at the stream goes without the warning.
func (s *Subscriber) checkSubjects(js jetstream.JetStream) {
	stream, err := js.Stream(s.ctx, s.cfg.Stream)
	if err != nil {
		return
	}
	cfg := stream.CachedInfo().Config
	if cfg.Mirror != nil || len(cfg.Sources) > 0 || cfg.SubjectTransform != nil ||
		slices.ContainsFunc(cfg.Subjects, func(subject string) bool { return overlap(subject, s.cfg.Topic) }) {
		return // or its subjects do not tell what it holds.
	}
	s.opts.Logger.WarnContext(s.ctx, "the stream takes no subject of the topic, so nothing will arrive",
		"stream", s.cfg.Stream, "subjects", cfg.Subjects, "topic", s.cfg.Topic, "group", s.cfg.Group)
}

// overlap reports whether some subject matches both filters.
func overlap(a, b string) bool {
	as, bs := strings.Split(a, "."), strings.Split(b, ".")
	for i := range min(len(as), len(bs)) {
		if as[i] == ">" || bs[i] == ">" {
			return true
		}
		if as[i] != bs[i] && as[i] != "*" && bs[i] != "*" {
			return false
		}
	}
	return len(as) == len(bs)
}

// ended keeps the text of err alone, since a consumer would stop on the marks
// of a subscription that cannot go on.
func (s *Subscriber) ended(err error) error {
	return fmt.Errorf("dove/nats: no subscription to %q on stream %q: %v", s.cfg.Topic, s.cfg.Stream, err)
}

// KeyOrdered reports whether KV partition claims serialize deliveries.
func (s *Subscriber) KeyOrdered() bool { return s.cfg.Partitions > 0 }

// Describe identifies the logical JetStream subject and its consumer group.
func (s *Subscriber) Describe() dove.SourceInfo {
	return dove.SourceInfo{System: "nats", Topic: s.cfg.Topic, Group: s.cfg.Group}
}

// As stores the native consumers of the current subscription, as Source.As
// does. It reports false while there is none.
func (s *Subscriber) As(target any) bool {
	src := s.src.Load()
	return src != nil && src.As(target)
}

// Close stops pulls, returns outstanding receipts for redelivery and closes
// the connection that Connect opened.
func (s *Subscriber) Close() error { return s.close() }

func (s *Subscriber) shutdown() error {
	s.stop(io.ErrClosedPipe)
	s.fetching <- struct{}{}
	defer func() { <-s.fetching }()
	s.checks.Wait()
	// What the retired sources still hold went with their durable.
	for _, src := range s.retired {
		_ = src.Close()
	}
	var err error
	if src := s.src.Load(); src != nil {
		err = src.Close()
	}
	s.conn.Close()
	return err
}
