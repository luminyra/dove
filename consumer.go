package dove

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/luminyra/conc"
	"github.com/luminyra/dove/internal/ownership"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
)

var errStopped = errors.New("dove: consumer stopped")

// errInvalidFetch marks a source that broke the Fetch contract.
var errInvalidFetch = errors.New("dove: source returned invalid deliveries")

// maxRetryDelay caps the waits that consume no retry budget: Fetch failures
// and live deduplication leases. A smaller Backoff.MaxDelay takes precedence.
const maxRetryDelay = 30 * time.Second

// Ordering controls how a consumer schedules messages with the same key.
type Ordering int

const (
	// OrderNone allows any available worker to handle each delivery.
	OrderNone Ordering = iota
	// OrderByKey serializes each key and retries in place before advancing.
	OrderByKey
)

// Guard adapts a concurrency, rate, or circuit-breaker policy into handler middleware.
func Guard(g interface {
	Do(context.Context, func(context.Context) error) error
}) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, msg Message) error {
			return g.Do(ctx, func(ctx context.Context) error { return next(ctx, msg) })
		}
	}
}

// ConsumerConfig controls handler concurrency, retry, and dead-letter routing.
type ConsumerConfig struct {
	// Concurrency limits simultaneous handlers. Zero selects one.
	Concurrency int
	// HandlerTimeout bounds the context passed to each handler. Zero selects 30s.
	HandlerTimeout time.Duration
	// MaxAttempts includes the first attempt. Zero selects five.
	MaxAttempts int
	// Backoff determines the redelivery delay after a transient error, by
	// the number of failed attempts, and the wait after a failed Fetch. A
	// protective rejection, matching resil.ErrRejected or ErrInFlight, waits
	// Backoff of the delivery's rejections instead, and Fetch retries and
	// protective rejections wait at most 30s.
	Backoff resil.Retry
	// DeadLetter publishes exhausted or permanent failures. Nil logs and
	// acknowledges them, so they are lost: Start warns about it, and
	// Consumer.Discards counts them.
	DeadLetter Publisher
	// DeadLetterTopic maps the original topic to a dead-letter topic. Nil appends ".dlq".
	DeadLetterTopic func(topic string) string
	// Ordering selects the delivery ordering guarantee. OrderByKey needs a key-ordered source.
	Ordering Ordering
	// Middleware wraps a single-message handler, with the first entry outermost.
	Middleware []Middleware
	// Logger receives processing outcomes. Nil uses slog.Default.
	Logger *slog.Logger
}

// Consumer fetches events for a handler and implements the srv Endpoint method set.
//
// A failed Ack, Nack or Reject is logged and the broker redelivers the
// message. A failed Fetch is retried after Backoff, waiting at most 30s. The
// consumer stops with the Fetch error when the source is closed, matching
// io.ErrClosedPipe, or reports an error marked with Permanent or matching
// ErrUnsupported. A source that reports its closing with another error is
// retried until the consumer is shut down; see Source.
type Consumer struct {
	src             Source
	h               Handler
	batch           BatchHandler
	maxSize         int
	maxWait         time.Duration
	sourceInfo      SourceInfo
	rejectWarn      sync.Once
	deadLetterDrops atomic.Uint64
	discards        atomic.Uint64
	cfg             ConsumerConfig
	done            chan struct{}
	closeSource     func() error
	mu              sync.Mutex
	started         bool
	stopped         bool
	stopFetch       context.CancelCauseFunc
	stopHandlers    context.CancelFunc
	err             error
}

// NewConsumer constructs a single-use consumer. Start validates the configuration.
func NewConsumer(src Source, h Handler, cfg ConsumerConfig) *Consumer {
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 1
	}
	if cfg.HandlerTimeout == 0 {
		cfg.HandlerTimeout = 30 * time.Second
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.DeadLetterTopic == nil {
		cfg.DeadLetterTopic = func(topic string) string { return topic + ".dlq" }
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	cfg.Middleware = slices.Clone(cfg.Middleware)
	c := &Consumer{src: src, h: h, cfg: cfg, done: make(chan struct{})}
	c.closeSource = sync.OnceValue(func() error {
		if src == nil {
			return nil
		}
		return src.Close()
	})
	return c
}

// Start starts the fetch loop and returns after validation.
func (c *Consumer) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.stopped {
		return errors.New("dove: consumer already started or stopped")
	}
	if c.src == nil || (c.h == nil && c.batch == nil) || c.cfg.Concurrency < 1 || c.cfg.MaxAttempts < 1 || c.cfg.HandlerTimeout < 0 || c.maxSize < 0 || c.maxWait < 0 || c.cfg.Ordering < OrderNone || c.cfg.Ordering > OrderByKey {
		return errors.New("dove: invalid consumer configuration")
	}
	if c.batch != nil && len(c.cfg.Middleware) > 0 {
		return errors.New("dove: batch consumers do not apply Middleware; wrap the BatchHandler instead")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.cfg.Backoff.Validate(); err != nil {
		return err
	}
	if c.cfg.Ordering == OrderByKey {
		keyed, ok := c.src.(KeyOrderedSource)
		if !ok || !keyed.KeyOrdered() {
			return unsupported("key-order")
		}
	}
	if src, ok := c.src.(DescribedSource); ok {
		c.sourceInfo = src.Describe()
	}
	if c.cfg.DeadLetter != nil {
		sample := strings.NewReplacer("*", "sample", ">", "sample").Replace(c.sourceInfo.Topic)
		if !validDestination(c.cfg.DeadLetterTopic(cmp.Or(sample, "topic"))) {
			return errors.New("dove: invalid dead-letter topic")
		}
	}
	if c.h != nil {
		for _, m := range c.cfg.Middleware {
			if m == nil {
				return errors.New("dove: nil middleware")
			}
		}
		h := c.h
		for _, m := range slices.Backward(c.cfg.Middleware) {
			h = m(h)
			if h == nil {
				return errors.New("dove: middleware returned a nil handler")
			}
		}
		c.h = h
	}
	// An inbox logs its failures itself and leaves nothing to dead-letter.
	if _, direct := c.src.(*inboxSource); c.cfg.DeadLetter == nil && !direct {
		c.cfg.Logger.WarnContext(ctx, "no DeadLetter configured: a message that fails permanently or uses up its attempts is lost",
			"topic", c.sourceInfo.Topic, "group", c.sourceInfo.Group, "max_attempts", c.cfg.MaxAttempts)
	}
	base := context.WithoutCancel(ctx)
	fetch, stopFetch := context.WithCancelCause(base)
	handlers, stopHandlers := context.WithCancel(base)
	c.started = true
	c.stopFetch = stopFetch
	c.stopHandlers = stopHandlers
	go c.run(fetch, handlers)
	return nil
}

func (c *Consumer) run(fetch, handlers context.Context) {
	if c.batch == nil {
		c.runSingles(fetch, handlers)
	} else {
		c.runBatches(fetch, handlers)
	}
	c.stopHandlers()
	err := context.Cause(fetch)
	if errors.Is(err, errStopped) {
		err = nil
	}
	c.err = errors.Join(err, c.closeSource())
	close(c.done)
}

// checkedFetch prevents a broken source from spinning or overrunning the
// number of slots reserved for its response.
func checkedFetch(ctx context.Context, src Source, max int) ([]Delivery, error) {
	items, err := src.Fetch(ctx, max)
	if err == nil && (len(items) == 0 || len(items) > max || slices.ContainsFunc(items, func(d Delivery) bool { return d == nil })) {
		return nil, fmt.Errorf("%w for Fetch(%d)", errInvalidFetch, max)
	}
	return items, err
}

// fatalFetch reports whether retrying a Fetch error is futile.
func fatalFetch(err error) bool {
	return resil.IsStop(err) || errors.Is(err, errors.ErrUnsupported) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, errInvalidFetch)
}

// fetch retries failed fetches until the source is unusable or ctx ends.
// At-least-once delivery makes a transient broker failure safe to wait out.
func (c *Consumer) fetch(ctx context.Context, max int) ([]Delivery, error) {
	for failures := 1; ; failures++ {
		items, err := checkedFetch(ctx, c.src, max)
		if err == nil {
			return items, nil
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		if fatalFetch(err) {
			return nil, err
		}
		delay := c.boundedDelay(failures)
		c.cfg.Logger.WarnContext(ctx, "fetch failed", "topic", c.sourceInfo.Topic, "group", c.sourceInfo.Group,
			"failures", failures, "retry_in", delay, "err", err)
		if waitForRetry(ctx, delay) != nil {
			return nil, context.Cause(ctx)
		}
	}
}

func (c *Consumer) boundedDelay(attempt int) time.Duration {
	return min(c.cfg.Backoff.Backoff(attempt), maxRetryDelay)
}

// protective reports a failure that should be redelivered without consuming
// the retry budget: a policy rejection or another holder's deduplication lease.
func protective(err error) bool {
	return errors.Is(err, resil.ErrRejected) || errors.Is(err, ErrInFlight)
}

// protectiveDelay is the wait after the given number of consecutive
// protective rejections. It is bounded, as a rejection is not a failure of
// the delivery and an open circuit or a live lease can last long.
func (c *Consumer) protectiveDelay(rejections int) time.Duration {
	return c.boundedDelay(rejections)
}

// failures returns the failed attempts of a delivery: its attempt number
// without the protective rejections that the delivery tracks.
func failures(d Delivery, attempt int) int {
	return max(1, attempt-rejectionCount(d))
}

// logSettlement reports a failed settlement. The broker redelivers the
// message, so the consumer keeps running.
func (c *Consumer) logSettlement(ctx context.Context, d Delivery, err error) error {
	if err != nil {
		msg := d.Message()
		c.cfg.Logger.ErrorContext(ctx, "settlement failed", "topic", msg.Topic, "message_id", msg.ID,
			"group", c.sourceInfo.Group, "err", err)
	}
	return err
}

func keyLane(key string, count int) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return h.Sum64() % uint64(count)
}

func (c *Consumer) runSingles(fetch, handlers context.Context) {
	slots := conc.NewSemaphore(int64(c.cfg.Concurrency))
	workers := conc.NewGroup(handlers, conc.GroupConfig{})
	// Each lane keeps a completion signal for its tail. Waiting work consumes
	// only the bounded slots already reserved by Fetch.
	lanes := make([]chan struct{}, c.cfg.Concurrency)
	for slots.Acquire(fetch, 1) == nil {
		n := 1
		for n < c.cfg.Concurrency && slots.TryAcquire(1) {
			n++
		}
		items, err := c.fetch(fetch, n)
		if err != nil {
			c.stopFetch(err)
			break
		}
		if unused := n - len(items); unused > 0 {
			slots.Release(int64(unused))
		}
		for _, d := range items {
			var prev, done chan struct{}
			if c.cfg.Ordering == OrderByKey {
				lane := keyLane(d.Message().Key, len(lanes))
				prev, done = lanes[lane], make(chan struct{})
				lanes[lane] = done
			}
			if err := workers.Go(func(ctx context.Context) error {
				defer slots.Release(1)
				if done != nil {
					defer close(done)
					if prev != nil {
						select {
						case <-prev:
						case <-ctx.Done():
						}
					}
				}
				if ctx.Err() != nil {
					return nil // Source.Close releases the unsettled delivery.
				}
				_ = c.process(ctx, d) // Logged; the broker redelivers.
				return nil
			}); err != nil {
				c.stopFetch(err)
				break
			}
		}
	}
	_ = workers.Wait()
}

func rejectionCount(d Delivery) int {
	if r, ok := d.(RejectableDelivery); ok {
		return r.Rejected()
	}
	return 0
}

func (c *Consumer) warnReject(ctx context.Context) {
	c.rejectWarn.Do(func() {
		c.cfg.Logger.WarnContext(ctx, "policy rejections count toward MaxAttempts because the delivery cannot track them",
			"topic", c.sourceInfo.Topic, "group", c.sourceInfo.Group)
	})
}

func (c *Consumer) handlerContext(ctx context.Context, topic, id string, attempt int) context.Context {
	if c.sourceInfo.Topic != "" {
		topic = c.sourceInfo.Topic
	}
	info := HandlerInfo{System: c.sourceInfo.System, Topic: topic, Group: c.sourceInfo.Group, MessageID: id, Attempt: attempt}
	return context.WithValue(ctx, handlerInfoKey{}, info)
}

// invoke runs a handler within HandlerTimeout. A handler that returns nil
// succeeded, even if it overran the timeout, which is logged: treating it as
// failed would repeat its side effects on every redelivery.
func (c *Consumer) invoke(ctx context.Context, fn func(context.Context) error) error {
	return resil.Timeout(c.cfg.HandlerTimeout).Do(ctx, func(hctx context.Context) error {
		var result error
		if recovered := errs.Recover(func() { result = fn(hctx) }); recovered != nil {
			return recovered
		}
		if result == nil && errors.Is(context.Cause(hctx), resil.ErrTimeout) {
			c.cfg.Logger.WarnContext(hctx, "handler succeeded after its timeout", "timeout", c.cfg.HandlerTimeout,
				"topic", c.sourceInfo.Topic, "group", c.sourceInfo.Group)
		}
		return result
	})
}

func (c *Consumer) process(parent context.Context, d Delivery) error {
	ctx, cancel := ownership.Context(parent, d)
	defer cancel()
	if ctx.Err() != nil {
		return c.logSettlement(ctx, d, c.interrupted(ctx, d))
	}
	msg := d.Message()
	attempt := d.Attempt()
	call := func(ctx context.Context, n int) error {
		hctx := c.handlerContext(ctx, msg.Topic, msg.ID, n)
		return c.invoke(hctx, func(ctx context.Context) error { return c.h(ctx, msg) })
	}
	var err error
	if c.cfg.Ordering == OrderByKey {
		rejected := rejectionCount(d)
		_, tracks := d.(RejectableDelivery)
		attempt, err = c.retryInPlace(ctx, attempt, func(ctx context.Context, n int) (error, bool) {
			err := call(ctx, n)
			if resil.IsStop(err) || err == nil {
				return err, false
			}
			if protective(err) {
				if tracks {
					rejected++
				} else {
					c.warnReject(ctx)
				}
				return err, true
			}
			return err, n-rejected < c.cfg.MaxAttempts
		})
	} else {
		err = call(ctx, attempt)
	}
	return c.logSettlement(ctx, d, c.settle(ctx, d, msg, attempt, err))
}

// retryInPlace holds the lane during backoff, including protective rejections.
// call reports whether its failure still has a retry budget. A protective
// rejection always waits in the lane before the next admission attempt.
func (c *Consumer) retryInPlace(ctx context.Context, first int, call func(context.Context, int) (error, bool)) (int, error) {
	retry := c.cfg.Backoff
	retry.Attempts = c.cfg.MaxAttempts
	var again bool
	retry.Retryable = func(error) bool { return again }
	retry.OnRetry = nil
	n := first - 1
	rejections := 0
	err := retry.Do(ctx, func(ctx context.Context) error {
		for {
			n++
			var err error
			err, again = call(ctx, n)
			if !again || !protective(err) {
				rejections = 0
				return err
			}
			rejections++
			if err := waitForRetry(ctx, c.protectiveDelay(rejections)); err != nil {
				return err
			}
		}
	})
	return n, err
}

func waitForRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// interrupted releases a revoked receipt only after its handler has returned.
// Any other member of an interrupted batch must be retried by its owner.
func (c *Consumer) interrupted(ctx context.Context, d Delivery) error {
	if !errors.Is(context.Cause(ctx), ownership.ErrRevoked) {
		return nil
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.HandlerTimeout)
	defer cancel()
	if abandoned, err := ownership.Abandon(cleanup, d); abandoned {
		return err
	}
	return releaseIfRevoked(cleanup, d, d.Nack(cleanup, 0))
}

// The broker may withdraw a receipt just before its cancellation callback runs.
func releaseIfRevoked(ctx context.Context, d Delivery, err error) error {
	if errors.Is(err, ownership.ErrRevoked) {
		if abandoned, releaseErr := ownership.Abandon(context.WithoutCancel(ctx), d); abandoned {
			return releaseErr
		}
	}
	return err
}

// DeadLetterDrops counts originals acknowledged after ErrTooLarge prevented archival.
func (c *Consumer) DeadLetterDrops() uint64 { return c.deadLetterDrops.Load() }

// Discards counts messages given up, after a permanent failure or the last
// attempt, and acknowledged without archival because the configuration has no
// DeadLetter. DeadLetterDrops does not include them.
func (c *Consumer) Discards() uint64 { return c.discards.Load() }

func validDestination(s string) bool {
	return s != "" && !strings.ContainsAny(s, "*> \t\r\n\x00") && !slices.Contains(strings.Split(s, "."), "")
}

func errorHeader(s string) string {
	const limit = 1024
	var b strings.Builder
	b.Grow(min(len(s), limit))
	for _, r := range s {
		if r == '\r' || r == '\n' || r == 0 {
			r = ' '
		}
		if b.Len()+utf8.RuneLen(r) > limit {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

// settle acknowledges, redelivers or dead-letters d, whose message is msg.
func (c *Consumer) settle(ctx context.Context, d Delivery, msg Message, attempt int, err error) (result error) {
	defer func() { result = releaseIfRevoked(ctx, d, result) }()
	if ctx.Err() != nil {
		return c.interrupted(ctx, d)
	}
	log := c.cfg.Logger.With("topic", msg.Topic, "message_id", msg.ID, "attempt", attempt, "group", c.sourceInfo.Group)
	if err == nil {
		log.DebugContext(ctx, "message processed")
		return d.Ack(ctx)
	}
	delay := c.cfg.Backoff.Backoff(failures(d, attempt))
	if !resil.IsStop(err) && c.cfg.Ordering == OrderNone {
		if protective(err) {
			if r, ok := d.(RejectableDelivery); ok {
				return r.Reject(ctx, c.protectiveDelay(r.Rejected()+1))
			}
			c.warnReject(ctx)
			return d.Nack(ctx, c.protectiveDelay(attempt))
		}
		if attempt-rejectionCount(d) < c.cfg.MaxAttempts {
			log.WarnContext(ctx, "retrying message", "err", err)
			return d.Nack(ctx, delay)
		}
	}
	log.ErrorContext(ctx, "message exhausted", "err", err)
	if c.cfg.DeadLetter != nil {
		msg.Headers = maps.Clone(msg.Headers)
		if msg.Headers == nil {
			msg.Headers = make(map[string]string)
		}
		msg.Headers["dove-error"] = errorHeader(err.Error())
		if code, ok := errs.Code.From(err); ok {
			msg.Headers["dove-error-code"] = code
		}
		msg.Headers["dove-original-topic"] = msg.Topic
		msg.Headers["dove-attempt"] = strconv.Itoa(attempt)
		msg.Topic = c.cfg.DeadLetterTopic(msg.Topic)
		if !validDestination(msg.Topic) {
			log.ErrorContext(ctx, "invalid dead-letter topic", "destination", msg.Topic)
			return d.Nack(ctx, delay)
		}
		for retry := 1; ; retry++ {
			if err := c.cfg.DeadLetter.Publish(ctx, msg); err != nil {
				if errors.Is(err, ErrTooLarge) {
					c.deadLetterDrops.Add(1)
					log.ErrorContext(ctx, "dead letter too large, acknowledging without archival", "err", err)
					return d.Ack(ctx)
				}
				log.ErrorContext(ctx, "dead-letter publish failed", "err", err)
				if c.cfg.Ordering == OrderNone || resil.IsStop(err) || errors.Is(err, ErrUnsupported) {
					return d.Nack(ctx, delay)
				}
				if waitForRetry(ctx, c.cfg.Backoff.Backoff(retry)) != nil {
					return c.interrupted(ctx, d)
				}
				continue
			}
			break
		}
		return d.Ack(ctx)
	}
	// A message whose acknowledgement fails is redelivered, not lost.
	if err := d.Ack(ctx); err != nil {
		return err
	}
	c.discards.Add(1)
	return nil
}

// Wait waits for termination and returns the fatal source error, if any.
func (c *Consumer) Wait() error { <-c.done; return c.err }

// Shutdown stops fetching and waits for in-flight deliveries to finish within ctx.
func (c *Consumer) Shutdown(ctx context.Context) error {
	c.stop(false)
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close cancels running handlers and closes the source immediately. It does
// not wait for the handlers to return; Wait does.
func (c *Consumer) Close() error { c.stop(true); return c.closeSource() }

func (c *Consumer) stop(force bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.started {
		if !c.stopped {
			c.stopped = true
			c.err = c.closeSource()
			close(c.done)
		}
		return
	}
	c.stopped = true
	c.stopFetch(errStopped)
	if force {
		c.stopHandlers()
	}
}
