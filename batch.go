package dove

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/conc"
	"github.com/luminyra/dove/internal/ownership"
	"github.com/luminyra/resil"
	"github.com/luminyra/rx"
)

// BatchHandler processes messages in delivery order. Return a BatchError to
// identify individual failures by their zero-based indexes.
type BatchHandler func(context.Context, []Message) error

// BatchConfig controls message collection and settlement.
type BatchConfig struct {
	// ConsumerConfig supplies retry, ordering and lifecycle settings. Batch
	// handlers run one batch at a time: Concurrency only sets the number of
	// lanes that OrderByKey processes in parallel. Middleware wraps
	// single-message handlers only, so Start refuses a nonempty Middleware.
	ConsumerConfig
	// MaxSize limits the number of messages in a batch. Zero selects 100.
	MaxSize int
	// MaxWait is measured from the first delivery of the batch. Zero selects 1s.
	MaxWait time.Duration
}

// BatchError reports failures by index. Messages absent from Failed succeeded.
type BatchError struct {
	// Failed maps a zero-based index in the handler's batch to its processing error.
	Failed map[int]error
}

// Error summarizes the number of failed messages.
func (e *BatchError) Error() string {
	if e == nil {
		return "dove: nil batch error"
	}
	return fmt.Sprintf("dove: %d messages failed", len(e.Failed))
}

// NewBatchConsumer constructs a consumer that flushes at MaxSize or MaxWait.
// Middleware applies to single-message handlers, and Start reports an error
// when the configuration sets it. With OrderByKey, each batch handed to the
// handler belongs to a single ordering lane.
func NewBatchConsumer(src Source, h BatchHandler, cfg BatchConfig) *Consumer {
	c := NewConsumer(src, nil, cfg.ConsumerConfig)
	c.batch, c.maxSize, c.maxWait = h, cfg.MaxSize, cfg.MaxWait
	if c.maxSize == 0 {
		c.maxSize = 100
	}
	if c.maxWait == 0 {
		c.maxWait = time.Second
	}
	return c
}

// Observe exposes a subscription as a stream. The subscriber settles every
// delivery. Unsubscribing closes the source and releases outstanding receipts.
func Observe(src Source) rx.Observable[Delivery] {
	return rx.New(func(ctx context.Context, e rx.Emitter[Delivery]) func() {
		if src == nil {
			e.Error(errors.New("dove: nil source"))
			return nil
		}
		rx.Go(ctx, func() {
			emitDeliveries(ctx, e, func() ([]Delivery, error) {
				return checkedFetch(ctx, src, 1)
			})
		})
		return func() { _ = src.Close() }
	})
}

func emitDeliveries(ctx context.Context, e rx.Emitter[Delivery], fetch func() ([]Delivery, error)) {
	for ctx.Err() == nil {
		batch, err := fetch()
		if err != nil {
			if errors.Is(err, errStopped) {
				e.Complete()
			} else {
				e.Error(err)
			}
			return
		}
		for _, d := range batch {
			e.Next(d)
		}
	}
}

func (c *Consumer) runBatches(fetch, handlers context.Context) {
	// Ending fetch completes the producer, allowing Buffer to flush its
	// partial batch before graceful shutdown closes the source.
	source := rx.New(func(ctx context.Context, e rx.Emitter[Delivery]) func() {
		rx.Go(ctx, func() {
			emitDeliveries(ctx, e, func() ([]Delivery, error) { return c.fetch(fetch, c.maxSize) })
		})
		return nil
	})
	for batch, err := range rx.Buffer(source, c.maxSize, c.maxWait).All(handlers) {
		if err != nil {
			c.stopFetch(err)
			return
		}
		// Settlement failures are logged; the broker redelivers.
		if c.cfg.Ordering == OrderByKey {
			_ = c.orderedBatch(handlers, batch)
		} else {
			_ = c.processBatch(handlers, batch)
		}
	}
}

func (c *Consumer) orderedBatch(ctx context.Context, batch []Delivery) error {
	// GroupBy preserves arrival order within a lane. Wait for all lanes
	// before advancing to the next batch, including any in-place retries.
	// A lane's logged settlement failure must not cancel the other lanes.
	lanes := coll.GroupBy(batch, func(d Delivery) uint64 {
		return keyLane(d.Message().Key, c.cfg.Concurrency)
	})
	g := conc.NewGroup(ctx, conc.GroupConfig{})
	for _, lane := range lanes {
		if err := g.Go(func(ctx context.Context) error { _ = c.processBatch(ctx, lane); return nil }); err != nil {
			break
		}
	}
	return g.Wait()
}

// batchFailures normalizes the handler's result. Invalid indexes or nil
// errors cannot identify a successful subset, so all deliveries are retried.
func batchFailures(n int, err error) []error {
	failures := make([]error, n)
	if err == nil {
		return failures
	}
	if partial, ok := errors.AsType[*BatchError](err); ok && partial != nil {
		valid := true
		for i, cause := range partial.Failed {
			if i < 0 || i >= n || cause == nil {
				valid = false
				break
			}
			failures[i] = cause
		}
		if valid {
			return failures
		}
	}
	for i := range failures {
		failures[i] = err
	}
	return failures
}

func (c *Consumer) processBatch(parent context.Context, batch []Delivery) error {
	ctx, cancel := ownership.Context(parent, batch...)
	defer cancel()
	if ctx.Err() != nil {
		return c.interruptedBatch(ctx, batch)
	}
	// Read each message once, and hand the handler one copy of each ID.
	all := coll.Map(batch, Delivery.Message)
	first := make(map[string]int, len(batch))
	var unique []Delivery
	var msgs []Message
	for i, m := range all {
		if _, ok := first[m.ID]; !ok {
			first[m.ID] = len(unique)
			unique = append(unique, batch[i])
			msgs = append(msgs, m)
		}
	}
	ctx = c.handlerContext(ctx, msgs[0].Topic, "", 0)
	remaining := coll.Map(unique, func(d Delivery) int {
		first := d.Attempt()
		return max(1, c.cfg.MaxAttempts-first+rejectionCount(d)+1)
	})
	var failures []error
	var calls int
	call := func(ctx context.Context, _ int) (error, bool) {
		calls++
		err := c.invoke(ctx, func(ctx context.Context) error { return c.batch(ctx, msgs) })
		failures = batchFailures(len(unique), err)
		if c.cfg.Ordering == OrderNone {
			return err, false
		}
		// The whole ordered batch is retried while any per-message failure
		// still has a retry budget, keeping the original ordering and indexes.
		var rejected, transient error
		for i, cause := range failures {
			if cause == nil || resil.IsStop(cause) {
				continue
			}
			if protective(cause) {
				if _, ok := unique[i].(RejectableDelivery); !ok {
					c.warnReject(ctx)
					remaining[i]--
				}
				rejected = cause
				continue
			}
			remaining[i]--
			if remaining[i] > 0 {
				transient = cause
			}
		}
		if rejected != nil {
			return rejected, true
		}
		return transient, transient != nil
	}
	if c.cfg.Ordering == OrderByKey {
		_, _ = c.retryInPlace(ctx, 1, call)
	} else {
		call(ctx, 1)
	}
	if ctx.Err() != nil {
		return c.interruptedBatch(ctx, batch)
	}
	// Attach each duplicate receipt to the result of its representative.
	// Every receipt still needs its own Ack or Nack, the successes first.
	var settles []error
	for _, succeeded := range []bool{true, false} {
		for i, d := range batch {
			err := failures[first[all[i].ID]]
			if (err == nil) != succeeded {
				continue
			}
			if err := c.logSettlement(ctx, d, c.settle(ctx, d, all[i], d.Attempt()+calls-1, err)); err != nil {
				settles = append(settles, err)
			}
		}
	}
	return errors.Join(settles...)
}

func (c *Consumer) interruptedBatch(ctx context.Context, batch []Delivery) error {
	var failures []error
	for _, d := range batch {
		if err := c.logSettlement(ctx, d, c.interrupted(ctx, d)); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
