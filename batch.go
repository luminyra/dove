package dove

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/conc"
	"github.com/luminyra/dove/internal/ownership"
	"github.com/luminyra/fp"
	"github.com/luminyra/resil"
	"github.com/luminyra/rx"
)

// BatchHandler processes messages in delivery order. Return a BatchError to
// identify individual failures by their zero-based indexes.
type BatchHandler func(context.Context, []Message) error

// BatchConfig controls message collection and settlement.
type BatchConfig struct {
	// ConsumerConfig supplies retry, ordering and lifecycle settings.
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
// Middleware applies to single-message handlers. With OrderByKey, each batch
// handed to the handler belongs to a single ordering lane.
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

func (c *Consumer) runBatches(fetch, handlers context.Context) error {
	// Ending fetch completes the producer, allowing Buffer to flush its
	// partial batch before graceful shutdown closes the source.
	source := rx.New(func(ctx context.Context, e rx.Emitter[Delivery]) func() {
		rx.Go(ctx, func() {
			emitDeliveries(ctx, e, func() ([]Delivery, error) {
				batch, err := checkedFetch(fetch, c.src, c.maxSize)
				if err != nil && fetch.Err() != nil {
					return nil, context.Cause(fetch)
				}
				return batch, err
			})
		})
		return nil
	})
	for batch, err := range rx.Buffer(source, c.maxSize, c.maxWait).All(handlers) {
		if err == nil {
			if c.cfg.Ordering == OrderByKey {
				err = c.orderedBatch(handlers, batch)
			} else {
				err = c.processBatch(handlers, batch)
			}
		}
		if err != nil {
			c.stopFetch(err)
			return err
		}
	}
	return nil
}

func (c *Consumer) orderedBatch(ctx context.Context, batch []Delivery) error {
	// GroupBy preserves arrival order within a lane. Wait for all lanes
	// before advancing to the next batch, including any in-place retries.
	lanes := coll.GroupBy(batch, func(d Delivery) uint64 {
		return keyLane(d.Message().Key, c.cfg.Concurrency)
	})
	g := conc.NewGroup(ctx, conc.GroupConfig{})
	for _, lane := range lanes {
		if err := g.Go(func(ctx context.Context) error { return c.processBatch(ctx, lane) }); err != nil {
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
	id := func(d Delivery) string { return d.Message().ID }
	unique := coll.UniqBy(batch, id)
	msgs := coll.Map(unique, Delivery.Message)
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
			if errors.Is(cause, resil.ErrRejected) {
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
	// Every receipt still needs its own Ack or Nack.
	results := make(map[string]fp.Result[Delivery], len(unique))
	for i, d := range unique {
		results[id(d)] = fp.ResultOf(d, failures[i])
	}
	ok, failed := coll.Partition(batch, func(d Delivery) bool { return results[id(d)].IsOk() })
	var settles []error
	for _, d := range ok {
		if err := c.settle(ctx, d, d.Attempt()+calls-1, nil); err != nil {
			settles = append(settles, err)
		}
	}
	for _, d := range failed {
		if err := c.settle(ctx, d, d.Attempt()+calls-1, results[id(d)].Err()); err != nil {
			settles = append(settles, err)
		}
	}
	return errors.Join(settles...)
}

func (c *Consumer) interruptedBatch(ctx context.Context, batch []Delivery) error {
	var failures []error
	for _, d := range batch {
		if err := c.interrupted(ctx, d); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
