package dove

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/resil"
)

func publish(t *testing.T, m Publisher, msgs ...Message) {
	t.Helper()
	if err := m.Publish(t.Context(), msgs...); err != nil {
		t.Fatal(err)
	}
}
func testSubscribe(t *testing.T, m Broker, topic, group string) Source {
	t.Helper()
	s, err := m.Subscribe(topic, group)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func fetch(t *testing.T, s Source) Delivery {
	t.Helper()
	ds, err := s.Fetch(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	return ds[0]
}
func cancelled(ctx context.Context) context.Context {
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	return ctx
}

func TestMemoryPublishesSnapshotsToIndependentGroups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		s := testSubscribe(t, m, "orders", "p")
		s2 := testSubscribe(t, m, "orders", "p")
		msg := Message{Topic: "orders", Key: "a", Payload: []byte("abc"), Headers: map[string]string{"region": "1"}}
		if err := m.Publish(t.Context(), msg, Message{}); err == nil {
			t.Fatal("empty topic")
		}
		if err := m.Publish(cancelled(t.Context()), msg); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		publish(t, m, msg)
		msg.Payload[0] = 'x'
		msg.Headers["region"] = "2"
		d := fetch(t, s)
		v := d.Message()
		if string(v.Payload) != "abc" || v.Headers["region"] != "1" || d.Attempt() != 1 || !v.Time.Equal(time.Now()) || !regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-7[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$`).MatchString(v.ID) {
			t.Fatal(v)
		}
		v.Payload[0] = 'z'
		if err := d.Ack(cancelled(t.Context())); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Fetch(t.Context(), 1); err != io.ErrClosedPipe {
			t.Fatal(err)
		}
		if err := d.Ack(t.Context()); err == nil {
			t.Fatal("settled twice")
		}
		d = fetch(t, s2)
		if d.Attempt() != 2 || !slices.Equal(d.Message().Payload, []byte("abc")) {
			t.Fatal(d.Message())
		}
		if err := d.Nack(t.Context(), 0); err != nil {
			t.Fatal(err)
		}
		d = fetch(t, s2)
		if d.Attempt() != 3 || d.Ack(t.Context()) != nil {
			t.Fatal(d)
		}
		if _, err := s2.Fetch(cancelled(t.Context()), 1); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		ctx, end := context.WithTimeout(t.Context(), time.Second)
		defer end()
		if _, err := s2.Fetch(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("redelivered acknowledged message", err)
		}
		if independent := fetch(t, testSubscribe(t, m, "orders", "r")); independent.Attempt() != 1 || independent.Message().ID != v.ID {
			t.Fatal(independent)
		}
	})
}

func TestConsumerRetryBackoffAndPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		src := testSubscribe(t, m, "orders", "p")
		start := time.Now()
		var calls []time.Duration
		c := NewConsumer(src, func(ctx context.Context, msg Message) error {
			calls = append(calls, time.Since(start))
			switch len(calls) {
			case 1:
				panic("handler")
			case 2:
				return errors.New("retry")
			}
			return nil
		}, ConsumerConfig{Backoff: resil.Retry{Delay: time.Second}})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		publish(t, m, Message{Topic: "orders"})
		for _, d := range []time.Duration{0, time.Second, 2 * time.Second} {
			time.Sleep(d)
			synctest.Wait()
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(calls, []time.Duration{0, time.Second, 3 * time.Second}) || c.Wait() != nil {
			t.Fatal(calls)
		}
	})
}

type publishFunc func(ctx context.Context, msgs ...Message) error

func (f publishFunc) Publish(ctx context.Context, msgs ...Message) error { return f(ctx, msgs...) }

func TestConsumerDeadLetterAndFailedPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, immediate := range []bool{true, false} {
			m := NewMemory()
			dlq := testSubscribe(t, m, "orders.dlq", "audit")
			handlerErr := errors.New("payment declined")
			fails := 0
			pub := publishFunc(func(ctx context.Context, msgs ...Message) error {
				fails++
				if fails == 1 {
					return errors.New("unavailable")
				}
				return m.Publish(ctx, msgs...)
			})
			c := NewConsumer(testSubscribe(t, m, "orders", "p"), func(context.Context, Message) error {
				if immediate {
					return Permanent(Permanent(handlerErr))
				}
				return handlerErr
			}, ConsumerConfig{MaxAttempts: 2, DeadLetter: pub})
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			msg := Message{Topic: "orders", ID: "a", Time: time.Now(), Headers: map[string]string{"traceparent": "trace"}}
			publish(t, m, msg)
			result := fetch(t, dlq).Message()
			want := "3"
			if immediate {
				want = "2"
			}
			if result.ID != "a" || !result.Time.Equal(msg.Time) || !maps.Equal(result.Headers, map[string]string{"traceparent": "trace", "dove-original-topic": "orders", "dove-error": "payment declined", "dove-attempt": want}) {
				t.Fatal(result)
			}
			if err := c.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// Without a DeadLetter, a message given up is acknowledged and counted, and
// Start says once that this can happen.
func TestConsumerWithoutDeadLetterCountsDiscards(t *testing.T) {
	const warning = "no DeadLetter configured"
	run := func(t *testing.T, cfg ConsumerConfig, batch bool) (*Consumer, string) {
		m := NewMemory()
		if cfg.DeadLetter != nil {
			cfg.DeadLetter = m
		}
		var logs bytes.Buffer
		cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		cfg.MaxAttempts, cfg.Backoff = 2, resil.Retry{Delay: time.Millisecond}
		fail := func(msg Message) error {
			switch msg.ID {
			case "permanent":
				return Permanent(errors.New("invalid"))
			case "exhausted":
				return errors.New("unavailable")
			}
			return nil
		}
		src := testSubscribe(t, m, "orders", "p")
		c := NewConsumer(src, func(_ context.Context, msg Message) error { return fail(msg) }, cfg)
		if batch {
			c = NewBatchConsumer(src, func(_ context.Context, msgs []Message) error {
				failed := map[int]error{}
				for i, msg := range msgs {
					if err := fail(msg); err != nil {
						failed[i] = err
					}
				}
				return &BatchError{Failed: failed}
			}, BatchConfig{ConsumerConfig: cfg})
		}
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		publish(t, m, Message{Topic: "orders", ID: "fine"}, Message{Topic: "orders", ID: "permanent"}, Message{Topic: "orders", ID: "exhausted"})
		time.Sleep(time.Minute)
		synctest.Wait()
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		return c, logs.String()
	}
	for _, order := range []Ordering{OrderNone, OrderByKey} {
		for _, batch := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				c, logs := run(t, ConsumerConfig{Ordering: order}, batch)
				if c.Discards() != 2 || c.DeadLetterDrops() != 0 || strings.Count(logs, warning) != 1 {
					t.Fatalf("order %v, batch %v: %d discards, %d drops\n%s", order, batch, c.Discards(), c.DeadLetterDrops(), logs)
				}
				c, logs = run(t, ConsumerConfig{Ordering: order, DeadLetter: NewMemory()}, batch)
				if c.Discards() != 0 || strings.Contains(logs, warning) {
					t.Fatalf("with DeadLetter, order %v, batch %v: %d discards\n%s", order, batch, c.Discards(), logs)
				}
			})
		}
	}
}

// A message whose acknowledgement fails comes back, so it is not lost yet.
func TestDiscardsCountsAcknowledgedMessages(t *testing.T) {
	c := NewConsumer(nil, nil, ConsumerConfig{Logger: slog.New(slog.DiscardHandler)})
	failure := errors.New("connection lost")
	d := &deliveryStub{settleErr: failure}
	if err := c.settle(t.Context(), d, Message{Topic: "orders"}, 1, Permanent(errors.New("invalid"))); !errors.Is(err, failure) || c.Discards() != 0 {
		t.Fatalf("%d discards, error %v", c.Discards(), err)
	}
}

// An inbox has no redelivery and logs its failures itself.
func TestInboxDoesNotWarnAboutDeadLetters(t *testing.T) {
	var logs bytes.Buffer
	r, err := NewDirect(DirectConfig{}).Listen("orders", "")
	if err != nil {
		t.Fatal(err)
	}
	i := NewInbox(r, func(context.Context, Message) error { return nil }, InboxConfig{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	if err := i.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := i.Shutdown(t.Context()); err != nil || logs.Len() != 0 {
		t.Fatalf("error %v, logs %s", err, logs.String())
	}
}

func TestConsumerConcurrencyGracefulAndForcedShutdown(t *testing.T) {
	for _, force := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			m := NewMemory()
			src := testSubscribe(t, m, "orders", "p")
			var calls, active atomic.Int32
			release := make(chan struct{})
			shutdown := make(chan error, 1)
			c := NewConsumer(src, func(ctx context.Context, _ Message) error {
				calls.Add(1)
				active.Add(1)
				defer active.Add(-1)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}, ConsumerConfig{Concurrency: 2})
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			publish(t, m, Message{Topic: "orders"}, Message{Topic: "orders"}, Message{Topic: "orders"})
			synctest.Wait()
			if active.Load() != 2 {
				t.Fatal(active.Load())
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			go func() { shutdown <- c.Shutdown(ctx) }()
			synctest.Wait()
			if force {
				if err := <-shutdown; !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				close(release)
				if err := <-shutdown; err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Wait(); err != nil || calls.Load() != 2 || active.Load() != 0 {
				t.Fatal(calls.Load(), active.Load(), err)
			}
		})
	}
}

func TestConsumerTimeoutUsesDeliveryAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		src := testSubscribe(t, m, "orders", "p")
		publish(t, m, Message{Topic: "orders"})
		if err := fetch(t, src).Nack(t.Context(), 0); err != nil {
			t.Fatal(err)
		}
		calls := 0
		c := NewConsumer(src, func(ctx context.Context, _ Message) error {
			calls++
			<-ctx.Done()
			return nil
		}, ConsumerConfig{HandlerTimeout: time.Second, MaxAttempts: 2})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if err := c.Shutdown(t.Context()); err != nil || calls != 1 {
			t.Fatal(calls, err)
		}
	})
}

func TestMessageHeadersCannotChangeTheRejectionBudget(t *testing.T) {
	for _, ordering := range []Ordering{OrderNone, OrderByKey} {
		synctest.Test(t, func(t *testing.T) {
			broker := NewMemory()
			source := testSubscribe(t, broker, "orders", "payments")
			audit := testSubscribe(t, broker, "orders.dlq", "audit")
			var attempts []int
			c := NewConsumer(source, func(ctx context.Context, _ Message) error {
				info, ok := FromContext(ctx)
				if !ok {
					t.Error("missing handler information")
				}
				attempts = append(attempts, info.Attempt)
				if len(attempts) == 1 {
					return resil.ErrOpen
				}
				return errors.New("declined")
			}, ConsumerConfig{MaxAttempts: 2, Ordering: ordering, DeadLetter: broker})
			publish(t, broker, Message{Topic: "orders", ID: "42", Headers: map[string]string{"dove-attempt": "50"}})
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			got := fetch(t, audit).Message()
			if !slices.Equal(attempts, []int{1, 2, 3}) || got.Headers["dove-attempt"] != "3" {
				t.Fatalf("handler attempts %v, dead-letter headers %v", attempts, got.Headers)
			}
			if err := c.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConsumerLifecycleErrors(t *testing.T) {
	if Permanent(nil) != nil {
		t.Fatal("nil permanent error")
	}
	base := errors.New("failed")
	if !errors.Is(Permanent(base), base) {
		t.Fatal("missing cause")
	}
	c := NewConsumer(nil, nil, ConsumerConfig{})
	if c.Start(t.Context()) == nil || c.Close() != nil || c.Shutdown(t.Context()) != nil || c.Start(t.Context()) == nil {
		t.Fatal("invalid lifecycle")
	}
	mem := NewMemory()
	src := testSubscribe(t, mem, "orders", "p")
	src.Close()
	c = NewConsumer(src, func(context.Context, Message) error { return nil }, ConsumerConfig{})
	if err := c.Start(cancelled(t.Context())); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.Wait(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}

type flakySource struct {
	Source
	fetchErrs []error
	ackErr    atomic.Pointer[error]
}

func (s *flakySource) Fetch(ctx context.Context, max int) ([]Delivery, error) {
	if len(s.fetchErrs) > 0 {
		err := s.fetchErrs[0]
		s.fetchErrs = s.fetchErrs[1:]
		return nil, err
	}
	ds, err := s.Source.Fetch(ctx, max)
	for i, d := range ds {
		ds[i] = &flakyDelivery{d, s}
	}
	return ds, err
}

func (s *flakySource) KeyOrdered() bool { return true }

type flakyDelivery struct {
	Delivery
	src *flakySource
}

func (d *flakyDelivery) Ack(ctx context.Context) error {
	if d.Message().ID == "fast" {
		if err := d.src.ackErr.Swap(nil); err != nil {
			return *err
		}
	}
	return d.Delivery.Ack(ctx)
}

func TestConsumerSurvivesSettlementFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		src := &flakySource{Source: testSubscribe(t, m, "orders", "g")}
		ackErr := errors.New("ack timeout")
		src.ackErr.Store(&ackErr)
		var mu sync.Mutex
		handled := map[string]int{}
		var cancelled atomic.Int32
		c := NewConsumer(src, func(ctx context.Context, msg Message) error {
			mu.Lock()
			handled[msg.ID]++
			mu.Unlock()
			if msg.ID == "fast" {
				return nil
			}
			select {
			case <-ctx.Done():
				cancelled.Add(1)
				return ctx.Err()
			case <-time.After(2 * time.Second):
				return nil
			}
		}, ConsumerConfig{Concurrency: 4, HandlerTimeout: time.Minute})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		publish(t, m, Message{Topic: "orders", ID: "slow1"}, Message{Topic: "orders", ID: "slow2"})
		synctest.Wait()
		publish(t, m, Message{Topic: "orders", ID: "fast"})
		time.Sleep(3 * time.Second)
		synctest.Wait()
		select {
		case <-c.done:
			t.Fatal("stopped after a failed Ack:", c.Wait())
		default:
		}
		// Closing the subscription releases the receipt whose Ack failed.
		if err := src.Source.Close(); err != nil {
			t.Fatal(err)
		}
		if err := c.Wait(); !errors.Is(err, io.ErrClosedPipe) || cancelled.Load() != 0 || handled["slow1"] != 1 || handled["slow2"] != 1 {
			t.Fatal(err, cancelled.Load(), handled)
		}
		redelivered := fetch(t, testSubscribe(t, m, "orders", "g"))
		if redelivered.Message().ID != "fast" || redelivered.Attempt() != 2 {
			t.Fatal(redelivered.Message(), redelivered.Attempt())
		}
	})
}

func TestConsumerRetriesFailedFetch(t *testing.T) {
	for _, batch := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := NewMemory()
			unavailable := errors.New("no responders")
			src := &flakySource{Source: testSubscribe(t, m, "orders", "g"), fetchErrs: []error{unavailable, unavailable, unavailable}}
			start := time.Now()
			var handled []time.Duration
			h := func(context.Context, Message) error { handled = append(handled, time.Since(start)); return nil }
			var logs bytes.Buffer
			cfg := ConsumerConfig{Backoff: resil.Retry{Delay: 20 * time.Second}, Logger: slog.New(slog.NewTextHandler(&logs, nil))}
			c := NewConsumer(src, h, cfg)
			if batch {
				c = NewBatchConsumer(src, func(ctx context.Context, ms []Message) error { return h(ctx, ms[0]) }, BatchConfig{ConsumerConfig: cfg, MaxSize: 1})
			}
			publish(t, m, Message{Topic: "orders"})
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Minute)
			synctest.Wait()
			// Waits of 20s, 40s and 80s are capped at 30s.
			if !slices.Equal(handled, []time.Duration{80 * time.Second}) || strings.Count(logs.String(), `msg="fetch failed"`) != 3 {
				t.Fatal(handled, logs.String())
			}
			// Shutdown interrupts a fetch retry.
			src.fetchErrs = []error{unavailable}
			publish(t, m, Message{Topic: "orders"})
			synctest.Wait()
			if err := c.Shutdown(t.Context()); err != nil || c.Wait() != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConsumerStopsOnFatalFetchError(t *testing.T) {
	invalid := errors.New("consumer deleted")
	for _, failure := range []error{Permanent(invalid), unsupported("pull"), io.ErrClosedPipe, nil} {
		for _, batch := range []bool{false, true} {
			src := &sourceStub{get: func(context.Context, int) ([]Delivery, error) { return nil, failure }}
			h := func(context.Context, Message) error { return nil }
			c := NewConsumer(src, h, ConsumerConfig{})
			if batch {
				c = NewBatchConsumer(src, func(context.Context, []Message) error { return nil }, BatchConfig{})
			}
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := failure
			if failure == nil {
				want = errInvalidFetch
			}
			if err := c.Wait(); !errors.Is(err, want) || src.closed.Load() != 1 {
				t.Fatal(failure, batch, err)
			}
		}
	}
}

func TestBatchConsumerSurvivesSettlementFailure(t *testing.T) {
	for _, ordering := range []Ordering{OrderNone, OrderByKey} {
		synctest.Test(t, func(t *testing.T) {
			m := NewMemory()
			src := &flakySource{Source: testSubscribe(t, m, "orders", "g")}
			ackErr := errors.New("ack timeout")
			src.ackErr.Store(&ackErr)
			var seen []string
			c := NewBatchConsumer(src, func(_ context.Context, ms []Message) error {
				for _, msg := range ms {
					seen = append(seen, msg.ID)
				}
				return nil
			}, BatchConfig{Ordering: ordering, MaxSize: 1})
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			publish(t, m, Message{Topic: "orders", ID: "fast", Key: "a"}, Message{Topic: "orders", ID: "next", Key: "b"})
			time.Sleep(time.Second)
			synctest.Wait()
			if err := c.Shutdown(t.Context()); err != nil || !slices.Equal(seen, []string{"fast", "next"}) {
				t.Fatal(seen, err)
			}
		})
	}
}

// A handler that returns nil after its timeout succeeded: acknowledging it
// avoids repeating its side effects. The overrun is logged.
func TestHandlerSucceedsAfterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		d := &deliveryStub{msg: Message{Topic: "orders", ID: "1"}, n: 1}
		c := NewConsumer(nil, func(ctx context.Context, _ Message) error {
			<-ctx.Done()
			return nil
		}, ConsumerConfig{HandlerTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err := c.process(t.Context(), d); err != nil || d.acks != 1 || d.nacks != 0 {
			t.Fatal(err, d.acks, d.nacks)
		}
		if !strings.Contains(logs.String(), "handler succeeded after its timeout") {
			t.Fatal(logs.String())
		}
	})
}

type rejectableStub struct {
	deliveryStub
	rejected, rejects int
}

func (d *rejectableStub) Rejected() int { return d.rejected }
func (d *rejectableStub) Reject(_ context.Context, delay time.Duration) error {
	d.rejects++
	d.delay = delay
	return nil
}

// A protective rejection waits by the number of rejections, at most 30s,
// and a failure by the number of failed attempts, whatever the delivery's
// attempt number.
func TestProtectiveDelayIsBounded(t *testing.T) {
	backoff := resil.Retry{Delay: time.Second, MaxDelay: resil.NoMaxDelay}
	for _, test := range []struct {
		name          string
		err           error
		n, rejected   int
		tracks        bool
		want          time.Duration
		wantRejection bool
	}{
		{"first rejection after many", resil.ErrOpen, 20, 0, true, time.Second, true},
		{"many rejections", resil.ErrOpen, 20, 19, true, maxRetryDelay, true},
		{"untracked rejections", ErrInFlight, 20, 0, false, maxRetryDelay, false},
		{"failure after rejections", errors.New("declined"), 3, 2, true, time.Second, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := NewConsumer(nil, func(context.Context, Message) error { return test.err }, ConsumerConfig{Backoff: backoff})
			stub := deliveryStub{msg: Message{Topic: "orders", ID: "1"}, n: test.n}
			var d Delivery = &stub
			delay := func() time.Duration { return stub.delay }
			if test.tracks {
				r := &rejectableStub{deliveryStub: stub, rejected: test.rejected}
				d, delay = r, func() time.Duration { return r.delay }
			}
			if err := c.process(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			if got := delay(); got != test.want {
				t.Fatalf("delay %v, want %v", got, test.want)
			}
			if r, ok := d.(*rejectableStub); ok && (r.rejects == 1) != test.wantRejection {
				t.Fatal(r.rejects)
			}
		})
	}
}

// In place, consecutive rejections wait by their own count, at most 30s.
func TestOrderedRejectionsWaitByTheirCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		c := NewConsumer(nil, func(context.Context, Message) error {
			if calls++; calls <= 7 {
				return resil.ErrOpen
			}
			return nil
		}, ConsumerConfig{Ordering: OrderByKey, Backoff: resil.Retry{Delay: time.Second, MaxDelay: resil.NoMaxDelay}})
		d := &rejectableStub{msg: Message{Topic: "orders", ID: "1"}, n: 1}
		start := time.Now()
		if err := c.process(t.Context(), d); err != nil || d.acks != 1 {
			t.Fatal(err, d.acks)
		}
		if elapsed := time.Since(start); elapsed != (1+2+4+8+16+30+30)*time.Second {
			t.Fatal(elapsed)
		}
	})
}
