package dove

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/rx"
)

type deliveryStub struct {
	msg         Message
	n           int
	acks, nacks int
	delay       time.Duration
	settleErr   error
}

func TestConsumerRejectionFallback(t *testing.T) {
	for _, ordered := range []Ordering{OrderNone, OrderByKey} {
		for _, batch := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				var logs bytes.Buffer
				cfg := ConsumerConfig{Ordering: ordered, MaxAttempts: 2, Logger: slog.New(slog.NewTextHandler(&logs, nil))}
				msg := Message{Topic: "orders", ID: "42"}
				d := &deliveryStub{msg: msg, n: 1}
				var calls int
				failure := func() error {
					calls++
					if calls <= 2 {
						return resil.ErrOpen
					}
					return errors.New("payment declined")
				}
				var process func() error
				if batch {
					c := NewBatchConsumer(nil, func(context.Context, []Message) error {
						return &BatchError{Failed: map[int]error{0: failure()}}
					}, BatchConfig{ConsumerConfig: cfg})
					process = func() error { return c.processBatch(t.Context(), []Delivery{d}) }
				} else {
					c := NewConsumer(nil, func(context.Context, Message) error { return failure() }, cfg)
					process = func() error { return c.process(t.Context(), d) }
				}
				for d.n = 1; d.n <= 3 && d.acks == 0; d.n++ {
					if err := process(); err != nil {
						t.Fatal(err)
					}
				}
				if ordered == OrderNone && d.nacks != 2 {
					t.Errorf("Nack called %d times, want 2", d.nacks)
				}
				if d.acks != 1 || calls != 3 || strings.Count(logs.String(), "level=WARN") != 1 {
					t.Fatalf("acks=%d calls=%d logs=%s", d.acks, calls, logs.String())
				}
			})
		}
	}
}

func TestBatchRejectedReceiptKeepsItsRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := NewMemory()
		source := testSubscribe(t, broker, "orders", "payments")
		audit := testSubscribe(t, broker, "orders.dlq", "audit")
		publish(t, broker, Message{Topic: "orders", ID: "a"}, Message{Topic: "orders", ID: "b"})
		calls := 0
		c := NewBatchConsumer(source, func(_ context.Context, ms []Message) error {
			calls++
			last := len(ms) - 1
			if calls == 1 && (len(ms) != 2 || ms[0].ID != "a") || ms[last].ID != "b" || len(ms[last].Headers) != 0 {
				t.Errorf("unexpected batch: %+v", ms)
			}
			err := resil.ErrOpen
			if calls > 2 {
				err = errors.New("declined")
			}
			return &BatchError{Failed: map[int]error{last: err}}
		}, BatchConfig{MaxSize: 2, MaxAttempts: 2, DeadLetter: broker})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		got := fetch(t, audit).Message()
		if calls != 4 || got.ID != "b" || got.Headers["dove-attempt"] != "4" {
			t.Fatalf("calls=%d dead letter=%+v", calls, got)
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func (d *deliveryStub) Message() Message          { return d.msg }
func (d *deliveryStub) Attempt() int              { return max(1, d.n) }
func (d *deliveryStub) As(any) bool               { return false }
func (d *deliveryStub) Ack(context.Context) error { d.acks++; return d.settleErr }
func (d *deliveryStub) Nack(_ context.Context, delay time.Duration) error {
	d.nacks++
	d.delay = delay
	return d.settleErr
}

type sourceStub struct {
	get    func(context.Context, int) ([]Delivery, error)
	closed atomic.Int32
}

func (s *sourceStub) Fetch(ctx context.Context, n int) ([]Delivery, error) { return s.get(ctx, n) }
func (s *sourceStub) Close() error                                         { s.closed.Add(1); return nil }
func (s *sourceStub) As(any) bool                                          { return false }

type policyFunc func(context.Context, func(context.Context) error) error

func (p policyFunc) Do(ctx context.Context, op func(context.Context) error) error { return p(ctx, op) }

func TestGuardRestartRetainsBusinessAttemptBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		audit := testSubscribe(t, m, "orders.dlq", "auditor")
		var admissions, calls int
		policy := policyFunc(func(ctx context.Context, op func(context.Context) error) error {
			admissions++
			if admissions <= 2 {
				return resil.ErrOpen
			}
			return op(ctx)
		})
		cfg := ConsumerConfig{Middleware: []Middleware{Guard(policy)}, MaxAttempts: 2, DeadLetter: m, Backoff: resil.Retry{Delay: time.Second, Multiplier: 1}}
		handler := func(ctx context.Context, msg Message) error {
			calls++
			if len(msg.Headers) != 0 {
				t.Errorf("unexpected handler headers %v", msg.Headers)
			}
			attrs := LogAttrs(ctx)
			if len(attrs) != 5 || attrs[0].Value.String() != "orders" || attrs[1].Value.String() != "o" || attrs[2].Value.Int64() != int64(admissions) || attrs[3].Value.String() != "pay" || attrs[4].Key != "messaging.system" || attrs[4].Value.String() != "memory" {
				t.Errorf("handler context = %v", attrs)
			}
			return errs.New("declined", errs.Code.Attr("DECLINED"))
		}
		open := func() *Consumer {
			c := NewConsumer(testSubscribe(t, m, "orders", "pay"), handler, cfg)
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		c := open()
		publish(t, m, Message{ID: "o", Topic: "orders"})
		synctest.Wait()
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		other := fetch(t, testSubscribe(t, m, "orders", "reports"))
		if other.(RejectableDelivery).Rejected() != 0 || len(other.Message().Headers) != 0 {
			t.Fatal("rejection escaped consumer group")
		}
		c = open()
		msg := fetch(t, audit).Message()
		if admissions != 4 || calls != 2 || msg.Headers["dove-attempt"] != "4" || len(msg.Headers) != 4 || msg.Headers["dove-error-code"] != "DECLINED" {
			t.Fatal(admissions, calls, msg)
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOrderedLanesRetryInPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		var mu sync.Mutex
		var events []string
		mw := func(label string) Middleware {
			return func(next Handler) Handler {
				return func(ctx context.Context, msg Message) error {
					mu.Lock()
					events = append(events, label+msg.ID)
					mu.Unlock()
					return next(ctx, msg)
				}
			}
		}
		tries := 0
		start := time.Now()
		h := func(ctx context.Context, msg Message) error {
			if msg.ID == "1" {
				tries++
				switch tries {
				case 1:
					return resil.ErrOpen
				case 2:
					return errors.New("retry")
				}
			}
			if msg.ID == "2" && (tries != 3 || time.Since(start) < 2*time.Second) {
				t.Errorf("key overtook first delivery at %s", time.Since(start))
			}
			if msg.ID == "3" && !time.Now().Equal(start) {
				t.Errorf("independent key delayed %s", time.Since(start))
			}
			return nil
		}
		key := "b"
		for keyLane(key, 3) == keyLane("a", 3) {
			key += "b"
		}
		publish(t, m, Message{Topic: "orders", ID: "1", Key: "a"}, Message{Topic: "orders", ID: "2", Key: "a"}, Message{Topic: "orders", ID: "3", Key: key})
		c := NewConsumer(testSubscribe(t, m, "orders", "pay"), h, ConsumerConfig{Ordering: OrderByKey, Concurrency: 3, MaxAttempts: 2, Middleware: []Middleware{mw("outer"), mw("inner")}, Backoff: resil.Retry{Delay: time.Second, Multiplier: 1}})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			synctest.Wait()
			time.Sleep(time.Second)
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		var same []string
		for _, e := range events {
			if e != "inner3" && e != "outer3" {
				same = append(same, e)
			}
		}
		want := []string{"outer1", "inner1", "outer1", "inner1", "outer1", "inner1", "outer2", "inner2"}
		if !slices.Equal(same, want) {
			t.Fatalf("ordered calls %v", events)
		}
	})
}

func TestBatchMaxWaitAndGracefulFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		var batches []int
		var mu sync.Mutex
		c := NewBatchConsumer(testSubscribe(t, m, "orders", "pay"), func(ctx context.Context, ms []Message) error {
			mu.Lock()
			batches = append(batches, len(ms))
			mu.Unlock()
			return nil
		}, BatchConfig{MaxSize: 3, MaxWait: time.Second})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Middleware cannot wrap a batch handler and is refused, not ignored.
		ignored := NewBatchConsumer(testSubscribe(t, m, "orders", "audit"), func(context.Context, []Message) error { return nil },
			BatchConfig{Middleware: []Middleware{Dedup(newDedupStore(t), DedupConfig{Group: "audit"})}})
		if err := ignored.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "Middleware") {
			t.Fatal(err)
		}
		publish(t, m, Message{Topic: "orders"})
		synctest.Wait()
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		early := slices.Clone(batches)
		mu.Unlock()
		if len(early) != 0 {
			t.Fatal("premature batch", early)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		publish(t, m, Message{Topic: "orders"}, Message{Topic: "orders"}, Message{Topic: "orders"})
		synctest.Wait()
		publish(t, m, Message{Topic: "orders"}, Message{Topic: "orders"})
		synctest.Wait()
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(batches, []int{1, 3, 2}) {
			t.Fatal(batches)
		}
	})
}

func TestBatchPartialFailureSettlesDuplicateReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ds []Delivery
		for _, id := range []string{"A", "B", "A", "C", "B"} {
			ds = append(ds, &deliveryStub{msg: Message{ID: id, Topic: "orders"}, n: 1})
		}
		fetches := 0
		src := &sourceStub{get: func(ctx context.Context, n int) ([]Delivery, error) {
			if n != 5 {
				t.Errorf("Fetch max %d", n)
			}
			fetches++
			if fetches == 1 {
				return ds, nil
			}
			return nil, io.ErrClosedPipe // a closed source ends the consumer
		}}
		c := NewBatchConsumer(src, func(ctx context.Context, ms []Message) error {
			if len(ms) != 3 || ms[0].ID != "A" || ms[1].ID != "B" || ms[2].ID != "C" {
				t.Fatalf("unexpected batch %v", ms)
			}
			return &BatchError{Failed: map[int]error{1: errors.New("payment service unavailable")}}
		}, BatchConfig{MaxSize: 5})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := c.Wait(); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		for _, d := range ds {
			x := d.(*deliveryStub)
			if x.msg.ID == "B" {
				if x.nacks != 1 || x.acks != 0 || x.delay != resil.DefaultDelay {
					t.Fatal(x)
				}
			} else if x.acks != 1 || x.nacks != 0 {
				t.Fatal(x)
			}
		}
	})
}

func TestOrderedBatchRetriesWholeBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		tries := 0
		var seen [][]string
		h := func(ctx context.Context, ms []Message) error {
			ids := make([]string, len(ms))
			for i, m := range ms {
				ids[i] = m.ID
			}
			seen = append(seen, ids)
			if ids[0] == "a" && tries == 0 {
				tries++
				return &BatchError{Failed: map[int]error{1: errors.New("retry")}}
			}
			return nil
		}
		for _, id := range []string{"a", "b", "c"} {
			publish(t, m, Message{Topic: "orders", Key: "account", ID: id})
		}
		c := NewBatchConsumer(testSubscribe(t, m, "orders", "pay"), h, BatchConfig{Ordering: OrderByKey, Backoff: resil.Retry{Delay: time.Second}, MaxSize: 2, MaxWait: time.Second})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(seen) != "[[a b] [a b] [c]]" {
			t.Fatal(seen)
		}
	})
}

func TestObserveReleasesSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		s := testSubscribe(t, m, "orders", "pay")
		publish(t, m, Message{Topic: "orders"})
		var deliveries []Delivery
		sub := Observe(s).Subscribe(t.Context(), rx.Observer[Delivery]{Next: func(d Delivery) { deliveries = append(deliveries, d) }})
		synctest.Wait()
		sub.Unsubscribe()
		if len(deliveries) != 1 {
			t.Fatal(deliveries)
		}
		if _, err := s.Fetch(t.Context(), 1); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		redelivery := fetch(t, testSubscribe(t, m, "orders", "pay"))
		if redelivery.Attempt() != 2 {
			t.Fatal(redelivery.Attempt())
		}
	})
}

func TestConsumerValidationAndSettlementErrors(t *testing.T) {
	pending := errors.New("ack failed")
	m := NewMemory()
	src := testSubscribe(t, m, "orders", "pay")
	h := func(context.Context, Message) error { return nil }
	for _, cfg := range []ConsumerConfig{
		{Ordering: Ordering(100)}, {Middleware: []Middleware{nil}},
		{Middleware: []Middleware{func(Handler) Handler { return nil }}}, {Backoff: resil.Retry{Delay: -1}},
	} {
		if err := NewConsumer(src, h, cfg).Start(t.Context()); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
	fake := &sourceStub{}
	if err := NewConsumer(fake, h, ConsumerConfig{Ordering: OrderByKey}).Start(t.Context()); !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
	for _, ds := range [][]Delivery{nil, {nil}, {&deliveryStub{}, &deliveryStub{}}} {
		fake.get = func(context.Context, int) ([]Delivery, error) { return ds, nil }
		if _, err := checkedFetch(t.Context(), fake, 1); err == nil {
			t.Fatal("accepted invalid fetch", ds)
		}
	}
	// A failed Ack is logged and redelivered by the broker; it does not stop the consumer.
	synctest.Test(t, func(t *testing.T) {
		first := true
		fake.get = func(ctx context.Context, n int) ([]Delivery, error) {
			if !first {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			first = false
			return []Delivery{&deliveryStub{msg: Message{ID: "a"}, settleErr: pending}}, nil
		}
		var logs bytes.Buffer
		c := NewConsumer(fake, h, ConsumerConfig{Concurrency: 2, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if !strings.Contains(logs.String(), `level=ERROR msg="settlement failed" topic="" message_id=a`) {
			t.Fatal(logs.String())
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestBatchSettlementErrorsAndInvalidIndexes(t *testing.T) {
	ctx := t.Context()
	src := &sourceStub{}
	for _, failure := range []error{
		errors.New("all failed"), (*BatchError)(nil),
		&BatchError{Failed: map[int]error{-1: errors.New("invalid")}},
		&BatchError{Failed: map[int]error{3: errors.New("invalid")}},
		&BatchError{Failed: map[int]error{0: nil}},
	} {
		d := &deliveryStub{msg: Message{ID: "1"}}
		c := NewBatchConsumer(src, func(context.Context, []Message) error { return failure }, BatchConfig{})
		if err := c.processBatch(ctx, []Delivery{d}); err != nil || d.nacks != 1 {
			t.Fatalf("%v: nacks %d, err %v", failure, d.nacks, err)
		}
	}
	settleErr := errors.New("settlement failed")
	a := &deliveryStub{msg: Message{ID: "1"}, settleErr: settleErr}
	b := &deliveryStub{msg: Message{ID: "2"}, settleErr: settleErr}
	c := NewBatchConsumer(src, func(context.Context, []Message) error {
		return &BatchError{Failed: map[int]error{1: errors.New("retry")}}
	}, BatchConfig{})
	if err := c.processBatch(ctx, []Delivery{a, b}); !errors.Is(err, settleErr) || a.acks != 1 || b.nacks != 1 {
		t.Fatal(err, a, b)
	}
	if err := c.processBatch(cancelled(ctx), []Delivery{a}); err != nil || a.acks != 1 {
		t.Fatal(err, a)
	}
	if _, err := Observe(nil).Collect(ctx); err == nil {
		t.Fatal("accepted nil source")
	}
	c.cfg.Ordering = OrderByKey
	if err := c.orderedBatch(cancelled(ctx), []Delivery{a, b}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestOrderedDeadLetterRetriesBeforeNextHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		var events []string
		cfg := ConsumerConfig{
			Ordering: OrderByKey, Backoff: resil.Retry{Delay: time.Second},
			DeadLetter: publishFunc(func(context.Context, ...Message) error {
				events = append(events, "dlq")
				if len(events) == 2 {
					return errors.New("audit unavailable")
				}
				return nil
			}),
		}
		publish(t, m, Message{Topic: "orders", ID: "1"}, Message{Topic: "orders", ID: "2"})
		c := NewConsumer(testSubscribe(t, m, "orders", "pay"), func(ctx context.Context, m Message) error {
			events = append(events, m.ID)
			if m.ID == "1" {
				return Permanent(errors.New("invalid"))
			}
			return nil
		}, cfg)
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(events, []string{"1", "dlq", "dlq", "2"}) {
			t.Fatal(events)
		}
	})
}

func TestForceCloseOrderedConsumers(t *testing.T) {
	for _, dlq := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := NewMemory()
			publish(t, m, Message{Topic: "orders", ID: "a"}, Message{Topic: "orders", ID: "b"})
			cfg := ConsumerConfig{Ordering: OrderByKey, Concurrency: 3}
			h := func(context.Context, Message) error { return resil.ErrOpen }
			if dlq {
				h = func(context.Context, Message) error { return Permanent(errors.New("invalid")) }
				cfg.DeadLetter = publishFunc(func(context.Context, ...Message) error { return errors.New("unavailable") })
			}
			c := NewConsumer(testSubscribe(t, m, "orders", "pay"), h, cfg)
			if err := c.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if err := c.Wait(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOrderedBatchRejectionKeepsRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewMemory()
		var tries int
		var dead int
		c := NewBatchConsumer(testSubscribe(t, m, "orders", "payments"), func(ctx context.Context, ms []Message) error {
			tries++
			switch tries {
			case 1, 2:
				return &BatchError{Failed: map[int]error{1: resil.ErrOpen}}
			case 3:
				return &BatchError{Failed: map[int]error{1: errors.New("retry")}}
			default:
				return nil
			}
		}, BatchConfig{Ordering: OrderByKey, MaxSize: 2, MaxAttempts: 2, Backoff: resil.Retry{Delay: time.Second, Multiplier: 1}, DeadLetter: publishFunc(func(context.Context, ...Message) error { dead++; return nil })})
		publish(t, m, Message{Topic: "orders", ID: "1"}, Message{Topic: "orders", ID: "2"})
		if err := c.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if err := c.Shutdown(t.Context()); err != nil || tries != 4 || dead != 0 {
			t.Fatal(tries, dead, err)
		}
	})
}

func newDedupStore(t *testing.T) DedupStore {
	t.Helper()
	s, err := NewMemoryDedup(10)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestDeadLetterTerminalAndBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, stop := range []error{ErrUnsupported, Permanent(errors.New("invalid topic")), Permanent(ErrTooLarge)} {
			for _, order := range []Ordering{OrderNone, OrderByKey} {
				var times []time.Duration
				start := time.Now()
				c := NewConsumer(nil, nil, ConsumerConfig{Ordering: order, Backoff: resil.Retry{Delay: time.Second}, DeadLetter: publishFunc(func(context.Context, ...Message) error {
					times = append(times, time.Since(start))
					if order == OrderByKey && len(times) < 3 {
						return errors.New("temporary")
					}
					if len(times) > 3 {
						return nil
					}
					return stop
				})})
				d := new(deliveryStub)
				wantAck := 0
				if errors.Is(stop, ErrTooLarge) {
					wantAck = 1
				}
				if err := c.settle(t.Context(), d, Message{Topic: "orders"}, 1, Permanent(errors.New("invalid"))); err != nil || d.acks != wantAck || d.nacks != 1-wantAck || c.DeadLetterDrops() != uint64(wantAck) || (wantAck == 0 && d.delay != time.Second) {
					t.Errorf("terminal settlement %v %v", d, err)
				}
				if order == OrderByKey && !slices.Equal(times, []time.Duration{0, time.Second, 3 * time.Second}) {
					t.Errorf("retry times %v", times)
				}
			}
		}
	})
}

func TestDeadLetterValidationAndHeader(t *testing.T) {
	m := NewMemory()
	src := testSubscribe(t, m, "orders", "p")
	defer src.Close()
	c := NewConsumer(src, func(context.Context, Message) error { return nil }, ConsumerConfig{
		DeadLetterTopic: func(string) string { return "bad..topic" },
		DeadLetter: publishFunc(func(_ context.Context, msg ...Message) error {
			if got := msg[0].Headers["dove-error"]; got != "  "+strings.Repeat("坏", 340) {
				t.Fatalf("header %q", got)
			}
			return nil
		})})
	if err := c.Start(t.Context()); err == nil {
		t.Fatal("accepted invalid destination")
	}
	d := new(deliveryStub)
	msg := Message{Topic: "orders"}
	failure := Permanent(errors.New("\r\n" + strings.Repeat("坏", 500)))
	if err := c.settle(t.Context(), d, msg, 1, failure); err != nil || d.nacks != 1 || d.delay <= 0 || d.acks != 0 {
		t.Fatal(d, err)
	}
	c.cfg.DeadLetterTopic = func(string) string { return "valid" }
	if err := c.settle(t.Context(), d, msg, 2, failure); err != nil || d.acks != 1 {
		t.Fatal(d, err)
	}
}
