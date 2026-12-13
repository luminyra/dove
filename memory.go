package dove

import (
	"container/list"
	"context"
	"errors"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/dove/internal/envelope"
	"github.com/luminyra/fp"
)

// Memory retains topic history for its lifetime and tracks independent consumer groups.
type Memory struct {
	mu     sync.Mutex
	topics map[string]*topicLog
	closed bool
}

type topicLog struct {
	history []Message
	ids     map[string]struct{}
	groups  map[string]*memoryGroup
	changed chan struct{}
}

type memoryGroup struct {
	next    int
	pending list.List // *memoryRecord, in original publication order
	keys    map[string]*keyOwner
}

type keyOwner struct {
	source *memorySource
	active int
}
type memoryRecord struct {
	message  Message
	ready    time.Time
	attempt  int
	rejected int
	active   bool
}
type memorySource struct {
	broker *Memory
	topic  *topicLog
	group  *memoryGroup
	info   SourceInfo
	closed bool
	active map[*memoryDelivery]*list.Element
}
type memoryDelivery struct {
	src      *memorySource
	message  Message
	attempt  int
	rejected int
}

// NewMemory creates an empty in-process broker.
func NewMemory() *Memory { return &Memory{topics: make(map[string]*topicLog)} }

func (m *Memory) topic(name string) *topicLog {
	t := m.topics[name]
	if t == nil {
		t = &topicLog{ids: make(map[string]struct{}), groups: make(map[string]*memoryGroup), changed: make(chan struct{})}
		m.topics[name] = t
	}
	return t
}
func (t *topicLog) notify() { close(t.changed); t.changed = make(chan struct{}) }
func cloneMessage(m Message) Message {
	m.Headers = maps.Clone(m.Headers)
	m.Payload = slices.Clone(m.Payload)
	return m
}

// System returns "memory", the messaging system of in-process brokers, as
// their sources report it.
func (m *Memory) System() string { return "memory" }

// Publish appends an immutable snapshot of each distinct message to its topic.
func (m *Memory) Publish(ctx context.Context, msgs ...Message) error {
	return m.PublishAtomic(ctx, msgs...)
}

// PublishAtomic validates the full batch before making its messages visible.
func (m *Memory) PublishAtomic(ctx context.Context, msgs ...Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.closed {
		return io.ErrClosedPipe
	}
	for _, msg := range msgs {
		if msg.Topic == "" {
			return errors.New("dove: empty topic")
		}
	}
	for _, msg := range msgs {
		msg.ID, msg.Time = envelope.Stamp(msg.ID, msg.Time)
		t := m.topic(msg.Topic)
		if _, exists := t.ids[msg.ID]; exists {
			continue
		}
		t.ids[msg.ID] = struct{}{}
		t.history = append(t.history, cloneMessage(msg))
		t.notify()
	}
	return nil
}

// Subscribe opens a subscription. A new group starts at the beginning of the topic.
func (m *Memory) Subscribe(topic, group string) (Source, error) {
	if topic == "" || group == "" {
		return nil, errors.New("dove: topic and group are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, io.ErrClosedPipe
	}
	t := m.topic(topic)
	g := t.groups[group]
	if g == nil {
		g = &memoryGroup{keys: make(map[string]*keyOwner)}
		t.groups[group] = g
	}
	return &memorySource{broker: m, topic: t, group: g, info: SourceInfo{System: "memory", Topic: topic, Group: group}, active: make(map[*memoryDelivery]*list.Element)}, nil
}

// As accepts **Memory for the native handle and *[]Capability for the active features.
func (m *Memory) As(target any) bool {
	switch p := target.(type) {
	case **Memory:
		if p != nil {
			*p = m
			return true
		}
	case *[]Capability:
		if p != nil {
			*p = []Capability{CapDelay, CapAtomic, CapKeyOrder, CapPublishDedup}
			return true
		}
	}
	return false
}

// Close prevents publication and wakes all active subscriptions.
func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for _, t := range m.topics {
		t.notify()
	}
	return nil
}

// Describe identifies this in-memory subscription.
func (s *memorySource) Describe() SourceInfo { return s.info }

// As exposes the parent memory broker.
func (s *memorySource) As(target any) bool {
	if p, ok := target.(**Memory); ok && p != nil {
		*p = s.broker
		return true
	}
	return false
}

// KeyOrdered reports that an active key belongs to one group replica.
func (s *memorySource) KeyOrdered() bool { return true }

// Fetch blocks for up to max eligible deliveries.
func (s *memorySource) Fetch(ctx context.Context, max int) ([]Delivery, error) {
	if max <= 0 {
		return nil, errors.New("dove: fetch max must be positive")
	}
	for {
		s.broker.mu.Lock()
		if err := ctx.Err(); err != nil {
			s.broker.mu.Unlock()
			return nil, err
		}
		if s.closed || s.broker.closed {
			s.broker.mu.Unlock()
			return nil, io.ErrClosedPipe
		}
		result, next := s.available(max)
		changed := s.topic.changed
		s.broker.mu.Unlock()
		if len(result) > 0 {
			return result, nil
		}
		var alarm <-chan time.Time
		var timer *time.Timer
		if when, ok := next.Get(); ok {
			timer = time.NewTimer(time.Until(when))
			alarm = timer.C
		}
		select {
		case <-ctx.Done():
		case <-changed:
		case <-alarm:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (s *memorySource) available(max int) ([]Delivery, fp.Option[time.Time]) {
	g := s.group
	for _, m := range s.topic.history[g.next:] {
		g.pending.PushBack(&memoryRecord{message: m, ready: m.DeliverAt, attempt: 1})
	}
	g.next = len(s.topic.history)
	var next fp.Option[time.Time]
	var deliveries []Delivery
	now := time.Now()
	for el := g.pending.Front(); el != nil && len(deliveries) < max; el = el.Next() {
		r := el.Value.(*memoryRecord)
		if r.active {
			continue
		}
		owner := g.keys[r.message.Key]
		if owner != nil && owner.source != s {
			continue
		}
		if r.ready.After(now) {
			if earliest, ok := next.Get(); !ok || r.ready.Before(earliest) {
				next = fp.Some(r.ready)
			}
			continue
		}
		if owner == nil {
			owner = &keyOwner{source: s}
			g.keys[r.message.Key] = owner
		}
		owner.active++
		d := &memoryDelivery{src: s, message: r.message, attempt: r.attempt, rejected: r.rejected}
		r.active = true
		s.active[d] = el
		deliveries = append(deliveries, d)
	}
	return deliveries, next
}

func (s *memorySource) release(d *memoryDelivery, el *list.Element) *memoryRecord {
	delete(s.active, d)
	r := el.Value.(*memoryRecord)
	r.active = false
	owner := s.group.keys[r.message.Key]
	owner.active--
	if owner.active == 0 {
		delete(s.group.keys, r.message.Key)
	}
	return r
}

// Close wakes pending fetches and releases unsettled receipts.
func (s *memorySource) Close() error {
	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	s.closed = true
	for d, el := range s.active {
		s.release(d, el).attempt++
	}
	s.topic.notify()
	return nil
}

// Message returns a snapshot of the original delivery.
func (d *memoryDelivery) Message() Message { return cloneMessage(d.message) }

// Attempt reports the one-based delivery count.
func (d *memoryDelivery) Attempt() int { return d.attempt }

// As copies the native in-memory message to a *Message.
func (d *memoryDelivery) As(target any) bool {
	if p, ok := target.(*Message); ok && p != nil {
		*p = d.Message()
		return true
	}
	return false
}

// Rejected reports the group's previous policy rejections.
func (d *memoryDelivery) Rejected() int { return d.rejected }

// Ack removes this receipt from the group.
func (d *memoryDelivery) Ack(ctx context.Context) error {
	return d.settle(ctx, func(el *list.Element) { d.src.group.pending.Remove(el) })
}

// Nack releases this receipt for redelivery after delay.
func (d *memoryDelivery) Nack(ctx context.Context, delay time.Duration) error {
	return d.redeliver(ctx, delay, false)
}

// Reject records a policy rejection and releases this receipt after delay.
func (d *memoryDelivery) Reject(ctx context.Context, delay time.Duration) error {
	return d.redeliver(ctx, delay, true)
}

func (d *memoryDelivery) redeliver(ctx context.Context, delay time.Duration, rejected bool) error {
	return d.settle(ctx, func(el *list.Element) {
		r := el.Value.(*memoryRecord)
		r.attempt++
		r.ready = time.Now().Add(delay)
		if rejected {
			r.rejected++
		}
	})
}

func (d *memoryDelivery) settle(ctx context.Context, update func(*list.Element)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s := d.src
	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	el := s.active[d]
	if el == nil || s.broker.closed {
		return errors.New("dove: delivery no longer active")
	}
	s.release(d, el)
	update(el)
	s.topic.notify()
	return nil
}
