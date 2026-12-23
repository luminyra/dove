package dove

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/dove/internal/envelope"
)

// DirectConfig controls an in-process DirectBroker.
type DirectConfig struct {
	// Pending bounds the messages that each receiver buffers. A message
	// that finds the buffer full is dropped. Zero selects 1024.
	Pending int
}

// Direct is an in-process DirectBroker for tests and single-process
// applications. Publish never blocks: a receiver whose buffer is full drops
// the message and reports it from its next Receive.
type Direct struct {
	mu      sync.Mutex
	pending int
	inboxes map[string][]*directReceiver
	turns   map[[2]string]int
	closed  bool
}

var _ DirectBroker = (*Direct)(nil)

type directReceiver struct {
	d        *Direct
	info     SourceInfo
	ch       chan Message
	done     chan struct{}
	dropped  atomic.Int64
	closed   atomic.Bool
	detached bool // guarded by d.mu
	stop     sync.Once
}

// NewDirect creates an in-process DirectBroker.
func NewDirect(cfg DirectConfig) *Direct {
	if cfg.Pending <= 0 {
		cfg.Pending = 1024
	}
	return &Direct{pending: cfg.Pending, inboxes: make(map[string][]*directReceiver), turns: make(map[[2]string]int)}
}

// System returns "memory", the messaging system of in-process brokers.
func (d *Direct) System() string { return "memory" }

// Publish copies each message to the receivers of its inbox, in order. It
// validates the whole batch first and refuses a future DeliverAt with ErrUnsupported.
func (d *Direct) Publish(ctx context.Context, msgs ...Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.closed {
		return io.ErrClosedPipe
	}
	now := time.Now()
	for _, msg := range msgs {
		if msg.Topic == "" {
			return errors.New("dove: empty topic")
		}
		if msg.DeliverAt.After(now) {
			return unsupported("delay")
		}
	}
	for _, msg := range msgs {
		msg.ID, msg.Time = envelope.Stamp(msg.ID, msg.Time)
		d.route(msg)
	}
	return nil
}

// route offers msg to every receiver of its inbox without a group and to one
// receiver of each group, and returns how many it addressed. d.mu is held.
func (d *Direct) route(msg Message) int {
	var groups []string
	members := make(map[string][]*directReceiver)
	n := 0
	for _, r := range d.inboxes[msg.Topic] {
		group := r.info.Group
		if group == "" {
			r.offer(msg)
			n++
			continue
		}
		if _, seen := members[group]; !seen {
			groups = append(groups, group)
		}
		members[group] = append(members[group], r)
	}
	for _, group := range groups {
		turn := [2]string{msg.Topic, group}
		i := d.turns[turn]
		d.turns[turn] = i + 1
		rs := members[group]
		rs[i%len(rs)].offer(msg)
		n++
	}
	return n
}

// Listen opens a receiver for inbox. A receiver gets only the messages
// published after Listen returns.
func (d *Direct) Listen(inbox, group string) (Receiver, error) {
	if inbox == "" {
		return nil, errors.New("dove: inbox is required")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, io.ErrClosedPipe
	}
	r := &directReceiver{d: d, info: SourceInfo{System: "memory", Topic: inbox, Group: group}, ch: make(chan Message, d.pending), done: make(chan struct{})}
	d.inboxes[inbox] = append(d.inboxes[inbox], r)
	return r, nil
}

// Close closes every receiver and refuses further publications and receivers.
func (d *Direct) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	for _, rs := range d.inboxes {
		for _, r := range rs {
			r.closeLocked()
		}
	}
	return nil
}

// offer buffers a snapshot of msg or counts it as dropped. d.mu is held.
func (r *directReceiver) offer(msg Message) {
	select {
	case r.ch <- cloneMessage(msg):
	default:
		r.dropped.Add(1)
	}
}

// detachLocked stops deliveries to r and ends its buffer. d.mu is held.
func (r *directReceiver) detachLocked() {
	if r.detached {
		return
	}
	r.detached = true
	rs := r.d.inboxes[r.info.Topic]
	if i := slices.Index(rs, r); i >= 0 {
		rs = slices.Delete(rs, i, i+1)
	}
	if len(rs) == 0 {
		delete(r.d.inboxes, r.info.Topic)
	} else {
		r.d.inboxes[r.info.Topic] = rs
	}
	if !slices.ContainsFunc(rs, func(o *directReceiver) bool { return o.info.Group == r.info.Group }) {
		delete(r.d.turns, [2]string{r.info.Topic, r.info.Group})
	}
	close(r.ch)
}

func (r *directReceiver) closeLocked() {
	r.closed.Store(true)
	r.stop.Do(func() { close(r.done) })
	r.detachLocked()
}

// Receive returns the next buffered message, reporting drops first.
func (r *directReceiver) Receive(ctx context.Context) (Message, error) {
	if r.closed.Load() {
		return Message{}, io.ErrClosedPipe
	}
	if n := r.dropped.Swap(0); n > 0 {
		return Message{}, Dropped(int(n))
	}
	select {
	case msg, ok := <-r.ch:
		if !ok || r.closed.Load() {
			return Message{}, io.ErrClosedPipe
		}
		return msg, nil
	case <-r.done:
		return Message{}, io.ErrClosedPipe
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}
}

// Describe identifies the receiver's inbox and group.
func (r *directReceiver) Describe() SourceInfo { return r.info }

// As exposes the parent broker through a **Direct.
func (r *directReceiver) As(target any) bool {
	if p, ok := target.(**Direct); ok && p != nil {
		*p = r.d
		return true
	}
	return false
}

// Drain stops deliveries; Receive returns the buffered messages, then io.ErrClosedPipe.
func (r *directReceiver) Drain() error {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	r.detachLocked()
	return nil
}

// Close discards buffered messages and unblocks Receive.
func (r *directReceiver) Close() error {
	r.d.mu.Lock()
	defer r.d.mu.Unlock()
	r.closeLocked()
	return nil
}
