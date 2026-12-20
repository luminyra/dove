package dove

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove/internal/ownership"
)

type ownedReceipt struct {
	deliveryStub
	assignment context.Context
}

func (r *ownedReceipt) OwnershipClaim() ownership.Claim {
	return ownership.Claim{Context: r.assignment, Abandon: r.Ack}
}

func TestOwnershipEndsSingleHandlerBeforeHandoff(t *testing.T) {
	for _, order := range []Ordering{OrderNone, OrderByKey} {
		synctest.Test(t, func(t *testing.T) {
			ctx, revoke := context.WithCancel(t.Context())
			d := &ownedReceipt{assignment: ctx}
			var calls int
			c := NewConsumer(nil, func(hctx context.Context, _ Message) error {
				calls++
				revoke()
				<-hctx.Done()
				if !errors.Is(context.Cause(hctx), ownership.ErrRevoked) || d.acks != 0 {
					t.Fatal("ownership released before handler exit")
				}
				return errors.New("aborted write")
			}, ConsumerConfig{Ordering: order, HandlerTimeout: time.Hour})
			if err := c.process(t.Context(), d); err != nil || calls != 1 || d.acks != 1 || d.nacks != 0 {
				t.Fatal(err, calls, d)
			}
			// A queued delivery can lose ownership before its handler starts.
			next := &ownedReceipt{assignment: ctx}
			if err := c.process(t.Context(), next); err != nil || calls != 1 || next.acks != 1 {
				t.Fatal(err, calls, next)
			}
		})
	}
}

func TestRevokedBatchRetriesItsLiveReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent := t.Context()
		claim, revoke := context.WithCancel(parent)
		lost := &ownedReceipt{assignment: claim, msg: Message{ID: "1"}}
		live := &ownedReceipt{assignment: parent, msg: Message{ID: "2"}}
		sentinel := errors.New("transport failed")
		live.settleErr = sentinel
		var calls int
		c := NewBatchConsumer(nil, func(ctx context.Context, msgs []Message) error {
			calls++
			if len(msgs) != 2 {
				t.Fatal(msgs)
			}
			revoke()
			<-ctx.Done()
			return ctx.Err()
		}, BatchConfig{Ordering: OrderByKey})
		ds := []Delivery{lost, live}
		if err := c.processBatch(parent, ds); !errors.Is(err, sentinel) || lost.acks != 1 || live.acks != 0 || live.nacks != 1 {
			t.Fatal(err, lost, live)
		}
		live.settleErr = nil
		if err := c.processBatch(parent, ds); err != nil || calls != 1 || live.nacks != 2 || lost.acks != 2 {
			t.Fatal(err, calls, live, lost)
		}
	})
}

type withdrawnAtAck struct {
	ownedReceipt
	revoke context.CancelFunc
}

func (d *withdrawnAtAck) Ack(context.Context) error {
	d.revoke()
	return ownership.ErrRevoked
}

func TestOwnershipWithdrawnAtSettlement(t *testing.T) {
	claim, revoke := context.WithCancel(t.Context())
	d := &withdrawnAtAck{assignment: claim, revoke: revoke}
	c := NewConsumer(nil, func(context.Context, Message) error { return nil }, ConsumerConfig{})
	if err := c.process(t.Context(), d); err != nil || d.acks != 1 {
		t.Fatalf("release count %d, err %v", d.acks, err)
	}
	if !errors.Is(releaseIfRevoked(t.Context(), &deliveryStub{}, ownership.ErrRevoked), ownership.ErrRevoked) {
		t.Fatal("lost unsupported settlement error")
	}
}

type revocableReceipt struct {
	deliveryStub
	revoked   chan struct{}
	abandoned int
}

func (r *revocableReceipt) Revoked() <-chan struct{} { return r.revoked }
func (r *revocableReceipt) Abandon(context.Context) error {
	r.abandoned++
	return nil
}

// A RevocableDelivery withdrawn while its handler runs cancels the handler
// and is abandoned, neither acknowledged nor redelivered.
func TestRevocableDeliveryIsAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &revocableReceipt{revoked: make(chan struct{})}
		c := NewConsumer(nil, func(ctx context.Context, _ Message) error {
			close(d.revoked)
			<-ctx.Done()
			return ctx.Err()
		}, ConsumerConfig{HandlerTimeout: time.Hour})
		if err := c.process(t.Context(), d); err != nil || d.abandoned != 1 || d.acks != 0 || d.nacks != 0 {
			t.Fatal(err, d.abandoned, d.acks, d.nacks)
		}
		// A delivery that is never withdrawn settles as usual.
		live := &revocableReceipt{}
		c = NewConsumer(nil, func(context.Context, Message) error { return nil }, ConsumerConfig{})
		if err := c.process(t.Context(), live); err != nil || live.acks != 1 || live.abandoned != 0 {
			t.Fatal(err, live.acks, live.abandoned)
		}
	})
}
