// Package ownership binds delivery processing to a transport's current assignment.
package ownership

import (
	"context"
	"errors"
)

// ErrRevoked is the cancellation cause for a delivery whose assignment is ending.
var ErrRevoked = errors.New("dove: delivery ownership revoked")

// Claim describes the lifetime of a transport assignment.
// Abandon releases local processing state without committing a broker offset.
//
// Deliveries implement dove.RevocableDelivery instead. Claim remains for
// transports built against earlier releases, which implement
// OwnershipClaim() Claim.
type Claim struct {
	Context context.Context
	Abandon func(context.Context) error
}

// revocable is the method set of dove.RevocableDelivery beyond Delivery.
type revocable interface {
	Revoked() <-chan struct{}
	Abandon(context.Context) error
}

// claim is a delivery's assignment: done closes when it is withdrawn.
type claim struct {
	done    <-chan struct{}
	abandon func(context.Context) error
}

func claimOf(d any) claim {
	switch owned := d.(type) {
	case revocable:
		return claim{owned.Revoked(), owned.Abandon}
	case interface{ OwnershipClaim() Claim }:
		if c := owned.OwnershipClaim(); c.Context != nil {
			return claim{c.Context.Done(), c.Abandon}
		}
	}
	return claim{}
}

func (c claim) withdrawn() bool {
	if c.done == nil {
		return false
	}
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// Abandon releases a withdrawn receipt after the handler has stopped.
func Abandon(ctx context.Context, d any) (bool, error) {
	c := claimOf(d)
	if c.withdrawn() && c.abandon != nil {
		return true, c.abandon(ctx)
	}
	return false, nil
}

// Context cancels processing when any member's assignment is revoked.
func Context[T any](parent context.Context, ds ...T) (context.Context, context.CancelFunc) {
	ctx := parent
	var cancel context.CancelCauseFunc
	var stop chan struct{}
	for _, d := range ds {
		c := claimOf(d)
		if c.done == nil {
			continue
		}
		if cancel == nil {
			ctx, cancel = context.WithCancelCause(parent)
			stop = make(chan struct{})
		}
		if c.withdrawn() {
			cancel(ErrRevoked)
			break
		}
		go func() {
			select {
			case <-c.done:
				cancel(ErrRevoked)
			case <-stop:
			}
		}()
	}
	if cancel == nil {
		return parent, func() {}
	}
	return ctx, func() {
		close(stop)
		cancel(nil)
	}
}
