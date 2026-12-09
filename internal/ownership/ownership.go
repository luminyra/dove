// Package ownership binds delivery processing to a transport's current assignment.
package ownership

import (
	"context"
	"errors"
)

// Revoked is the cancellation cause for a delivery whose assignment is ending.
var Revoked = errors.New("dove: delivery ownership revoked")

// Claim describes the lifetime of a transport assignment.
// Abandon releases local processing state without committing a broker offset.
type Claim struct {
	Context context.Context
	Abandon func(context.Context) error
}

func claimOf(d any) Claim {
	if owned, ok := d.(interface{ OwnershipClaim() Claim }); ok {
		return owned.OwnershipClaim()
	}
	return Claim{}
}

// Abandon releases a withdrawn receipt after the handler has stopped.
func Abandon(ctx context.Context, d any) (bool, error) {
	claim := claimOf(d)
	if claim.Context != nil && claim.Context.Err() != nil && claim.Abandon != nil {
		return true, claim.Abandon(ctx)
	}
	return false, nil
}

// Context cancels processing when any member's assignment is revoked.
func Context[T any](parent context.Context, ds ...T) (context.Context, context.CancelFunc) {
	ctx := parent
	var cancel context.CancelCauseFunc
	var stops []func() bool
	for _, d := range ds {
		claim := claimOf(d)
		if claim.Context == nil {
			continue
		}
		if cancel == nil {
			ctx, cancel = context.WithCancelCause(parent)
		}
		if claim.Context.Err() != nil {
			cancel(Revoked)
			break
		}
		stops = append(stops, context.AfterFunc(claim.Context, func() { cancel(Revoked) }))
	}
	if cancel == nil {
		return parent, func() {}
	}
	return ctx, func() {
		for _, stop := range stops {
			stop()
		}
		cancel(nil)
	}
}
