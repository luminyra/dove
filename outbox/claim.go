package outbox

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"github.com/luminyra/tick"
)

// Claimer returns a tick.Claimer that records its claims in the outbox's
// deduplication table, so that scheduler replicas sharing the database run
// each occurrence once, such as the relay's hourly cleanup through
// RelayConfig.Claimer. It also implements tick.Holder, so that a job with
// Skip overlap and a Timeout does not run on two replicas at once. Claims
// and leases expire by the replicas' clocks, which must agree to well
// within the lifetimes involved. The relay's cleanup removes expired ones.
func (o *Outbox) Claimer() tick.Claimer { return claimer{o} }

type claimer struct{ box *Outbox }

var _ tick.Holder = claimer{}

// Claim records key until expires, unless a live claim holds it. It fails if
// expires has passed by the time the database has answered.
func (c claimer) Claim(ctx context.Context, key string, expires time.Time) (bool, error) {
	if !expires.After(time.Now()) {
		return false, fmt.Errorf("outbox: claim %q expired before it was made", key)
	}
	won, err := c.box.acquire(ctx, hashedKey("tick-claim\x00"+key), rand.Text(), expires)
	if won && !expires.After(time.Now()) {
		// The statement may have run after an earlier winner's claim to the
		// same occurrence expired.
		return false, fmt.Errorf("outbox: claim %q expired while it was made", key)
	}
	return won, err
}

// Hold leases job until expires, unless another live lease holds it.
// release deletes the lease, if it is still this one.
func (c claimer) Hold(ctx context.Context, job string, expires time.Time) (func(context.Context) error, bool, error) {
	o := c.box
	id, owner := hashedKey("tick-hold\x00"+job), rand.Text()
	ok, err := o.acquire(ctx, id, owner, expires)
	if err != nil || !ok {
		return nil, false, err
	}
	release := func(ctx context.Context) error {
		_, err := o.db.ExecContext(ctx, o.bind("DELETE FROM "+o.table+"_dedup WHERE claim_key=? AND owner=?"), id, owner)
		return err
	}
	return release, true, nil
}

// acquire records owner on the row id until expires, inserting it or
// taking over an expired one, and reports whether it did. Each statement is
// atomic: of replicas racing for the row, one inserts it, or one updates the
// expired row and the others find it live.
func (o *Outbox) acquire(ctx context.Context, id, owner string, expires time.Time) (bool, error) {
	table := o.table + "_dedup"
	insert := "INSERT INTO " + table + "(claim_key,owner,done,expires) VALUES (?,?,1,?) ON CONFLICT(claim_key) DO NOTHING"
	if o.dialect == MySQL {
		insert = "INSERT IGNORE INTO " + table + "(claim_key,owner,done,expires) VALUES (?,?,1,?)"
	}
	result, err := o.db.ExecContext(ctx, o.bind(insert), id, owner, expires.UnixNano())
	if err != nil {
		return false, err
	}
	if n, err := result.RowsAffected(); err != nil || n == 1 {
		return n == 1, err
	}
	result, err = o.db.ExecContext(ctx, o.bind("UPDATE "+table+" SET owner=?, done=1, expires=? WHERE claim_key=? AND expires<=?"), owner, expires.UnixNano(), id, time.Now().UnixNano())
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}
