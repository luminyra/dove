package outbox

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/lease"
)

type sqlStore struct{ box *Outbox }

// DedupStore creates a durable store for dove.Dedup backed by the outbox database.
func DedupStore(o *Outbox) dove.DedupStore { return &sqlStore{o} }

// CompleteTx records successful handling in the same transaction as the
// application's changes. Call it from a handler wrapped in dove.Dedup using
// DedupStore, pass the handler context, and roll back tx on any error.
// An empty key selects the message being handled, which is what a handler
// almost always means. Otherwise the key is the group, with '%' and '/'
// escaped as %25 and %2F, a slash, and the original message ID.
func CompleteTx(ctx context.Context, tx *sql.Tx, key string) error {
	s, ttl := lease.Store(ctx)
	store, ok := s.(*sqlStore)
	if !ok || tx == nil {
		return errors.New("outbox: CompleteTx requires a transaction and a SQL deduplication handler context")
	}
	if key == "" {
		key = lease.ClaimKey(ctx)
	}
	return store.complete(ctx, tx, key, ttl)
}

func hashedKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}

// claimAttempts bounds the times Claim tries to take a key whose row
// vanishes between its statements, as cleanup deletes a claim the moment it
// expires.
const claimAttempts = 3

// beforeDoneCheck runs before Claim reads whether a held claim is done; tests
// delete the row there.
var beforeDoneCheck = func(context.Context, *sql.Tx, string) {}

// Claim takes key or reports whether it is done. A row that vanishes before
// Claim reads it frees the key, and Claim tries again; a row that vanishes
// every time is reported as dove.ErrInFlight, which redelivers the message.
func (s *sqlStore) Claim(ctx context.Context, key string, duration time.Duration) (bool, error) {
	o := s.box
	table := o.table + "_dedup"
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	id, owner := hashedKey(key), lease.Owner(ctx)
	insert := "INSERT INTO " + table + "(claim_key,owner,done,expires) VALUES (?,?,0,?) ON CONFLICT(claim_key) DO NOTHING"
	if o.dialect == MySQL {
		insert = "INSERT IGNORE INTO " + table + "(claim_key,owner,done,expires) VALUES (?,?,0,?)"
	}
	for range claimAttempts {
		now := time.Now()
		expires := now.Add(duration).UnixNano()
		result, err := tx.ExecContext(ctx, o.bind(insert), id, owner, expires)
		if err != nil {
			return false, err
		}
		if n, err := result.RowsAffected(); err != nil {
			return false, err
		} else if n != 0 {
			return false, tx.Commit()
		}
		result, err = tx.ExecContext(ctx, o.bind("UPDATE "+table+" SET owner=?,done=0,expires=? WHERE claim_key=? AND expires<=?"), owner, expires, id, now.UnixNano())
		if err != nil {
			return false, err
		}
		if n, err := result.RowsAffected(); err != nil {
			return false, err
		} else if n != 0 {
			return false, tx.Commit()
		}
		beforeDoneCheck(ctx, tx, id)
		var done int
		err = tx.QueryRowContext(ctx, o.bind("SELECT done FROM "+table+" WHERE claim_key=?"), id).Scan(&done)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			continue
		case err != nil:
			return false, err
		case done == 0:
			return false, dove.ErrInFlight
		}
		return true, tx.Commit()
	}
	return false, dove.ErrInFlight
}

type sqlWriter interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *sqlStore) complete(ctx context.Context, w sqlWriter, key string, ttl time.Duration) error {
	o := s.box
	table := o.table + "_dedup"
	now := time.Now()
	id, owner := hashedKey(key), lease.Owner(ctx)
	result, err := w.ExecContext(ctx, o.bind("UPDATE "+table+" SET done=1, expires=? WHERE claim_key=? AND owner=? AND done=0 AND expires>?"), now.Add(ttl).UnixNano(), id, owner, now.UnixNano())
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n != 0 {
		return nil
	}
	// The handler may already have committed CompleteTx. A later owner or
	// expired completion must never validate a stale handler's transaction.
	var done int
	err = w.QueryRowContext(ctx, o.bind("SELECT done FROM "+table+" WHERE claim_key=? AND owner=? AND expires>?"), id, owner, now.UnixNano()).Scan(&done)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && done == 0) {
		return dove.ErrInFlight
	}
	return err
}

func (s *sqlStore) Complete(ctx context.Context, key string, ttl time.Duration) error {
	return s.complete(ctx, s.box.db, key, ttl)
}

func (s *sqlStore) Release(ctx context.Context, key string) error {
	o := s.box
	_, err := o.db.ExecContext(ctx, o.bind("DELETE FROM "+o.table+"_dedup WHERE claim_key=? AND owner=? AND done=0"), hashedKey(key), lease.Owner(ctx))
	return err
}
