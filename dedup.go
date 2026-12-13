package dove

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/luminyra/dove/internal/lease"
	"github.com/luminyra/errs"
	"github.com/luminyra/memo"
)

// ErrInFlight indicates a live deduplication lease and carries the code DOVE_IN_FLIGHT.
// A Consumer redelivers it as a protective rejection, outside the MaxAttempts budget.
var ErrInFlight = errs.Sentinel("dove: delivery in flight", errs.Code.Attr("DOVE_IN_FLIGHT"))

// DedupStore records processing leases and completed message IDs.
//
// A store keeps the owner of each lease, which DedupOwner returns for the
// context of Claim, Complete and Release. Complete and Release act only on a
// lease of the same owner, so that a handler whose lease expired and passed
// to another delivery cannot complete or release the new owner's lease.
type DedupStore interface {
	// Claim obtains a lease. It returns true for completed work and ErrInFlight for a live lease.
	Claim(ctx context.Context, key string, lease time.Duration) (done bool, err error)
	// Complete retains the successful outcome for ttl.
	Complete(ctx context.Context, key string, ttl time.Duration) error
	// Release relinquishes an unsuccessful claim.
	Release(ctx context.Context, key string) error
}

// DedupOwner returns the token that identifies the lease of the delivery
// that Dedup is handling, for a DedupStore to record in Claim and compare in
// Complete and Release. It returns an empty string for other contexts.
func DedupOwner(ctx context.Context) string { return lease.Owner(ctx) }

// DedupConfig selects the consumer group and deduplication windows.
type DedupConfig struct {
	// Group is the subscription group. Empty selects the group that the
	// Consumer reports in HandlerInfo, from a DescribedSource; a delivery
	// with neither fails.
	Group string
	// Lease defaults to one minute and should exceed the handler timeout.
	Lease time.Duration
	// TTL is the retention of a completed ID and defaults to 24 hours.
	TTL time.Duration
}

// Dedup skips deliveries completed in Group. It panics for invalid configuration.
// It calls Complete and Release with the handler's context values, but not its
// cancellation, for at most five seconds, so a timed-out attempt still
// releases its lease.
func Dedup(store DedupStore, cfg DedupConfig) Middleware {
	if store == nil || cfg.Lease < 0 || cfg.TTL < 0 {
		panic("dove: invalid deduplication configuration")
	}
	if cfg.Lease == 0 {
		cfg.Lease = time.Minute
	}
	if cfg.TTL == 0 {
		cfg.TTL = 24 * time.Hour
	}
	return func(next Handler) Handler {
		return func(ctx context.Context, msg Message) (result error) {
			if msg.ID == "" {
				return Permanent(errors.New("dove: missing message ID"))
			}
			group := cfg.Group
			if group == "" {
				info, _ := FromContext(ctx)
				if group = info.Group; group == "" {
					return errors.New("dove: deduplication needs a group: set DedupConfig.Group or consume from a source that describes its group")
				}
			}
			key := lease.Key(group, msg.ID)
			ctx = lease.Start(ctx, key, store, cfg.TTL)
			done, err := store.Claim(ctx, key, cfg.Lease)
			if err != nil || done {
				return err
			}
			completed := false
			defer func() {
				if !completed {
					settle, cancel := settleContext(ctx)
					defer cancel()
					if err := store.Release(settle, key); err != nil {
						result = errors.Join(result, err)
					}
				}
			}()
			if err := next(ctx, msg); err != nil {
				return err
			}
			settle, cancel := settleContext(ctx)
			defer cancel()
			result = store.Complete(settle, key, cfg.TTL)
			completed = result == nil
			return result
		}
	}
}

// dedupSettleTimeout bounds Complete and Release after the handler returns.
const dedupSettleTimeout = 5 * time.Second

// settleContext outlives the handler's cancellation, such as its timeout, so
// that a failed attempt still releases its lease for the next delivery. It
// keeps the context values, including the lease owner.
func settleContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), dedupSettleTimeout)
}

type claimState struct {
	owner string
	done  bool
}

type memoryDedup struct {
	mu        sync.Mutex
	cache     *memo.Cache[string, claimState]
	capacity  int
	keys      map[string]*list.Element // nil for a lease; completed IDs are in LRU order
	completed list.List
}

// NewMemoryDedup creates a bounded, single-process deduplication store.
// It evicts the least recently used completed ID when full. An evicted ID can
// be processed again. Live leases are never evicted to make room for other IDs.
func NewMemoryDedup(capacity int) (DedupStore, error) {
	cache, err := memo.New(memo.Config[string, claimState]{Capacity: capacity, Shards: 1})
	if err != nil {
		return nil, err
	}
	return &memoryDedup{cache: cache, capacity: capacity, keys: make(map[string]*list.Element)}, nil
}

func (s *memoryDedup) remove(key string) {
	if el := s.keys[key]; el != nil {
		s.completed.Remove(el)
	}
	delete(s.keys, key)
	s.cache.Delete(key)
}

// Claim acquires a lease or reports a previous completion.
func (s *memoryDedup) Claim(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.cache.Peek(key); ok {
		if v.done {
			s.completed.MoveToBack(s.keys[key])
			return true, nil
		}
		return false, ErrInFlight
	}
	if _, stale := s.keys[key]; stale {
		s.remove(key)
	}
	if len(s.keys) == s.capacity {
		if first := s.completed.Front(); first != nil {
			s.remove(first.Value.(string))
		} else {
			for k := range s.keys {
				if !s.cache.Has(k) {
					s.remove(k)
				}
			}
			if len(s.keys) == s.capacity {
				return false, ErrInFlight
			}
		}
	}
	s.keys[key] = nil
	s.cache.SetWithTTL(key, claimState{owner: lease.Owner(ctx)}, ttl)
	return false, nil
}

// Complete records success for the lease owner.
func (s *memoryDedup) Complete(ctx context.Context, key string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.cache.Peek(key)
	if !ok || v.owner != lease.Owner(ctx) {
		return ErrInFlight
	}
	if !v.done {
		v.done = true
		s.keys[key] = s.completed.PushBack(key)
		s.cache.SetWithTTL(key, v, ttl)
	}
	return nil
}

// Release removes an unfinished claim held by its owner.
func (s *memoryDedup) Release(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.cache.Peek(key); ok && !v.done && v.owner == lease.Owner(ctx) {
		s.remove(key)
	}
	return nil
}
