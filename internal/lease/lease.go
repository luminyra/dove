// Package lease carries the owner of a deduplication claim through a handler.
package lease

import (
	"context"
	"crypto/rand"
	"strings"
	"time"
)

type contextKey struct{}
type claim struct {
	owner string
	key   string
	store any
	ttl   time.Duration
}

// Start creates a context identifying a single delivery's claim of key.
func Start(ctx context.Context, key string, store any, ttl time.Duration) context.Context {
	return context.WithValue(ctx, contextKey{}, claim{rand.Text(), key, store, ttl})
}

// ClaimKey returns the key of the claim, empty outside a deduplicated handler.
func ClaimKey(ctx context.Context) string {
	c, _ := ctx.Value(contextKey{}).(claim)
	return c.key
}

// Owner returns the claim token available to the store and transaction helpers.
func Owner(ctx context.Context) string {
	c, _ := ctx.Value(contextKey{}).(claim)
	return c.owner
}

// Store returns the store and completion retention selected for this delivery.
func Store(ctx context.Context) (any, time.Duration) {
	c, _ := ctx.Value(contextKey{}).(claim)
	return c.store, c.ttl
}

// Key encodes group and ID without delimiter collisions.
func Key(group, id string) string {
	group = strings.ReplaceAll(group, "%", "%25")
	return strings.ReplaceAll(group, "/", "%2F") + "/" + id
}
