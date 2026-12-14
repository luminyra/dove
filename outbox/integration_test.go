//go:build integration

package outbox

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/dove"
	"github.com/luminyra/tick"
)

type capturePublisher struct {
	first  chan struct{}
	resume chan struct{}
	mu     sync.Mutex
	ids    []string
}

func (p *capturePublisher) Publish(ctx context.Context, msgs ...dove.Message) error {
	for _, msg := range msgs {
		if msg.ID == "a1" && p.first != nil {
			close(p.first)
			select {
			case <-p.resume:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		p.mu.Lock()
		p.ids = append(p.ids, msg.ID)
		p.mu.Unlock()
	}
	return nil
}

func TestIntegrationRelaysAndDedup(t *testing.T) {
	for _, test := range []struct {
		d           Dialect
		driver, env string
	}{{Postgres, "pgx", "POSTGRES_DSN"}, {MySQL, "mysql", "MYSQL_DSN"}} {
		t.Run(string(test.d), func(t *testing.T) {
			dsn := os.Getenv(test.env)
			if dsn == "" {
				t.Skip("set " + test.env + " or run make integration-outbox")
			}
			db, err := sql.Open(test.driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			o, err := New(db, Config{Dialect: test.d})
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				for _, stmt := range o.Schema() {
					if _, err := db.ExecContext(ctx, stmt); err != nil {
						t.Fatal(stmt, err)
					}
				}
			}
			tx := begin(t, o)
			if err := o.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", Key: "a", ID: "a1"}, dove.Message{Topic: "orders", Key: "a", ID: "a2"}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			p := &capturePublisher{first: make(chan struct{}), resume: make(chan struct{})}
			r1, r2 := o.Relay(p, RelayConfig{}), o.Relay(p, RelayConfig{})
			done := make(chan error, 1)
			go func() { done <- r1.poll(ctx) }()
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-p.first:
			}
			// A different lane stays available while the first replica holds lane a.
			tx = begin(t, o)
			if err := o.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", Key: "b", ID: "b1"}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := r2.poll(ctx); err != nil {
				t.Fatal(err)
			}
			// The first replica holds a lease on lane a, not a lock: a business
			// transaction writing to lane a commits while it publishes.
			writeCtx, cancelWrite := context.WithTimeout(ctx, 2*time.Second)
			tx = begin(t, o)
			if err := o.Publisher(tx).Publish(writeCtx, dove.Message{Topic: "orders", Key: "a", ID: "a3"}); err != nil {
				t.Fatal("business write blocked by publication:", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			cancelWrite()
			close(p.resume)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := r2.poll(ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(p.ids, []string{"b1", "a1", "a2", "a3"}) {
				t.Fatal(p.ids)
			}
			// A crashed relay's lane is taken over once its lease expires.
			tx = begin(t, o)
			if err := o.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", Key: "c", ID: "c1"}, dove.Message{Topic: "orders", ID: "free"}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			lane := laneOf("c")
			if batch, err := r1.claim(ctx, lane, 10, "crashed", time.Now().Add(-time.Minute)); err != nil || len(batch) != 1 {
				t.Fatal(batch, err)
			}
			if err := r2.poll(ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(p.ids[4:], []string{"c1", "free"}) {
				t.Fatal(p.ids)
			}
			// Permanent failures are kept as dead letters without a publisher
			// for them, and no longer hold back their key.
			tx = begin(t, o)
			if err := o.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", Key: "d", ID: "poison"}, dove.Message{Topic: "orders", Key: "d", ID: "d2"}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			poison := o.Relay(relaySinkFunc(func(ctx context.Context, ms ...dove.Message) error {
				if ms[0].ID == "poison" {
					return dove.Permanent(errors.New("no such subject"))
				}
				return p.Publish(ctx, ms...)
			}), RelayConfig{})
			if err := poison.poll(ctx); err == nil {
				t.Fatal("dead letter not reported")
			}
			var lastError string
			if err := db.QueryRowContext(ctx, o.bind("SELECT last_error FROM dove_outbox WHERE dead IS NOT NULL AND sent IS NULL AND key_hash=?"), keyHash("d")).Scan(&lastError); err != nil || lastError != "no such subject" {
				t.Fatal(lastError, err)
			}
			if p.ids[len(p.ids)-1] != "d2" {
				t.Fatal(p.ids)
			}
			// A message due later waits in the table with the later messages
			// of its key, and its earlier messages go on.
			due := time.Now().Add(1500 * time.Millisecond)
			tx = begin(t, o)
			if err := o.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", Key: "e", ID: "e1"}, dove.Message{Topic: "orders", Key: "e", ID: "e2", DeliverAt: due},
				dove.Message{Topic: "orders", Key: "e", ID: "e3"}, dove.Message{Topic: "orders", ID: "e-free", DeliverAt: due}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			later := &capturePublisher{}
			delayed := o.Relay(later, RelayConfig{})
			if err := delayed.poll(ctx); err != nil || !slices.Equal(later.ids, []string{"e1"}) {
				t.Fatal(later.ids, err)
			}
			time.Sleep(time.Until(due))
			if err := delayed.poll(ctx); err != nil || !slices.Equal(later.ids, []string{"e1", "e2", "e3", "e-free"}) {
				t.Fatal(later.ids, err)
			}
			// A relay forwards several lanes at once, each in order, and polls
			// at once when woken.
			woken := &capturePublisher{}
			parallel := o.Relay(woken, RelayConfig{Interval: time.Hour, Concurrency: 4})
			if err := parallel.Start(ctx); err != nil {
				t.Fatal(err)
			}
			defer parallel.Close()
			var want []string
			tx = begin(t, o)
			for _, key := range keysInLanes(6) {
				for i := range 3 {
					id := key + "/" + string(rune('0'+i))
					want = append(want, id)
					if err := o.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", Key: key, ID: id}); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			o.Wake()
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				woken.mu.Lock()
				n := len(woken.ids)
				woken.mu.Unlock()
				if n == len(want) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("woken relay forwarded %d of %d", n, len(want))
				}
			}
			woken.mu.Lock()
			got := slices.Clone(woken.ids)
			woken.mu.Unlock()
			for _, key := range keysInLanes(6) {
				var order []string
				for _, id := range got {
					if strings.HasPrefix(id, key+"/") {
						order = append(order, id)
					}
				}
				if !slices.Equal(order, []string{key + "/0", key + "/1", key + "/2"}) {
					t.Fatal(key, order)
				}
			}
			if err := parallel.Close(); err != nil {
				t.Fatal(err)
			}
			// Two transactions publishing the same keys in opposite orders
			// lock their lanes in one order and do not deadlock.
			keys := []string{"a", "b"} // Lanes 202 and 62.
			var wg sync.WaitGroup
			for i := range 2 {
				wg.Go(func() {
					first, second := keys[i], keys[1-i]
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer tx.Rollback()
					if err := o.Publisher(tx).Publish(ctx, dove.Message{Topic: "orders", Key: first}, dove.Message{Topic: "orders", Key: second}); err != nil {
						t.Error(err)
						return
					}
					time.Sleep(100 * time.Millisecond)
					if err := tx.Commit(); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			// Cleanup deletes expired rows in batches, with the DELETE form
			// of each dialect, and keeps dead letters.
			defer func(n int) { cleanupBatch = n }(cleanupBatch)
			cleanupBatch = 2
			execRelaySQL(t, o, "UPDATE dove_outbox SET sent=1 WHERE sent IS NOT NULL")
			if err := o.Relay(p, RelayConfig{}).cleanup(ctx); err != nil {
				t.Fatal(err)
			}
			var forwarded int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dove_outbox WHERE sent IS NOT NULL").Scan(&forwarded); err != nil || forwarded != 0 {
				t.Fatal(forwarded, err)
			}
			for _, key := range []string{"x", "y"} {
				s := DedupStore(o)
				count := 0
				f := dove.Dedup(s, dove.DedupConfig{Group: "g"})(func(ctx context.Context, msg dove.Message) error {
					count++
					tx := begin(t, o)
					defer tx.Rollback()
					ckey := "g/" + key
					if key == "y" {
						ckey = "" // The message being handled.
					}
					if err := CompleteTx(ctx, tx, ckey); err != nil {
						return err
					}
					return tx.Commit()
				})
				for range 2 {
					if err := f(ctx, dove.Message{ID: key}); err != nil {
						t.Fatal(err)
					}
				}
				if count != 1 {
					t.Fatalf("processed %s %d times", key, count)
				}
			}
			// The Claimer's claims and leases go to one of two racing
			// replicas, with the conflict handling of each dialect.
			execRelaySQL(t, o, "DELETE FROM dove_outbox_dedup")
			soon := time.Now().Add(time.Minute)
			var claims, holds atomic.Int32
			var releases [8]func(context.Context) error
			for i := range releases {
				wg.Go(func() {
					c := o.Claimer()
					if won, err := c.Claim(ctx, "job@1", soon); err != nil {
						t.Error(err)
					} else if won {
						claims.Add(1)
					}
					release, ok, err := c.(tick.Holder).Hold(ctx, "job", soon)
					if err != nil {
						t.Error(err)
					} else if ok {
						holds.Add(1)
						releases[i] = release
					}
				})
			}
			wg.Wait()
			if claims.Load() != 1 || holds.Load() != 1 {
				t.Fatalf("%d claims, %d holds", claims.Load(), holds.Load())
			}
			for _, release := range releases {
				if release != nil {
					if err := release(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			execRelaySQL(t, o, "UPDATE dove_outbox_dedup SET expires=1")
			c := o.Claimer()
			if won, err := c.Claim(ctx, "job@1", soon); err != nil || !won {
				t.Fatal("expired claim kept", won, err)
			}
			if _, ok, err := c.(tick.Holder).Hold(ctx, "job", soon); err != nil || !ok {
				t.Fatal("released lease kept", ok, err)
			}
		})
	}
}

func keyHash(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}
