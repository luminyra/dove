//go:build integration

package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/dove"
)

// Two replicas clean up at once while handlers claim expired keys again:
// nobody fails, as a deadlock would make them, no renewed claim is deleted,
// and nothing expired remains.
func TestIntegrationDedupCleanup(t *testing.T) {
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
			o, err := New(db, Config{Dialect: test.d, Table: "dove_cleanup"})
			if err != nil {
				t.Fatal(err)
			}
			drop := func() {
				for _, table := range []string{"", "_lanes", "_dedup"} {
					if _, err := db.Exec("DROP TABLE IF EXISTS dove_cleanup" + table); err != nil {
						t.Error(err)
					}
				}
			}
			drop()
			defer drop()
			for _, stmt := range o.Schema() {
				if _, err := db.ExecContext(t.Context(), stmt); err != nil {
					t.Fatal(err)
				}
			}
			const expired, live = 6000, 2000
			var rows []string
			for i := range expired + live {
				expires := int64(1)
				if i >= expired {
					expires = time.Now().Add(time.Hour).UnixNano()
				}
				rows = append(rows, fmt.Sprintf("('%s','before',1,%d)", hashedKey(fmt.Sprint(i)), expires))
			}
			for chunk := range slices.Chunk(rows, 1000) {
				if _, err := db.ExecContext(t.Context(), "INSERT INTO dove_cleanup_dedup(claim_key,owner,done,expires) VALUES "+strings.Join(chunk, ",")); err != nil {
					t.Fatal(err)
				}
			}
			defer func(batch, keys int) { cleanupBatch, expiredKeys = batch, keys }(cleanupBatch, expiredKeys)
			cleanupBatch, expiredKeys = 200, 1500

			// Handlers hold this key, and cleanup must not wait for it.
			held, err := db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Rollback()
			if _, err := held.ExecContext(t.Context(), o.bind("UPDATE dove_cleanup_dedup SET owner='held' WHERE claim_key=?"), hashedKey("0")); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			store := DedupStore(o)
			var wg sync.WaitGroup
			var mu sync.Mutex
			var renewed []string
			for w := range 6 {
				wg.Go(func() {
					for i := w + 1; i < expired; i += 60 {
						key := fmt.Sprint(i)
						switch done, err := store.Claim(ctx, key, time.Hour); {
						case errors.Is(err, dove.ErrInFlight): // Its row vanished between every try.
						case err != nil || done:
							t.Errorf("claim %s: %v %v", key, done, err)
							return
						default:
							mu.Lock()
							renewed = append(renewed, key)
							mu.Unlock()
						}
					}
				})
			}
			for range 2 {
				wg.Go(func() {
					if err := o.Relay(&capturePublisher{}, RelayConfig{}).cleanup(ctx); err != nil {
						t.Error("cleanup:", err)
					}
				})
			}
			wg.Wait()
			if err := held.Rollback(); err != nil {
				t.Fatal(err)
			}
			for _, key := range renewed {
				var done int
				if err := db.QueryRowContext(ctx, o.bind("SELECT done FROM dove_cleanup_dedup WHERE claim_key=?"), hashedKey(key)).Scan(&done); err != nil || done != 0 {
					t.Fatalf("renewed claim %s: done %d, %v", key, done, err)
				}
			}
			if err := o.Relay(&capturePublisher{}, RelayConfig{}).cleanup(ctx); err != nil {
				t.Fatal(err)
			}
			var left int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dove_cleanup_dedup").Scan(&left); err != nil || left != live+len(renewed) || len(renewed) == 0 {
				t.Fatalf("%d rows left, want %d live and %d renewed: %v", left, live, len(renewed), err)
			}
		})
	}
}
