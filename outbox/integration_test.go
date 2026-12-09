//go:build integration

package outbox

import (
	"context"
	"database/sql"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/dove"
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
			for stmt := range strings.SplitSeq(Schema(test.d), ";") {
				if strings.TrimSpace(stmt) != "" {
					if _, err := db.ExecContext(ctx, stmt); err != nil {
						t.Fatal(stmt, err)
					}
				}
			}
			o, err := New(db, Config{Dialect: test.d})
			if err != nil {
				t.Fatal(err)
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
			close(p.resume)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := r2.poll(ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(p.ids, []string{"b1", "a1", "a2"}) {
				t.Fatal(p.ids)
			}
			for _, key := range []string{"x", "y"} {
				s := DedupStore(o)
				count := 0
				f := dove.Dedup(s, dove.DedupConfig{Group: "g"})(func(ctx context.Context, msg dove.Message) error {
					count++
					tx := begin(t, o)
					defer tx.Rollback()
					if err := CompleteTx(ctx, tx, "g/"+key); err != nil {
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
		})
	}
}
