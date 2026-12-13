package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	_ "modernc.org/sqlite"
)

func openOutbox(t *testing.T) *Outbox {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "orders.db")+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(Schema(SQLite)); err != nil {
		t.Fatal(err)
	}
	o, err := New(db, Config{Dialect: SQLite})
	if err != nil {
		t.Fatal(err)
	}
	return o
}
func begin(t *testing.T, o *Outbox) *sql.Tx {
	t.Helper()
	tx, err := o.db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	return tx
}

func TestSchemaAndConfig(t *testing.T) {
	o := openOutbox(t)
	if _, err := New(nil, Config{Dialect: SQLite}); err == nil {
		t.Fatal("accepted missing database")
	}
	if _, err := New(o.db, Config{}); err == nil || Schema("") != "" {
		t.Fatal("accepted unknown dialect")
	}
	if _, err := New(o.db, Config{Dialect: SQLite, Table: "a;DROP"}); err == nil {
		t.Fatal("accepted SQL as identifier")
	}
	for _, d := range []Dialect{SQLite, Postgres, MySQL} {
		if !strings.Contains(Schema(d), "dove_outbox_dedup") {
			t.Fatal(d)
		}
		custom, err := New(o.db, Config{Dialect: d, Table: "tenant_outbox"})
		if err != nil || custom.table != "tenant_outbox" {
			t.Fatal(custom, err)
		}
		want := "a=? AND b=?"
		if d == Postgres {
			want = "a=$1 AND b=$2"
		}
		if got := custom.bind("a=? AND b=?"); got != want {
			t.Fatal(got)
		}
	}
	if _, err := o.db.Exec(Schema(SQLite)); err != nil {
		t.Fatal("second migration", err)
	}
}

func TestPublisherSharesBusinessTransaction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		ctx := t.Context()
		if err := o.Publisher(nil).Publish(ctx); err == nil {
			t.Fatal("missing transaction")
		}
		tx := begin(t, o)
		p := o.Publisher(tx)
		msg := dove.Message{Topic: "orders", Key: "region/42", Payload: []byte{0, 255}, Headers: map[string]string{"id": "42"}, DeliverAt: time.Now().Add(time.Hour)}
		if err := p.Publish(ctx, msg); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := o.db.QueryRow("SELECT COUNT(*) FROM dove_outbox").Scan(&count); err != nil || count != 0 {
			t.Fatal(count, err)
		}
		if err := p.Publish(ctx, msg); !errors.Is(err, sql.ErrTxDone) {
			t.Fatal(err)
		}
		tx = begin(t, o)
		p = o.Publisher(tx)
		if err := p.Publish(ctx, dove.Message{}); err == nil {
			t.Fatal("missing topic")
		}
		invalid := msg
		invalid.Time = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
		if err := p.Publish(ctx, invalid); err == nil {
			t.Fatal("invalid time")
		}
		if err := p.Publish(ctx, msg); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		var wire []byte
		if err := o.db.QueryRow("SELECT envelope FROM dove_outbox").Scan(&wire); err != nil {
			t.Fatal(err)
		}
		var got dove.Message
		if err := json.Unmarshal(wire, &got); err != nil || len(got.ID) != 36 || got.ID[14] != '7' || !got.Time.Equal(time.Now()) || got.Key != msg.Key || string(got.Payload) != string(msg.Payload) || got.Headers["id"] != "42" || !got.DeliverAt.Equal(msg.DeliverAt) {
			t.Fatalf("%+v %v", got, err)
		}
		// Exercise SQL failures without changing the business transaction API.
		if _, err := o.db.Exec("DROP TABLE dove_outbox"); err != nil {
			t.Fatal(err)
		}
		tx = begin(t, o)
		if err := o.Publisher(tx).Publish(ctx, msg); err == nil {
			t.Fatal("missing message table")
		}
	})
}

type txKey struct{}

func TestTxPublisherFindsTheContextTransaction(t *testing.T) {
	o := openOutbox(t)
	p := o.TxPublisher(func(ctx context.Context) *sql.Tx {
		tx, _ := ctx.Value(txKey{}).(*sql.Tx)
		return tx
	})
	msg := dove.Message{Topic: "orders", Key: "a"}
	if err := p.Publish(t.Context(), msg); err == nil || !strings.Contains(err.Error(), "no transaction") {
		t.Fatalf("outside a transaction: %v", err)
	}
	tx := begin(t, o)
	if err := p.Publish(context.WithValue(t.Context(), txKey{}, tx), msg); err != nil {
		t.Fatal(err)
	}
	var staged int
	if err := tx.QueryRow("SELECT COUNT(*) FROM dove_outbox").Scan(&staged); err != nil || staged != 1 {
		t.Fatalf("staged %d, %v", staged, err)
	}
}

func TestSQLLeaseAndTransactionalCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		s := DedupStore(o)
		ctx := t.Context()
		if _, err := o.db.Exec("CREATE TABLE orders(id TEXT PRIMARY KEY)"); err != nil {
			t.Fatal(err)
		}
		cfg := dove.DedupConfig{Group: "shop/eu", Lease: time.Minute, TTL: time.Hour}
		const key = "shop%2Feu/id/42"
		msg := dove.Message{ID: "id/42"}
		var old context.Context
		simulated := errors.New("rollback after marking")
		handle := func(commit bool) dove.Handler {
			return dove.Dedup(s, cfg)(func(ctx context.Context, m dove.Message) error {
				old = ctx
				if done, err := s.Claim(ctx, key, time.Minute); done || !errors.Is(err, dove.ErrInFlight) {
					t.Fatalf("second claim %v %v", done, err)
				}
				tx := begin(t, o)
				defer tx.Rollback()
				if _, err := tx.ExecContext(ctx, "INSERT INTO orders VALUES (?)", m.ID); err != nil {
					return err
				}
				if err := CompleteTx(ctx, tx, key); err != nil {
					return err
				}
				if !commit {
					return simulated
				}
				return tx.Commit()
			})
		}
		if err := handle(false)(ctx, msg); !errors.Is(err, simulated) {
			t.Fatal(err)
		}
		if err := handle(true)(ctx, msg); err != nil {
			t.Fatal(err)
		}
		if err := handle(true)(ctx, msg); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := o.db.QueryRow("SELECT COUNT(*) FROM orders").Scan(&n); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		if got, err := s.Claim(ctx, key, time.Minute); !got || err != nil {
			t.Fatal(got, err)
		}
		time.Sleep(time.Hour)
		if got, err := s.Claim(ctx, key, time.Minute); got || err != nil {
			t.Fatal(got, err)
		}
		if err := s.Complete(old, key, time.Hour); !errors.Is(err, dove.ErrInFlight) {
			t.Fatal(err)
		}
		if err := s.Release(old, key); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Claim(ctx, key, time.Minute); !errors.Is(err, dove.ErrInFlight) {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		if got, err := s.Claim(ctx, key, time.Minute); got || err != nil {
			t.Fatal(got, err)
		}
		if err := s.Release(ctx, key); err != nil {
			t.Fatal(err)
		}
		if err := CompleteTx(ctx, nil, key); err == nil {
			t.Fatal("missing context")
		}
		if err := s.Complete(ctx, key, time.Hour); !errors.Is(err, dove.ErrInFlight) {
			t.Fatal(err)
		}
		if _, err := o.db.Exec("DROP TABLE dove_outbox_dedup"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Claim(ctx, key, time.Minute); err == nil {
			t.Fatal("missing schema")
		}
		if err := s.Complete(ctx, key, time.Minute); err == nil {
			t.Fatal("missing schema")
		}
		if err := s.Release(ctx, key); err == nil {
			t.Fatal("missing schema")
		}
		c, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := s.Claim(c, key, time.Minute); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
