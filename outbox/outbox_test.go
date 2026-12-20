package outbox

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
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
	for _, table := range []string{"a;DROP", "a.b.c", ".a", "a.", "a.b;DROP"} {
		if _, err := New(o.db, Config{Dialect: Postgres, Table: table}); err == nil {
			t.Fatalf("accepted %q as identifier", table)
		}
	}
	if _, err := New(o.db, Config{Dialect: SQLite, Table: "main.outbox"}); err == nil {
		t.Fatal("accepted a schema-qualified SQLite table")
	}
	for _, d := range []Dialect{Postgres, MySQL} {
		qualified, err := New(o.db, Config{Dialect: d, Table: "orders.dove_outbox"})
		if err != nil {
			t.Fatal(err)
		}
		ddl := strings.Join(qualified.Schema(), ";")
		for _, want := range []string{"orders.dove_outbox_lanes", "orders.dove_outbox_dedup", "dove_outbox_unsent"} {
			if !strings.Contains(ddl, want) {
				t.Fatalf("%s schema lacks %s: %s", d, want, ddl)
			}
		}
		if strings.Contains(ddl, "INDEX orders.") || strings.Contains(ddl, "EXISTS orders.dove_outbox_unsent") {
			t.Fatalf("%s schema qualifies an index name: %s", d, ddl)
		}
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
	pg := &Outbox{dialect: Postgres}
	for query, want := range map[string]string{
		"a=? AND b='?''?' AND \"c?\"=?":         "a=$1 AND b='?''?' AND \"c?\"=$2",
		"a=? -- b=?\nAND c=? /* d=? */ AND e=?": "a=$1 -- b=?\nAND c=$2 /* d=? */ AND e=$3",
		"a=? AND b='?":                          "a=$1 AND b='?",
		"a=? /* ?":                              "a=$1 /* ?",
	} {
		if got := pg.bind(query); got != want {
			t.Errorf("%q: %q", query, got)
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

// v010Schema is the SQLite DDL of outbox/v0.1.0.
const v010Schema = `CREATE TABLE dove_outbox_lanes (lane INTEGER PRIMARY KEY);
INSERT INTO dove_outbox_lanes(lane) VALUES (-1) ON CONFLICT(lane) DO NOTHING;
CREATE TABLE dove_outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, lane INTEGER NOT NULL, envelope BLOB NOT NULL, sent BIGINT NULL);
CREATE INDEX dove_outbox_pending ON dove_outbox(lane,sent,seq);
CREATE TABLE dove_outbox_dedup (claim_key CHAR(64) PRIMARY KEY, owner VARCHAR(64) NOT NULL, done INTEGER NOT NULL, expires BIGINT NOT NULL);`

// migration upgrades v0.1.0 tables, as the changelog lists for SQLite and
// PostgreSQL.
const migration = `ALTER TABLE dove_outbox_lanes ADD COLUMN owner VARCHAR(64) NULL;
ALTER TABLE dove_outbox_lanes ADD COLUMN expires BIGINT NOT NULL DEFAULT 0;
ALTER TABLE dove_outbox ADD COLUMN key_hash CHAR(64) NOT NULL DEFAULT '';
ALTER TABLE dove_outbox ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE dove_outbox ADD COLUMN retry_at BIGINT NOT NULL DEFAULT 0;
ALTER TABLE dove_outbox ADD COLUMN last_error TEXT NULL;
ALTER TABLE dove_outbox ADD COLUMN dead BIGINT NULL;
DELETE FROM dove_outbox_lanes WHERE lane=-1;
CREATE INDEX IF NOT EXISTS dove_outbox_unsent ON dove_outbox(lane,seq) WHERE sent IS NULL AND dead IS NULL;
CREATE INDEX IF NOT EXISTS dove_outbox_sent ON dove_outbox(sent);
DROP INDEX IF EXISTS dove_outbox_pending;`

// Rows staged by v0.1.0 are forwarded after the migration, in order within
// each lane, as they were before.
func TestMigrationFromV010(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "old.db")+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(v010Schema); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"old-1", "old-2"} {
		body, _ := json.Marshal(dove.Message{ID: id, Topic: "orders"})
		if _, err := db.Exec("INSERT INTO dove_outbox_lanes(lane) VALUES (227) ON CONFLICT DO NOTHING; INSERT INTO dove_outbox(lane,envelope) VALUES (227,?)", body); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(migration); err != nil {
		t.Fatal(err)
	}
	// The migration leaves the indexes that Schema creates.
	indexes := func() string {
		var names string
		if err := db.QueryRow("SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL ORDER BY name)").Scan(&names); err != nil {
			t.Fatal(err)
		}
		return names
	}
	migrated := indexes()
	if _, err := db.Exec(Schema(SQLite)); err != nil {
		t.Fatal("schema after migration", err)
	}
	if got := indexes(); got != migrated || got != "dove_outbox_sent,dove_outbox_unsent" {
		t.Fatalf("indexes %s after migration, %s after Schema", migrated, got)
	}
	o, err := New(db, Config{Dialect: SQLite})
	if err != nil {
		t.Fatal(err)
	}
	tx := begin(t, o)
	if err := o.Publisher(tx).Publish(t.Context(), dove.Message{ID: "new", Topic: "orders", Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var ids []string
	r := o.Relay(relaySinkFunc(func(_ context.Context, ms ...dove.Message) error {
		ids = append(ids, ms[0].ID)
		return nil
	}), RelayConfig{})
	if err := r.poll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if strings.Join(ids, ",") != "old-1,old-2,new" {
		t.Fatal(ids)
	}
}

// An empty key completes the message being handled, with its group escaped.
func TestCompleteTxDefaultsToTheHandledMessage(t *testing.T) {
	o := openOutbox(t)
	handle := dove.Dedup(DedupStore(o), dove.DedupConfig{Group: "shop/eu"})(func(ctx context.Context, m dove.Message) error {
		tx := begin(t, o)
		if err := CompleteTx(ctx, tx, ""); err != nil {
			return err
		}
		return tx.Commit()
	})
	if err := handle(t.Context(), dove.Message{ID: "id/42"}); err != nil {
		t.Fatal(err)
	}
	var done int
	if err := o.db.QueryRow("SELECT done FROM dove_outbox_dedup WHERE claim_key=?", hashedKey("shop%2Feu/id/42")).Scan(&done); err != nil || done != 1 {
		t.Fatal(done, err)
	}
}

// Plain settings carry configuration tags; settings made in code are
// excluded from every source.
func TestConfigTags(t *testing.T) {
	for _, typ := range []reflect.Type{reflect.TypeFor[Config](), reflect.TypeFor[RelayConfig]()} {
		for f := range typ.Fields() {
			env, tomlKey := f.Tag.Get("env"), f.Tag.Get("toml")
			if env == "" || tomlKey == "" || f.Tag.Get("json") != tomlKey || (env == "-") != (tomlKey == "-") {
				t.Errorf("%s.%s tags %q", typ.Name(), f.Name, f.Tag)
			}
		}
	}
	var cfg RelayConfig
	if err := json.Unmarshal([]byte(`{"batch_size":7,"retention":-1,"max_attempts":3}`), &cfg); err != nil || cfg.BatchSize != 7 || cfg.Retention != -1 || cfg.MaxAttempts != 3 {
		t.Fatal(cfg, err)
	}
}

// SQLite reads a lane's batch, and the rows that hold back their keys, from
// the partial index of pending rows, and discovers lanes without scanning
// the table.
func TestQueriesUseIndexes(t *testing.T) {
	o := openOutbox(t)
	for query, index := range map[string]string{
		"SELECT lane FROM dove_outbox WHERE sent IS NULL AND dead IS NULL AND retry_at<=1 GROUP BY lane ORDER BY MIN(seq)": "USING INDEX",
		"SELECT seq FROM dove_outbox WHERE lane=1 AND sent IS NULL AND dead IS NULL ORDER BY seq LIMIT 5":                  "dove_outbox_unsent",
		"SELECT p.seq FROM dove_outbox p LEFT JOIN (SELECT key_hash, MIN(seq) AS held FROM dove_outbox WHERE lane=1 AND sent IS NULL AND dead IS NULL AND retry_at>1 GROUP BY key_hash) w ON w.key_hash=p.key_hash " +
			"WHERE p.lane=1 AND p.sent IS NULL AND p.dead IS NULL AND (w.held IS NULL OR p.seq<w.held) ORDER BY p.seq LIMIT 5": "SEARCH p USING INDEX dove_outbox_unsent",
	} {
		rows, err := o.db.Query("EXPLAIN QUERY PLAN " + query)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		rows.Close()
		if !strings.Contains(strings.Join(plan, "; "), index) {
			t.Errorf("%s: plan %v, want %s", query, plan, index)
		}
	}
}

type unsupportedCounts struct{ sqlWriter }

func (unsupportedCounts) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	return driver.ResultNoRows, nil
}
func TestDedupRequiresRowsAffected(t *testing.T) {
	s := &sqlStore{openOutbox(t)}
	if err := s.complete(t.Context(), unsupportedCounts{}, "id", time.Minute); err == nil || !strings.Contains(err.Error(), "RowsAffected") {
		t.Errorf("unexpected error %v", err)
	}
}

// A claim row that cleanup deletes between Claim's statements frees the
// key: Claim takes it instead of failing the delivery.
func TestClaimAfterTheRowVanishes(t *testing.T) {
	o := openOutbox(t)
	s := DedupStore(o)
	ctx := t.Context()
	if done, err := s.Claim(ctx, "g/1", time.Minute); done || err != nil {
		t.Fatal(done, err)
	}
	vanish := func(ctx context.Context, tx *sql.Tx, id string) {
		if _, err := tx.ExecContext(ctx, o.bind("DELETE FROM dove_outbox_dedup WHERE claim_key=?"), id); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { beforeDoneCheck = func(context.Context, *sql.Tx, string) {} })
	// The row goes once: the second attempt claims the key.
	beforeDoneCheck = func(ctx context.Context, tx *sql.Tx, id string) {
		vanish(ctx, tx, id)
		beforeDoneCheck = func(context.Context, *sql.Tx, string) {}
	}
	if done, err := s.Claim(ctx, "g/1", time.Minute); done || err != nil {
		t.Fatalf("claim after the row vanished: %v %v", done, err)
	}
}
