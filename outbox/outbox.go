// Package outbox stages messages in the transaction that writes application data.
package outbox

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/envelope"
)

// Dialect identifies a supported database engine.
type Dialect string

const (
	// Postgres selects PostgreSQL.
	Postgres Dialect = "postgres"
	// MySQL selects MySQL 8 or later.
	MySQL Dialect = "mysql"
	// SQLite selects SQLite.
	SQLite Dialect = "sqlite"
)

// Config identifies the SQL engine and the table used to stage messages.
//
// Its tags let github.com/luminyra/conf and TOML or JSON decoders fill it.
type Config struct {
	// Table defaults to dove_outbox. Use the same table prefix when applying
	// Schema. It may be qualified by a schema, such as orders.dove_outbox, on
	// PostgreSQL and MySQL; the other tables then share the schema, and the
	// indexes are named after the unqualified name.
	Table string `toml:"table" json:"table" env:"TABLE" default:"dove_outbox" usage:"outbox table name and prefix of its other tables, optionally schema-qualified"`
	// Dialect must match the connection's SQL engine.
	Dialect Dialect `toml:"dialect" json:"dialect" env:"DIALECT" required:"true" usage:"SQL engine: postgres, mysql or sqlite"`
}

// Outbox stores messages and deduplication claims in an application's database.
type Outbox struct {
	db      *sql.DB
	table   string
	dialect Dialect

	mu     sync.Mutex
	relays map[*Relay]struct{} // The started relays that Wake wakes.
}

var identifier = regexp.MustCompile("^[a-zA-Z_][a-zA-Z0-9_]*$")

// New binds an outbox to db. The caller owns the database and applies Schema.
func New(db *sql.DB, cfg Config) (*Outbox, error) {
	if db == nil {
		return nil, errors.New("outbox: missing database")
	}
	switch cfg.Dialect {
	case Postgres, MySQL, SQLite:
	default:
		return nil, fmt.Errorf("outbox: unknown SQL dialect %q", cfg.Dialect)
	}
	if cfg.Table == "" {
		cfg.Table = "dove_outbox"
	}
	if !validTable(cfg.Table) || cfg.Dialect == SQLite && strings.Contains(cfg.Table, ".") {
		return nil, errors.New("outbox: invalid table identifier")
	}
	return &Outbox{db: db, table: cfg.Table, dialect: cfg.Dialect}, nil
}

// validTable accepts an identifier, optionally qualified by a schema.
func validTable(table string) bool {
	schema, name, qualified := strings.Cut(table, ".")
	if !qualified {
		return identifier.MatchString(table)
	}
	return identifier.MatchString(schema) && identifier.MatchString(name)
}

// unqualified returns table without its schema, to name indexes, which
// live in the schema of their table.
func unqualified(table string) string {
	_, name, qualified := strings.Cut(table, ".")
	if !qualified {
		return table
	}
	return name
}

// Wake makes every running relay of this outbox poll now instead of at its
// next Interval, such as right after a transaction that staged messages
// commits. It never blocks: a relay that is polling polls again once it is
// done, and wakes that come in before then make that one poll. Relays of
// other Outbox values, or in other processes, are not woken and find the
// messages at their next poll.
func (o *Outbox) Wake() {
	o.mu.Lock()
	defer o.mu.Unlock()
	for r := range o.relays {
		r.Wake()
	}
}

// register adds or removes a running relay for Wake.
func (o *Outbox) register(r *Relay, running bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !running {
		delete(o.relays, r)
		return
	}
	if o.relays == nil {
		o.relays = make(map[*Relay]struct{})
	}
	o.relays[r] = struct{}{}
}

// Schema returns idempotent DDL for the default dove_outbox table prefix.
// Replace dove_outbox throughout the DDL before migrating a custom table, or
// use the Schema method, which does so. An unsupported dialect returns an
// empty string. The changelog lists the statements that upgrade tables
// created by earlier releases.
func Schema(d Dialect) string {
	stmts := schema(d, "dove_outbox")
	if stmts == nil {
		return ""
	}
	return strings.Join(stmts, ";\n") + ";"
}

// Schema returns the idempotent DDL of this outbox's tables, for its table
// prefix and dialect, one statement per element, as drivers that refuse
// several statements in one call need it.
func (o *Outbox) Schema() []string { return schema(o.dialect, o.table) }

func schema(d Dialect, table string) []string {
	var seq, blob string
	switch d {
	case SQLite:
		seq, blob = "INTEGER PRIMARY KEY AUTOINCREMENT", "BLOB"
	case Postgres:
		seq, blob = "BIGSERIAL PRIMARY KEY", "BYTEA"
	case MySQL:
		seq, blob = "BIGINT AUTO_INCREMENT PRIMARY KEY", "LONGBLOB"
	default:
		return nil
	}
	// The bounded lane table serializes writers sharing a key, and records
	// the relay that holds each lane until its lease expires.
	//
	// PostgreSQL and SQLite index the pending rows alone, by lane and
	// sequence, for discovering lanes and reading a lane's batch, and the
	// forwarded rows by time, for cleanup. MySQL, which lacks partial
	// indexes, reads a lane's batch by (lane,sent,seq) and discovers lanes
	// and cleans up by (sent,dead,lane,seq). It needs the indexes in CREATE
	// TABLE for idempotent migrations.
	indexes, index := "", unqualified(table)
	if d == MySQL {
		indexes = ", INDEX " + index + "_pending(lane,sent,seq), INDEX " + index + "_unsent(sent,dead,lane,seq)"
	}
	stmts := []string{
		"CREATE TABLE IF NOT EXISTS " + table + "_lanes (lane INTEGER PRIMARY KEY, owner VARCHAR(64) NULL, expires BIGINT NOT NULL DEFAULT 0)",
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (seq %s, lane INTEGER NOT NULL, key_hash CHAR(64) NOT NULL DEFAULT '', envelope %s NOT NULL, sent BIGINT NULL, "+
			"attempts INTEGER NOT NULL DEFAULT 0, retry_at BIGINT NOT NULL DEFAULT 0, last_error TEXT NULL, dead BIGINT NULL%s)", table, seq, blob, indexes),
	}
	if d != MySQL {
		stmts = append(stmts,
			"CREATE INDEX IF NOT EXISTS "+index+"_unsent ON "+table+"(lane,seq) WHERE sent IS NULL AND dead IS NULL",
			"CREATE INDEX IF NOT EXISTS "+index+"_sent ON "+table+"(sent)")
	}
	return append(stmts, "CREATE TABLE IF NOT EXISTS "+table+"_dedup (claim_key CHAR(64) PRIMARY KEY, owner VARCHAR(64) NOT NULL, done INTEGER NOT NULL, expires BIGINT NOT NULL)")
}

// bind turns each ? placeholder into $1, $2 and so on for PostgreSQL. A ?
// in a string literal, a quoted identifier or a comment is left alone.
func (o *Outbox) bind(query string) string {
	if o.dialect != Postgres || !strings.Contains(query, "?") {
		return query
	}
	var b strings.Builder
	b.Grow(len(query) + 8)
	n := 0
	for i := 0; i < len(query); i++ {
		c := query[i]
		end := ""
		switch {
		case c == '?':
			n++
			b.WriteString("$" + strconv.Itoa(n))
			continue
		case c == '\'' || c == '"':
			end = string(c)
		case c == '-' && strings.HasPrefix(query[i:], "--"):
			end = "\n"
		case c == '/' && strings.HasPrefix(query[i:], "/*"):
			end = "*/"
		}
		if end == "" {
			b.WriteByte(c)
			continue
		}
		// Copy the quoted text or comment through its end. A doubled quote
		// closes and reopens the quote, which copies it unchanged.
		j := strings.Index(query[i+len(end):], end)
		if j < 0 {
			j = len(query) - i
		} else {
			j += len(end) * 2
		}
		b.WriteString(query[i : i+j])
		i += j - 1
	}
	return b.String()
}

type publisher struct {
	box *Outbox
	tx  *sql.Tx
}

// Publisher returns a publisher that stages messages in tx. Committing tx makes
// them eligible for relay. Rolling it back discards them with the business data.
func (o *Outbox) Publisher(tx *sql.Tx) dove.Publisher { return publisher{o, tx} }

// TxPublisher returns a publisher that stages messages in the transaction
// txOf finds in the publishing context, such as the DB.TxOf method of
// github.com/luminyra/cask. Code that runs in a transaction can then
// publish without being handed the *sql.Tx, and the publisher can be
// wrapped once, such as for tracing. Publish fails when the context carries
// no transaction.
func (o *Outbox) TxPublisher(txOf func(context.Context) *sql.Tx) dove.Publisher {
	return txPublisher{o, txOf}
}

type txPublisher struct {
	box  *Outbox
	txOf func(context.Context) *sql.Tx
}

func (p txPublisher) Publish(ctx context.Context, msgs ...dove.Message) error {
	tx := p.txOf(ctx)
	if tx == nil {
		return errors.New("outbox: no transaction in the context")
	}
	return publisher{p.box, tx}.Publish(ctx, msgs...)
}

// keylessLanes spreads messages without a key over this many lanes after
// the 256 lanes of keyed messages. They need no order, so writers take no
// lane lock for them and relays can forward them in parallel.
const keylessLanes = 16

// route returns the lane and the ordering group of msg. Keyed messages share
// a lane lock and a group with the other messages of their key; a message
// without a key is a group of its own.
func route(msg dove.Message) (lane int, group string, keyed bool) {
	if msg.Key == "" {
		h := sha256.Sum256([]byte("id\x00" + msg.ID))
		return 256 + int(h[0])%keylessLanes, hex.EncodeToString(h[:]), false
	}
	h := sha256.Sum256([]byte(msg.Key))
	return int(h[0]), hex.EncodeToString(h[:]), true
}

// lockLane returns the upsert that write-locks a lane row until the end of
// the transaction, creating the row if needed.
func (o *Outbox) lockLane() string {
	if o.dialect == MySQL {
		return o.bind("INSERT INTO " + o.table + "_lanes(lane) VALUES (?) ON DUPLICATE KEY UPDATE lane=lane")
	}
	return o.bind("INSERT INTO " + o.table + "_lanes(lane) VALUES (?) ON CONFLICT(lane) DO UPDATE SET lane=excluded.lane")
}

// Publish stages msgs in the transaction. It locks the lanes of their keys
// first, in ascending order and each once, so that transactions publishing
// the same keys in a different order within one Publish cannot deadlock.
// Transactions that call Publish several times, each with different keys,
// should do so in a consistent key order.
//
// A message whose DeliverAt is in the future is held in the table until
// then, and the later messages of its key wait behind it, keeping the key's
// order; other keys go on. The relay then publishes it with DeliverAt
// unchanged, now past.
func (p publisher) Publish(ctx context.Context, msgs ...dove.Message) error {
	if p.tx == nil {
		return errors.New("outbox: missing transaction")
	}
	type staged struct {
		lane  int
		group string
		body  []byte
		due   int64
	}
	rows := make([]staged, 0, len(msgs))
	var locks []int
	now := time.Now()
	for _, msg := range msgs {
		if msg.Topic == "" {
			return errors.New("outbox: missing topic")
		}
		msg.ID, msg.Time = envelope.Stamp(msg.ID, msg.Time)
		body, err := encode(msg)
		if err != nil {
			return err
		}
		lane, group, keyed := route(msg)
		if keyed {
			locks = append(locks, lane)
		}
		rows = append(rows, staged{lane, group, body, notBefore(msg.DeliverAt, now)})
	}
	slices.Sort(locks)
	// The upsert holds a write lock until the business transaction ends,
	// so later inserts for this lane cannot commit ahead of these messages.
	// Relays hold the lock only to claim a lane and to settle it, never
	// while they publish.
	for _, lane := range slices.Compact(locks) {
		if _, err := p.tx.ExecContext(ctx, p.box.lockLane(), lane); err != nil {
			return err
		}
	}
	for _, row := range rows {
		if _, err := p.tx.ExecContext(ctx, p.box.bind("INSERT INTO "+p.box.table+"(lane,key_hash,envelope,retry_at) VALUES (?,?,?,?)"), row.lane, row.group, row.body, row.due); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// notBefore returns the retry_at value that holds a message back until
// deliverAt, in Unix nanoseconds, or zero for a message due now. An instant
// beyond the range of int64 nanoseconds, after the year 2262, is held for
// ever.
func notBefore(deliverAt, now time.Time) int64 {
	switch {
	case !deliverAt.After(now):
		return 0
	case deliverAt.After(maxNanos):
		return math.MaxInt64
	}
	return deliverAt.UnixNano()
}

var maxNanos = time.Unix(0, math.MaxInt64)

// stored is the JSON envelope of a staged message. Its field names are
// those that encoding/json gave dove.Message in outbox/v0.1.0, so that rows
// keep their meaning whatever becomes of dove.Message.
type stored struct {
	ID        string            `json:"ID"`
	Topic     string            `json:"Topic"`
	Key       string            `json:"Key"`
	Payload   []byte            `json:"Payload"`
	Headers   map[string]string `json:"Headers"`
	Time      time.Time         `json:"Time"`
	DeliverAt time.Time         `json:"DeliverAt"`
}

func encode(msg dove.Message) ([]byte, error) {
	return json.Marshal(stored(msg))
}

func decode(data []byte) (dove.Message, error) {
	var s stored
	err := json.Unmarshal(data, &s)
	return dove.Message(s), err
}
