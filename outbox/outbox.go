// Package outbox stages messages in the transaction that writes application data.
package outbox

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"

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
type Config struct {
	// Table defaults to dove_outbox. Use the same table prefix when applying Schema.
	Table string
	// Dialect must match the connection's SQL engine.
	Dialect Dialect
}

// Outbox stores messages and deduplication claims in an application's database.
type Outbox struct {
	db      *sql.DB
	table   string
	dialect Dialect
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
	if !identifier.MatchString(cfg.Table) {
		return nil, errors.New("outbox: invalid table identifier")
	}
	return &Outbox{db: db, table: cfg.Table, dialect: cfg.Dialect}, nil
}

// Schema returns idempotent DDL for the default dove_outbox table prefix.
// Replace dove_outbox throughout the DDL before migrating a custom table.
// An unsupported dialect returns an empty string.
func Schema(d Dialect) string {
	var seq, blob, seed string
	switch d {
	case SQLite:
		seq, blob = "INTEGER PRIMARY KEY AUTOINCREMENT", "BLOB"
		seed = "INSERT INTO dove_outbox_lanes(lane) VALUES (-1) ON CONFLICT(lane) DO NOTHING"
	case Postgres:
		seq, blob = "BIGSERIAL PRIMARY KEY", "BYTEA"
		seed = "INSERT INTO dove_outbox_lanes(lane) VALUES (-1) ON CONFLICT(lane) DO NOTHING"
	case MySQL:
		seq, blob = "BIGINT AUTO_INCREMENT PRIMARY KEY", "LONGBLOB"
		seed = "INSERT INTO dove_outbox_lanes(lane) VALUES (-1) ON DUPLICATE KEY UPDATE lane=-1"
	default:
		return ""
	}
	// The bounded lane table serializes writers and relays sharing a key.
	// MySQL needs the indexes in CREATE TABLE for idempotent migrations.
	indexes := ""
	extra := "CREATE INDEX IF NOT EXISTS dove_outbox_pending ON dove_outbox(lane,sent,seq);"
	if d == MySQL {
		indexes = ", INDEX dove_outbox_pending(lane,sent,seq)"
		extra = ""
	}
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS dove_outbox_lanes (lane INTEGER PRIMARY KEY);\n%s;\n"+
		"CREATE TABLE IF NOT EXISTS dove_outbox (seq %s, lane INTEGER NOT NULL, envelope %s NOT NULL, sent BIGINT NULL%s);\n%s\n"+
		"CREATE TABLE IF NOT EXISTS dove_outbox_dedup (claim_key CHAR(64) PRIMARY KEY, owner VARCHAR(64) NOT NULL, done INTEGER NOT NULL, expires BIGINT NOT NULL);", seed, seq, blob, indexes, extra)
}

func (o *Outbox) bind(query string) string {
	if o.dialect != Postgres {
		return query
	}
	i := 0
	return regexpPlaceholders.ReplaceAllStringFunc(query, func(string) string {
		i++
		return "$" + strconv.Itoa(i)
	})
}

var regexpPlaceholders = regexp.MustCompile(`\?`)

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

func (p publisher) Publish(ctx context.Context, msgs ...dove.Message) error {
	if p.tx == nil {
		return errors.New("outbox: missing transaction")
	}
	for _, msg := range msgs {
		if msg.Topic == "" {
			return errors.New("outbox: missing topic")
		}
		msg.ID, msg.Time = envelope.Stamp(msg.ID, msg.Time)
		body, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		lane := int(sha256.Sum256([]byte(msg.Key))[0])
		// The upsert holds a write lock until the business transaction ends,
		// so later inserts for this lane cannot commit ahead of this message.
		lock := "INSERT INTO " + p.box.table + "_lanes(lane) VALUES (?) ON CONFLICT(lane) DO UPDATE SET lane=excluded.lane"
		if p.box.dialect == MySQL {
			lock = "INSERT INTO " + p.box.table + "_lanes(lane) VALUES (?) ON DUPLICATE KEY UPDATE lane=lane"
		}
		if _, err := p.tx.ExecContext(ctx, p.box.bind(lock), lane); err != nil {
			return err
		}
		if _, err := p.tx.ExecContext(ctx, p.box.bind("INSERT INTO "+p.box.table+"(lane,envelope) VALUES (?,?)"), lane, body); err != nil {
			return err
		}
	}
	return ctx.Err()
}
