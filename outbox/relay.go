package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/dove"
	"github.com/luminyra/resil"
	"github.com/luminyra/tick"
)

// RelayConfig controls polling, publication retries, and retention.
type RelayConfig struct {
	// Interval is the time between polls. Zero selects 500 milliseconds.
	Interval time.Duration
	// BatchSize limits the number of rows forwarded per poll. Zero selects 100.
	BatchSize int
	// Retention is the lifetime of a forwarded row. Zero selects 24 hours.
	Retention time.Duration
	// Retry configures publication attempts before leaving rows for the next poll.
	Retry resil.Retry
	// Claimer optionally elects one replica to perform each hourly cleanup.
	Claimer tick.Claimer
	// Logger receives scheduler errors. Nil selects slog.Default.
	Logger *slog.Logger
}

// Relay forwards committed outbox messages and removes expired records.
type Relay struct {
	box       *Outbox
	pub       dove.Publisher
	cfg       RelayConfig
	scheduler tick.Scheduler
	setupErr  error
}

// Relay constructs a single-use endpoint. A crash after publication and
// before the forwarding transaction commits can cause redelivery.
func (o *Outbox) Relay(pub dove.Publisher, cfg RelayConfig) *Relay {
	if cfg.Interval == 0 {
		cfg.Interval = 500 * time.Millisecond
	}
	if cfg.Retention == 0 {
		cfg.Retention = 24 * time.Hour
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 100
	}
	r := &Relay{box: o, pub: pub, cfg: cfg}
	if pub == nil || cfg.Interval < 0 || cfg.Retention < 0 || cfg.BatchSize < 0 {
		r.setupErr = errors.New("outbox: invalid relay configuration")
		return r
	}
	r.scheduler.Logger = cfg.Logger
	r.scheduler.Add(
		tick.Job{Name: "outbox.relay", Schedule: tick.Every(cfg.Interval), Overlap: tick.Skip, Run: r.poll},
		tick.Job{Name: "outbox.cleanup", Schedule: tick.Every(time.Hour), Overlap: tick.Skip, Run: r.cleanup},
	)
	return r
}

// Start schedules forwarding and cleanup.
func (r *Relay) Start(ctx context.Context) error {
	if r.setupErr != nil {
		return r.setupErr
	}
	return r.scheduler.Start(ctx)
}

// Shutdown stops polling and drains any active forwarding transaction within ctx.
func (r *Relay) Shutdown(ctx context.Context) error { return r.scheduler.Shutdown(ctx) }

// Close immediately cancels the relay and waits for its jobs to finish.
func (r *Relay) Close() error { return r.scheduler.Close() }

// Wait blocks until the relay stops and all running jobs have exited.
func (r *Relay) Wait() error { return r.scheduler.Wait() }

type record struct {
	seq     int64
	message dove.Message
}

func (r *Relay) poll(ctx context.Context) error {
	// Discover candidate lanes without locking them. A locking ORDER BY over
	// every lane can lock far more rows than LIMIT on MySQL. Acquire just the
	// selected lane by its primary key inside the forwarding transaction.
	query := "SELECT lane FROM " + r.box.table + " WHERE sent IS NULL GROUP BY lane ORDER BY MIN(seq)"
	rows, err := r.box.db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	var lanes []int
	for rows.Next() {
		var lane int
		if err := rows.Scan(&lane); err != nil {
			rows.Close()
			return err
		}
		lanes = append(lanes, lane)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	remaining := r.cfg.BatchSize
	var failures []error
	for _, lane := range lanes {
		n, err := r.forwardLane(ctx, lane, remaining)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures = append(failures, fmt.Errorf("outbox: lane %d: %w", lane, err))
			continue
		}
		remaining -= n
		if remaining == 0 {
			break
		}
	}
	return errors.Join(failures...)
}

func (r *Relay) forwardLane(ctx context.Context, lane, limit int) (int, error) {
	o := r.box
	var opts *sql.TxOptions
	if o.dialect != SQLite {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := o.db.BeginTx(ctx, opts)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if o.dialect == SQLite {
		// A SQLite write transaction is a single-active lease. It spans the
		// publication, and rolls back automatically if the process exits.
		_, err = tx.ExecContext(ctx, "UPDATE "+o.table+"_lanes SET lane=lane WHERE lane=-1")
	} else {
		query := "SELECT lane FROM " + o.table + "_lanes WHERE lane=? FOR UPDATE SKIP LOCKED"
		err = tx.QueryRowContext(ctx, o.bind(query), lane).Scan(&lane)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
	}
	if err != nil {
		return 0, err
	}
	query := "SELECT seq,envelope FROM " + o.table + " WHERE lane=? AND sent IS NULL ORDER BY seq LIMIT ?"
	rows, err := tx.QueryContext(ctx, o.bind(query), lane, limit)
	if err != nil {
		return 0, err
	}
	batch, err := readRecords(rows)
	if err != nil {
		return 0, err
	}
	groups := coll.GroupBy(batch, func(x record) string { return x.message.Key })
	for _, group := range groups {
		for chunk := range coll.From(group).Chunk(r.cfg.BatchSize) {
			msgs := coll.Map(chunk, func(x record) dove.Message { return x.message })
			if err := r.cfg.Retry.Do(ctx, func(ctx context.Context) error { return r.pub.Publish(ctx, msgs...) }); err != nil {
				return 0, err
			}
		}
	}
	// All rows stay locked through publication. Mark only the selected
	// sequence range; another transaction may insert other pending rows.
	if len(batch) > 0 {
		mark := "UPDATE " + o.table + " SET sent=? WHERE lane=? AND seq<=? AND sent IS NULL"
		if _, err := tx.ExecContext(ctx, o.bind(mark), time.Now().UnixNano(), lane, batch[len(batch)-1].seq); err != nil {
			return 0, err
		}
	}
	return len(batch), tx.Commit()
}

func readRecords(rows *sql.Rows) ([]record, error) {
	defer rows.Close()
	var batch []record
	for rows.Next() {
		var row record
		var data []byte
		if err := rows.Scan(&row.seq, &data); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(data, &row.message); err != nil {
			return nil, fmt.Errorf("outbox: decode row %d: %w", row.seq, err)
		}
		batch = append(batch, row)
	}
	return batch, rows.Err()
}

func (r *Relay) cleanup(ctx context.Context) error {
	now := time.Now().UTC()
	if r.cfg.Claimer != nil {
		// Every starts relative to the local scheduler's start. Give replicas
		// with different phases the same key and deadline for this UTC hour.
		hour := now.Truncate(time.Hour)
		won, err := r.cfg.Claimer.Claim(ctx, "outbox.cleanup@"+hour.Format(time.RFC3339), hour.Add(time.Hour))
		if err != nil || !won {
			return err
		}
	}
	o := r.box
	if _, err := o.db.ExecContext(ctx, o.bind("DELETE FROM "+o.table+" WHERE sent<=?"), now.Add(-r.cfg.Retention).UnixNano()); err != nil {
		return err
	}
	_, err := o.db.ExecContext(ctx, o.bind("DELETE FROM "+o.table+"_dedup WHERE expires<=?"), now.UnixNano())
	return err
}
