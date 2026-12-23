package outbox

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/luminyra/coll"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/envelope"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/tick"
)

// RelayConfig controls polling, publication retries, dead letters and retention.
// The tags of its plain settings let github.com/luminyra/conf and TOML or
// JSON decoders fill them; the others are set in code.
type RelayConfig struct {
	// Interval is the time between polls, from the end of one to the start
	// of the next. Zero selects 500 milliseconds. Wake polls at once, and so
	// does the relay itself while a full batch goes out and more rows are
	// due; a poll that publishes less than it fails waits for Interval.
	Interval time.Duration `toml:"interval" json:"interval" env:"INTERVAL" default:"500ms" usage:"time between polls"`
	// BatchSize limits the number of rows forwarded per poll. Zero selects 100.
	BatchSize int `toml:"batch_size" json:"batch_size" env:"BATCH_SIZE" default:"100" usage:"most rows forwarded per poll"`
	// Concurrency is the number of lanes that one relay forwards at the
	// same time within a poll, each lane's messages still one after another
	// in order. Each lane in progress takes a database connection to claim
	// and settle it. Zero selects 1, forwarding the lanes one after another.
	// The rows of a poll are shared among the lanes in progress, so
	// BatchSize stays the limit of the whole poll.
	Concurrency int `toml:"concurrency" json:"concurrency" env:"CONCURRENCY" default:"1" usage:"lanes forwarded in parallel by one relay"`
	// Retention is the lifetime of a forwarded row. Zero selects 24 hours.
	// A negative Retention deletes each row as soon as it is forwarded, for
	// payloads that should not outlive their delivery, such as mail with
	// one-time links, and rows that cannot be decoded, after logging their
	// sequence number, lane and error. Other dead letters kept in the table
	// stay.
	// Deduplication does not depend on forwarded rows.
	Retention time.Duration `toml:"retention" json:"retention" env:"RETENTION" default:"24h" usage:"how long forwarded rows are kept; negative deletes them at once"`
	// Retry configures the publication attempts of one poll, and the wait
	// before a later poll tries a message again: Retry.Backoff of the
	// message's failed polls, at most Retry.MaxDelay, or five minutes when
	// MaxDelay is zero.
	Retry resil.Retry `toml:"-" json:"-" env:"-"`
	// Lease is how long a relay holds a lane it forwards. Another relay takes
	// the lane over once the lease expires, such as after a crash. A relay
	// stops publishing a lane's messages after half the lease, so set it well
	// above the clock difference between replicas. Zero selects 30 seconds.
	Lease time.Duration `toml:"lease" json:"lease" env:"LEASE" default:"30s" usage:"how long a relay holds a lane it forwards"`
	// MaxAttempts is the number of failed polls after which a message is a
	// dead letter. Zero retries transient failures without limit. Failures
	// marked with dove.Permanent or matching errors.ErrUnsupported make a
	// dead letter at once.
	MaxAttempts int `toml:"max_attempts" json:"max_attempts" env:"MAX_ATTEMPTS" usage:"failed polls before a dead letter; zero retries without limit"`
	// DeadLetter receives dead letters, under DeadLetterTopic, with the
	// dove-error, dove-error-code (when the error carries an errs code),
	// dove-original-topic and dove-attempt headers that dove.Consumer sets. Nil keeps a dead letter in the table, with its dead
	// column set and its error in last_error, and logs it; cleanup never
	// removes it. Either way the messages after it are forwarded.
	DeadLetter dove.Publisher `toml:"-" json:"-" env:"-"`
	// DeadLetterTopic maps the original topic to a dead-letter topic. Nil appends ".dlq".
	// With a DeadLetter, Start fails if it maps "topic" to an invalid topic.
	DeadLetterTopic func(topic string) string `toml:"-" json:"-" env:"-"`
	// Claimer optionally elects one replica to perform each hourly cleanup.
	Claimer tick.Claimer `toml:"-" json:"-" env:"-"`
	// Logger receives failed polls, scheduler errors and dead letters. Nil
	// selects slog.Default.
	Logger *slog.Logger `toml:"-" json:"-" env:"-"`
}

// Relay forwards committed outbox messages and removes expired records.
type Relay struct {
	box       *Outbox
	pub       dove.Publisher
	cfg       RelayConfig
	scheduler tick.Scheduler
	setupErr  error
	wake      chan struct{} // Holds one pending wake.
	stop      chan struct{} // Closed when the relay stops polling.
	stopOnce  sync.Once

	// Only one poll runs at a time, and these belong to it.
	backlog    []int     // Lanes that the last poll left with rows due.
	discovered time.Time // When the lanes with rows due were last read.
}

// Relay constructs a single-use endpoint.
//
// A relay claims a lane in a short transaction, writing a lease on the lane
// row, publishes outside any transaction, then marks the results and clears
// the lease in a second short transaction. Business transactions therefore
// wait for a relay only during those two transactions, never during
// publication. Replicas forward different lanes at the same time, and so
// does each relay, up to Concurrency lanes, but one lane at most by one relay
// at a time, keeping the order within a key. Messages without a key have no
// order and are spread over their own lanes.
//
// The relay polls when it starts, then Interval after each poll. Wake, or
// Outbox.Wake, makes it poll at once, such as right after a transaction that
// staged messages commits; polling remains for the messages that other
// processes stage. While more rows are due than BatchSize and they go out,
// polls follow each other without a pause. A message whose DeliverAt is in the future waits in the
// table until then, holding back the later messages of its key.
//
// Delivery is at least once. A crash after publication and before the
// second transaction commits, or a lane taken over after its lease expired,
// can publish the same message ID again. A failed second transaction, such as
// on a dropped database connection, is tried twice more; if it still fails,
// the lane waits for its lease to expire, and the relay that takes it over
// publishes again the messages that were published but not marked. When a key's message fails, only
// that key's later messages wait, for a growing delay; the other keys of the
// lane go on, and the messages already published are marked as forwarded.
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
	if cfg.Lease == 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 1
	}
	if cfg.DeadLetterTopic == nil {
		cfg.DeadLetterTopic = func(topic string) string { return topic + ".dlq" }
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	r := &Relay{box: o, pub: pub, cfg: cfg, wake: make(chan struct{}, 1), stop: make(chan struct{})}
	if pub == nil || cfg.Interval < 0 || cfg.BatchSize < 0 || cfg.Lease < 0 || cfg.MaxAttempts < 0 || cfg.Concurrency < 0 {
		r.setupErr = errors.New("outbox: invalid relay configuration")
		return r
	}
	if err := cfg.Retry.Validate(); err != nil {
		r.setupErr = fmt.Errorf("outbox: invalid relay configuration: %w", err)
		return r
	}
	if cfg.DeadLetter != nil && !validDestination(cfg.DeadLetterTopic("topic")) {
		r.setupErr = errors.New("outbox: invalid dead-letter topic")
		return r
	}
	r.scheduler.Logger = cfg.Logger
	r.scheduler.Add(
		// One run polls until the relay stops, so that Wake can cut the
		// wait between polls short.
		tick.Job{Name: "outbox.relay", Schedule: &atStart{}, Overlap: tick.Skip, Run: r.run},
		// Clean up once at startup too, so that a relay that never lives
		// through a full hour still removes expired rows.
		tick.Job{Name: "outbox.cleanup", Schedule: &atStart{next: tick.Every(time.Hour)}, Overlap: tick.Skip, Run: r.cleanup},
	)
	return r
}

// atStart runs a schedule's job right after the scheduler starts, then
// follows next, if any.
type atStart struct {
	started atomic.Bool
	next    tick.Schedule
}

func (s *atStart) Next(after time.Time) time.Time {
	if s.started.CompareAndSwap(false, true) {
		return after.Add(time.Nanosecond)
	}
	if s.next == nil {
		return time.Time{}
	}
	return s.next.Next(after)
}

// Start schedules forwarding and cleanup. The relay polls at once, then
// Interval after each poll, or sooner when woken or with rows left over.
func (r *Relay) Start(ctx context.Context) error {
	if r.setupErr != nil {
		return r.setupErr
	}
	return r.scheduler.Start(ctx)
}

// Shutdown stops polling and drains any active forwarding within ctx.
func (r *Relay) Shutdown(ctx context.Context) error {
	r.halt()
	return r.scheduler.Shutdown(ctx)
}

// Close immediately cancels the relay and waits for its jobs to finish.
func (r *Relay) Close() error {
	r.halt()
	return r.scheduler.Close()
}

func (r *Relay) halt() { r.stopOnce.Do(func() { close(r.stop) }) }

// Wake makes the relay poll now instead of at its next Interval, such as
// right after the transaction that staged messages commits. It never
// blocks: during a poll, the relay polls again once it is done, and wakes
// that come in before then make that one poll. A relay that is not running
// polls once when it starts, as it does anyway. Outbox.Wake wakes every
// running relay of an outbox.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// run polls until the relay stops: at once, then Interval after each poll,
// when woken, or without a pause when the poll left a backlog. A poll's failure is logged and the next poll follows as
// usual; a lane whose publisher panics fails like any other.
func (r *Relay) run(ctx context.Context) error {
	r.box.register(r, true)
	defer r.box.register(r, false)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-r.stop: // Shutdown and Close stop the relay before its context.
			return nil
		case <-timer.C:
		case <-r.wake:
			r.backlog = nil // Look for the lane that the wake is about.
		}
		select {
		case <-r.stop:
			return nil
		default:
		}
		if err := r.poll(ctx); err != nil && ctx.Err() == nil {
			r.cfg.Logger.ErrorContext(ctx, "outbox: relay poll failed", "job", "outbox.relay", "error", err)
		}
		// A wake that came in during the poll is still pending and cuts
		// this wait short.
		if len(r.backlog) > 0 {
			timer.Reset(0)
		} else {
			timer.Reset(r.cfg.Interval)
		}
	}
}

// Wait blocks until the relay stops and all running jobs have exited.
func (r *Relay) Wait() error { return r.scheduler.Wait() }

// maxBackoff caps the wait between failed polls when Retry.MaxDelay is zero.
const maxBackoff = 5 * time.Minute

// settleTimeout bounds each transaction that records a lane's results, which
// runs even when the relay is stopping so that published rows are marked.
const settleTimeout = 5 * time.Second

// settleRetry tries a failed settlement again a few times, such as after a
// dropped connection, before leaving the lane to expire with its lease.
var settleRetry = resil.Retry{Attempts: 3, Delay: 100 * time.Millisecond, Retryable: func(err error) bool { return !errors.Is(err, errLeaseLost) }}

// errLeaseLost reports a settlement that committed after the lane's lease
// had passed to another relay.
var errLeaseLost = errors.New("outbox: lane lease expired during publication; another relay may have published the same messages")

// maxError bounds the bytes of an error message stored in last_error.
const maxError = 1024

type record struct {
	seq      int64
	lane     int
	group    string
	attempts int
	data     []byte
}

// outcome is what a relay learned about one row while it held the lane.
type outcome struct {
	seq      int64
	attempts int
	err      error
	// forwarded rows went to the publisher or to DeadLetter, dead rows stay
	// in the table, and the other failed rows wait until retry.
	forwarded, dead bool
	retry           time.Time
}

// poll forwards up to BatchSize rows, those of the backlog that the poll
// before it left, or else of every lane with rows due. Discovery reads all
// pending rows, so a relay working off a long backlog looks for other lanes
// only once an Interval.
func (r *Relay) poll(ctx context.Context) error {
	lanes := r.backlog
	r.backlog = nil
	if len(lanes) == 0 || time.Since(r.discovered) >= r.cfg.Interval {
		var err error
		if lanes, err = r.discover(ctx); err != nil {
			return err
		}
	}
	var err error
	r.backlog, err = r.forwardLanes(ctx, lanes)
	return err
}

// discover returns the lanes with rows due, without locking them. Each one is
// claimed by its primary key afterwards.
func (r *Relay) discover(ctx context.Context) ([]int, error) {
	r.discovered = time.Now()
	query := "SELECT lane FROM " + r.box.table + " WHERE sent IS NULL AND dead IS NULL AND retry_at<=? GROUP BY lane ORDER BY MIN(seq)"
	rows, err := r.box.db.QueryContext(ctx, r.box.bind(query), r.discovered.UnixNano())
	if err != nil {
		return nil, err
	}
	var lanes []int
	for rows.Next() {
		var lane int
		if err := rows.Scan(&lane); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		lanes = append(lanes, lane)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return lanes, nil
}

// laneResult reports a lane forwarded by forwardLanes.
type laneResult struct {
	lane, limit int
	// done rows were forwarded or became dead letters; sent ones were
	// published, and failed ones were not.
	done, sent, failed int
	more               bool // The lane has more rows that this poll had no room or time for.
	err                error
}

// forwardLanes forwards lanes in their order, up to Concurrency at a time,
// sharing BatchSize rows among them: each lane may take an equal part of the
// rows not yet given to the lanes in progress, all of them when it is the
// only one left, and what a lane does not forward goes back to the others.
//
// It returns the lanes with rows left over, to forward without waiting for
// Interval: the lanes it did not get to, then those that had more rows than
// it took. It returns none when it published less than it failed, so that a
// relay whose broker or database is down waits between polls, and so that
// permanent failures do not run through the table.
func (r *Relay) forwardLanes(ctx context.Context, lanes []int) ([]int, error) {
	results := make(chan laneResult)
	remaining, inflight, next := r.cfg.BatchSize, 0, 0
	var failures []error
	var partial []int
	sent, failed := 0, 0
	for {
		for inflight < r.cfg.Concurrency && next < len(lanes) && remaining > 0 && ctx.Err() == nil {
			share := min(r.cfg.Concurrency-inflight, len(lanes)-next)
			limit := (remaining + share - 1) / share
			remaining -= limit
			inflight++
			lane := lanes[next]
			next++
			go func() {
				var res laneResult
				if p := errs.Recover(func() { res, res.err = r.forwardLane(ctx, lane, limit) }); p != nil {
					res = laneResult{failed: 1, err: p}
				}
				res.lane, res.limit = lane, limit
				results <- res
			}()
		}
		if inflight == 0 {
			break
		}
		res := <-results
		inflight--
		remaining += res.limit - res.done
		sent += res.sent
		failed += res.failed
		if res.more && res.sent > res.failed {
			partial = append(partial, res.lane)
		}
		if res.err != nil && ctx.Err() == nil {
			failures = append(failures, fmt.Errorf("outbox: lane %d: %w", res.lane, res.err))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var backlog []int
	if sent > failed {
		backlog = append(slices.Clone(lanes[next:]), partial...)
	}
	return backlog, errors.Join(failures...)
}

// forwardLane claims lane, publishes up to limit of its rows and records the
// results. An error of the database counts as a failed row.
func (r *Relay) forwardLane(ctx context.Context, lane, limit int) (laneResult, error) {
	owner, _ := envelope.Stamp("", time.Time{})
	claimed := time.Now()
	batch, err := r.claim(ctx, lane, limit, owner, claimed)
	if err != nil {
		return laneResult{failed: 1}, err
	}
	if len(batch) == 0 {
		return laneResult{}, nil
	}
	// Publish before the lease can expire, leaving the rest of it as a
	// margin for clocks and for the settling transaction.
	pubCtx, cancel := context.WithDeadline(ctx, claimed.Add(r.cfg.Lease/2))
	defer cancel()
	results, failures := r.publish(pubCtx, batch)
	res := laneResult{more: len(batch) == limit || len(results) < len(batch)}
	for _, row := range results {
		if row.forwarded || row.dead {
			res.done++
		}
		if row.err == nil {
			res.sent++
		} else {
			res.failed++
		}
	}
	// Settle even when the relay is stopping, each attempt within its own
	// time limit.
	err = settleRetry.Do(context.WithoutCancel(ctx), func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, settleTimeout)
		defer cancel()
		return r.settle(ctx, lane, owner, results)
	})
	if err != nil {
		// Rows that were published but not marked go out again: not at once.
		res.sent, res.failed = 0, res.failed+res.sent
		return res, err
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	return res, errors.Join(failures...)
}

// claim leases lane to owner and reads its next rows, skipping the keys that
// wait for a retry. It returns no rows when another relay holds the lease,
// or when business transactions keep the lane locked for longer than the
// larger of Interval and one second.
func (r *Relay) claim(ctx context.Context, lane, limit int, owner string, now time.Time) ([]record, error) {
	o := r.box
	var opts *sql.TxOptions
	if o.dialect != SQLite {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := o.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Waiting for the lane lock queues the relay behind the business
	// transactions writing to the lane, so that a busy lane is still
	// claimed. Holding it, the relay sees every row committed ahead of it,
	// and no lower sequence number can commit later.
	lockCtx, cancel := context.WithTimeout(ctx, max(r.cfg.Interval, time.Second))
	defer cancel()
	if _, err := tx.ExecContext(lockCtx, o.lockLane(), lane); err != nil {
		if lockCtx.Err() != nil && ctx.Err() == nil {
			return nil, nil
		}
		return nil, err
	}
	nanos := now.UnixNano()
	result, err := tx.ExecContext(ctx, o.bind("UPDATE "+o.table+"_lanes SET owner=?, expires=? WHERE lane=? AND expires<=?"), owner, now.Add(r.cfg.Lease).UnixNano(), lane, nanos)
	if err != nil {
		return nil, err
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return nil, err
	}
	// A row that waits, for a retry or for its DeliverAt, holds back itself
	// and the later rows of its key; the earlier rows of the key and the rows
	// of other keys fill the batch.
	query := "SELECT p.seq,p.key_hash,p.attempts,p.envelope FROM " + o.table + " p LEFT JOIN (" +
		"SELECT key_hash, MIN(seq) AS held FROM " + o.table + " WHERE lane=? AND sent IS NULL AND dead IS NULL AND retry_at>? GROUP BY key_hash" +
		") w ON w.key_hash=p.key_hash WHERE p.lane=? AND p.sent IS NULL AND p.dead IS NULL AND (w.held IS NULL OR p.seq<w.held) ORDER BY p.seq LIMIT ?"
	rows, err := tx.QueryContext(ctx, o.bind(query), lane, nanos, lane, limit)
	if err != nil {
		return nil, err
	}
	batch, err := readRecords(rows)
	if err != nil || len(batch) == 0 {
		return nil, err
	}
	for i := range batch {
		batch[i].lane = lane
	}
	return batch, tx.Commit()
}

// publish forwards each key's rows in order, the keys in the order of their
// first rows. A failure holds back the rest of its own key only. It stops at
// ctx's deadline, leaving the remaining rows untouched. The row in flight at
// the deadline counts as a failed attempt only when it was the first, which
// had the whole of the time; any later row was cut short by the rows before
// it, and failing it would make a dead letter of a slow but working broker.
func (r *Relay) publish(ctx context.Context, batch []record) ([]outcome, []error) {
	groups := slices.SortedFunc(maps.Values(coll.GroupBy(batch, func(x record) string { return x.group })),
		func(a, b []record) int { return cmp.Compare(a[0].seq, b[0].seq) })
	var results []outcome
	var failures []error
	for _, group := range groups {
		for _, row := range group {
			if ctx.Err() != nil {
				return results, failures
			}
			res := r.forward(ctx, row)
			if res.err != nil && ctx.Err() != nil && (!errors.Is(context.Cause(ctx), context.DeadlineExceeded) || len(results) > 0) {
				// The relay is stopping, or the rows before this one used up
				// the time: record nothing about it.
				return results, failures
			}
			results = append(results, res)
			if res.err != nil {
				failures = append(failures, fmt.Errorf("row %d: %w", row.seq, res.err))
			}
			if !res.forwarded && !res.dead {
				break
			}
		}
	}
	return results, failures
}

// forward publishes one row and decides what becomes of it.
func (r *Relay) forward(ctx context.Context, row record) outcome {
	res := outcome{seq: row.seq, attempts: row.attempts + 1}
	msg, err := decode(row.data)
	if err != nil {
		// No publisher can take what cannot be decoded. Without retention
		// the row goes too, as its payload may be sensitive.
		res.err = fmt.Errorf("outbox: decode row %d: %w", row.seq, err)
		if r.cfg.Retention < 0 {
			r.cfg.Logger.ErrorContext(ctx, "outbox: undecodable row deleted", "seq", row.seq, "lane", row.lane, "err", res.err)
			res.forwarded = true
			return res
		}
		res.dead = true
		r.cfg.Logger.ErrorContext(ctx, "outbox: dead letter kept in the table", "seq", row.seq, "lane", row.lane, "err", res.err)
		return res
	}
	res.err = r.cfg.Retry.Do(ctx, func(ctx context.Context) error { return r.pub.Publish(ctx, msg) })
	if res.err == nil {
		res.forwarded = true
		return res
	}
	permanent := resil.IsStop(res.err) || errors.Is(res.err, errors.ErrUnsupported)
	if !permanent && (r.cfg.MaxAttempts == 0 || res.attempts < r.cfg.MaxAttempts) {
		res.retry = time.Now().Add(r.backoff(res.attempts))
		return res
	}
	log := r.cfg.Logger.With("seq", row.seq, "topic", msg.Topic, "message_id", msg.ID, "attempt", res.attempts, "err", res.err)
	if r.cfg.DeadLetter == nil {
		log.ErrorContext(ctx, "outbox: dead letter kept in the table")
		res.dead = true
		return res
	}
	dl := msg
	dl.Headers = maps.Clone(msg.Headers)
	if dl.Headers == nil {
		dl.Headers = make(map[string]string)
	}
	dl.Headers["dove-error"] = errorHeader(res.err.Error())
	if code, ok := errs.Code.From(res.err); ok {
		dl.Headers["dove-error-code"] = code
	}
	dl.Headers["dove-original-topic"] = msg.Topic
	dl.Headers["dove-attempt"] = strconv.Itoa(res.attempts)
	dl.Topic = r.cfg.DeadLetterTopic(msg.Topic)
	if err := r.cfg.Retry.Do(ctx, func(ctx context.Context) error { return r.cfg.DeadLetter.Publish(ctx, dl) }); err != nil {
		log.ErrorContext(ctx, "outbox: dead-letter publish failed", "dead_letter_err", err)
		res.err = errors.Join(res.err, fmt.Errorf("outbox: dead-letter publish: %w", err))
		res.retry = time.Now().Add(r.backoff(res.attempts))
		return res
	}
	log.WarnContext(ctx, "outbox: message dead-lettered", "dead_letter_topic", dl.Topic)
	res.forwarded = true
	return res
}

func (r *Relay) backoff(attempts int) time.Duration {
	retry := r.cfg.Retry
	if retry.MaxDelay == 0 {
		retry.MaxDelay = maxBackoff
	}
	return retry.Backoff(attempts)
}

// settle records the results of a claim and clears the lease. When the lease
// was lost, it still marks what was forwarded, so that it is not forwarded
// again, and leaves the other rows to the relay that holds the lane now.
func (r *Relay) settle(ctx context.Context, lane int, owner string, results []outcome) error {
	o := r.box
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, o.bind("UPDATE "+o.table+"_lanes SET owner=NULL, expires=0 WHERE lane=? AND owner=?"), lane, owner)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	owned := n == 1
	now := time.Now().UnixNano()
	var sent []any
	for _, res := range results {
		var query string
		var args []any
		switch {
		case res.forwarded && (res.err == nil || r.cfg.Retention < 0):
			sent = append(sent, res.seq)
			continue
		case res.forwarded:
			query, args = "UPDATE "+o.table+" SET sent=?, attempts=?, last_error=? WHERE seq=? AND sent IS NULL", []any{now, res.attempts, errorText(res.err), res.seq}
		case !owned:
			continue
		case res.dead:
			query, args = "UPDATE "+o.table+" SET dead=?, attempts=?, retry_at=0, last_error=? WHERE seq=? AND sent IS NULL", []any{now, res.attempts, errorText(res.err), res.seq}
		default:
			query, args = "UPDATE "+o.table+" SET attempts=?, retry_at=?, last_error=? WHERE seq=? AND sent IS NULL", []any{res.attempts, res.retry.UnixNano(), errorText(res.err), res.seq}
		}
		if _, err := tx.ExecContext(ctx, o.bind(query), args...); err != nil {
			return err
		}
	}
	// Mark exactly the published rows, or delete them without retention, a
	// bounded number per statement.
	for seqs := range slices.Chunk(sent, markLimit) {
		mark, args := "UPDATE "+o.table+" SET sent=? WHERE", []any{now, lane}
		if r.cfg.Retention < 0 {
			mark, args = "DELETE FROM "+o.table+" WHERE", []any{lane}
		}
		mark += " lane=? AND sent IS NULL AND seq IN (?" + strings.Repeat(",?", len(seqs)-1) + ")"
		if _, err := tx.ExecContext(ctx, o.bind(mark), append(args, seqs...)...); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if !owned {
		return errLeaseLost
	}
	return nil
}

func errorText(err error) string {
	s := err.Error()
	if len(s) > maxError {
		s = strings.ToValidUTF8(s[:maxError], "")
	}
	return s
}

// markLimit bounds the sequence numbers that one statement marks, well
// below the bind parameter limits of SQLite, MySQL and Postgres.
const markLimit = 500

func readRecords(rows *sql.Rows) ([]record, error) {
	var batch []record
	for rows.Next() {
		var row record
		if err := rows.Scan(&row.seq, &row.group, &row.attempts, &row.data); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		batch = append(batch, row)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return batch, nil
}

func (r *Relay) cleanup(ctx context.Context) error {
	now := time.Now().UTC()
	if r.cfg.Claimer != nil {
		// Every(time.Hour) fires on the UTC hour on every replica. Name the
		// claim after the scheduled hour rather than the clock, which may
		// read just before the hour after a small adjustment.
		hour := scheduled(ctx, now).Truncate(time.Hour)
		won, err := r.cfg.Claimer.Claim(ctx, "outbox.cleanup@"+hour.Format(time.RFC3339), hour.Add(time.Hour))
		if err != nil || !won {
			return err
		}
	}
	o := r.box
	// Dead letters kept in the table have no sent time and stay.
	if err := o.deleteBatches(ctx, o.table, "seq", "sent", now.Add(-r.cfg.Retention).UnixNano()); err != nil {
		return err
	}
	return o.deleteExpired(ctx, now.UnixNano())
}

// cleanupBatch bounds the rows that one cleanup statement deletes, so that
// each statement holds its locks briefly.
var cleanupBatch = 1000

// deleteBatches deletes the rows of table whose column is at most limit, a
// bounded number per statement in the order of the primary key, until none
// is left. MySQL limits a DELETE directly; PostgreSQL and SQLite, which lack
// DELETE ... LIMIT, select the keys of each batch in a subquery.
func (o *Outbox) deleteBatches(ctx context.Context, table, key, column string, limit int64) error {
	query := "DELETE FROM " + table + " WHERE " + column + "<=? ORDER BY " + key + " LIMIT ?"
	if o.dialect != MySQL {
		query = "DELETE FROM " + table + " WHERE " + key + " IN (SELECT " + key + " FROM " + table + " WHERE " + column + "<=? ORDER BY " + key + " LIMIT ?)"
	}
	for {
		result, err := o.db.ExecContext(ctx, o.bind(query), limit, cleanupBatch)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n < int64(cleanupBatch) {
			return err
		}
	}
}

// expiredKeys bounds the keys of expired claims that deleteExpired holds in
// memory at a time.
var expiredKeys = 50_000

// deleteExpired deletes the claims that expired by now. No index leads to
// them, as one would slow down every claim for an hourly cleanup, so it reads
// their keys in one pass over the table, without locks, and then deletes them
// by primary key, a bounded number per transaction. It leaves a row that is
// locked, by another replica's cleanup or by a handler claiming the key
// again, to the next cleanup, so it neither waits for others nor deadlocks
// with them.
func (o *Outbox) deleteExpired(ctx context.Context, now int64) error {
	for {
		rows, err := o.db.QueryContext(ctx, o.bind("SELECT claim_key FROM "+o.table+"_dedup WHERE expires<=? LIMIT ?"), now, expiredKeys)
		if err != nil {
			return err
		}
		keys, err := readKeys(rows)
		if err != nil {
			return err
		}
		slices.Sort(keys)
		deleted := 0
		for chunk := range slices.Chunk(keys, cleanupBatch) {
			n, err := o.deleteClaims(ctx, chunk, now)
			if err != nil {
				return err
			}
			deleted += n
		}
		// Without progress, others hold every row that was read.
		if len(keys) < expiredKeys || deleted == 0 {
			return nil
		}
	}
}

// deleteClaims deletes those of the claims that are still expired and that
// nobody has locked, and returns their number.
func (o *Outbox) deleteClaims(ctx context.Context, keys []string, now int64) (int, error) {
	var opts *sql.TxOptions
	if o.dialect != SQLite {
		// MySQL's repeatable read would lock the gaps of keys that are gone.
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := o.db.BeginTx(ctx, opts)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	where, args := expiredAmong(keys, now)
	if o.dialect != SQLite { // SQLite has one writer at a time, and no row locks.
		// Not a subquery of the DELETE: MySQL merges it and then waits for
		// the rows that SKIP LOCKED is to leave out.
		rows, err := tx.QueryContext(ctx, o.bind("SELECT claim_key FROM "+o.table+"_dedup"+where+" ORDER BY claim_key FOR UPDATE SKIP LOCKED"), args...)
		if err != nil {
			return 0, err
		}
		if keys, err = readKeys(rows); err != nil || len(keys) == 0 {
			return 0, err
		}
		where, args = expiredAmong(keys, now)
	}
	result, err := tx.ExecContext(ctx, o.bind("DELETE FROM "+o.table+"_dedup"+where), args...)
	if err != nil {
		return 0, err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(n), tx.Commit()
}

// expiredAmong returns the condition for the claims of keys that expired by
// now, and its arguments.
func expiredAmong(keys []string, now int64) (string, []any) {
	args := make([]any, 0, len(keys)+1)
	for _, key := range keys {
		args = append(args, key)
	}
	return " WHERE claim_key IN (?" + strings.Repeat(",?", len(keys)-1) + ") AND expires<=?", append(args, now)
}

func readKeys(rows *sql.Rows) ([]string, error) {
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		keys = append(keys, key)
	}
	return keys, errors.Join(rows.Err(), rows.Close())
}

// scheduled returns the instant a scheduled run was due, or now outside one.
func scheduled(ctx context.Context, now time.Time) time.Time {
	for _, a := range tick.LogAttrs(ctx) {
		if a.Key == "scheduled" {
			return a.Value.Time().UTC()
		}
	}
	return now
}

// validDestination mirrors dove's check of a consumer's dead-letter topic.
// It and errorHeader are copied because outbox depends on a released dove,
// which has no package that shares them.
func validDestination(s string) bool {
	return s != "" && !strings.ContainsAny(s, "*> \t\r\n\x00") && !slices.Contains(strings.Split(s, "."), "")
}

// errorHeader mirrors dove's sanitizing of a dead letter's dove-error header:
// CR, LF and NUL, such as errors.Join's newlines, become spaces, and the value
// is cut to at most 1 KiB.
func errorHeader(s string) string {
	const limit = 1024
	var b strings.Builder
	b.Grow(min(len(s), limit))
	for _, r := range s {
		if r == '\r' || r == '\n' || r == 0 {
			r = ' '
		}
		if b.Len()+utf8.RuneLen(r) > limit {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}
