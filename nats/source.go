package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/envelope"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const leaseTTL = 30 * time.Second
const scanInterval = 50 * time.Millisecond

// maxIdleWait caps the wait between passes over idle partitions, each of
// which claims, pulls and releases every partition.
const maxIdleWait = time.Second

// maxRetryWait caps the wait between pulls that failed transiently.
const maxRetryWait = 5 * time.Second

// metaRecheck is how long a missing metadata bucket is taken as missing. A
// rejection by another replica creates it, so the absence is not kept for
// ever, but redeliveries in a burst cost one lookup.
const metaRecheck = time.Second

// unanswered is how long the client waits for the answer to a pull that asks
// only for messages already there. The server answers such a pull at once,
// also when there are none.
const unanswered = time.Second

// A pull of a deleted consumer goes unanswered, as it does during an outage,
// so the source then asks whether the consumer exists: at most once per
// goneInterval, and again after goneConfirm before it takes the consumer for
// deleted, in case a server that is starting answered too early.
const (
	goneInterval = 5 * time.Second
	goneConfirm  = time.Second
)

// Source pulls messages from durable JetStream consumers. Close releases its
// local receipts and partition claims while retaining server-side offsets.
type Source struct {
	cfg       Config
	consumers []jetstream.Consumer
	// grant, when set, stands in for consumers, meta and leases.
	grant        *grantPull
	meta, leases jetstream.KeyValue
	metaMu       sync.Mutex
	// metaAbsent is when the metadata bucket was last found missing; a
	// redelivery within metaRecheck of it skips the lookup.
	metaAbsent time.Time
	replicas   int
	owner      string
	ctx        context.Context
	stop       context.CancelCauseFunc
	done       chan struct{}
	pull       chan struct{}
	next       int
	// goneChecked is when a consumer was last looked up; pull guards it.
	goneChecked time.Time
	// mu guards active only; no network request runs while it is held.
	mu      sync.Mutex
	active  map[*delivery]struct{}
	close   func() error
	onClose func()
}

// NewSubscription opens the subscription sub on the stream of cfg. It
// ignores the deprecated Topic, Group and Durable of cfg.
func NewSubscription(cfg Config, sub Subscription) (*Source, error) {
	cfg.Topic, cfg.Group, cfg.Durable = sub.Topic, sub.Group, sub.Durable
	return newSource(context.Background(), cfg, nil, true)
}

// NewSource opens a subscription using cfg.Topic, cfg.Group and cfg.Durable.
//
// Deprecated: Use NewSubscription, which takes them in a Subscription.
func NewSource(cfg Config) (*Source, error) {
	return newSource(context.Background(), cfg, nil, true)
}

// newSource names an unpartitioned consumer after its group and subject when
// readable is set, and after their digest otherwise, as Broker.Subscribe does.
func newSource(ctx context.Context, cfg Config, stream *jetstream.StreamConfig, readable bool) (*Source, error) {
	if err := cfg.validateSource(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	s := &Source{cfg: cfg, pull: make(chan struct{}, 1), done: make(chan struct{}), active: make(map[*delivery]struct{})}
	if stream == nil && cfg.Partitions > 0 {
		info, err := cfg.JS.Stream(ctx, cfg.Stream)
		if err != nil {
			return nil, err
		}
		stream = &info.CachedInfo().Config
	}
	if stream != nil {
		s.replicas = stream.Replicas
	}
	if cfg.Partitions > 0 {
		var err error
		s.leases, err = cfg.JS.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "DOVE_LEASE_" + token(cfg.Stream)[:16], TTL: leaseTTL, Replicas: s.replicas})
		if err != nil {
			return nil, err
		}
		s.owner, _ = envelope.Stamp("", time.Time{})
	}
	for i := range max(1, cfg.Partitions) {
		subject := cfg.Topic
		if cfg.Partitions > 0 {
			subject += "." + strconv.Itoa(i)
		}
		if stream != nil && !containsSubject(stream, subject) {
			return nil, unavailable("stream")
		}
		var cc jetstream.ConsumerConfig
		if cfg.Consumer != nil {
			cfg.Consumer(&cc)
		}
		cc.Durable, cc.FilterSubject, cc.FilterSubjects = "dove_"+token(cfg.Group, subject), subject, nil
		cc.AckPolicy, cc.AckWait = jetstream.AckExplicitPolicy, cfg.AckWait
		switch {
		case cfg.Partitions > 0:
			cc.MaxAckPending = 1
		case cfg.Durable != "":
			cc.Durable = cfg.Durable
		case readable:
			cc.Durable = durableName(cfg.Group, subject)
		}
		if err := checkFilter(ctx, cfg.JS, cfg.Stream, cc.Durable, subject); err != nil {
			return nil, err
		}
		c, err := cfg.JS.CreateOrUpdateConsumer(ctx, cfg.Stream, cc)
		if err != nil {
			return nil, err
		}
		s.consumers = append(s.consumers, c)
	}
	s.ctx, s.stop = context.WithCancelCause(context.Background())
	s.close = sync.OnceValue(s.shutdown)
	go s.maintain()
	return s, nil
}

func (cfg *Config) validateSource() error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if cfg.Topic == "" || cfg.Group == "" {
		return errors.New("dove/nats: topic and group are required")
	}
	if cfg.Durable != "" && (cfg.Partitions > 0 || len(cfg.Durable) > maxDurable || strings.ContainsAny(cfg.Durable, invalidDurable)) {
		return fmt.Errorf("dove/nats: invalid durable %q; it cannot contain whitespace, '.', '*', '>', '/' or '\\', exceed %d bytes, or name partitioned consumers", cfg.Durable, maxDurable)
	}
	return nil
}

// invalidDurable lists the characters JetStream refuses in consumer names.
const invalidDurable = ">*. /\\\t\r\n"

// maxDurable is the longest consumer name the server accepts; derived names
// stay within readableDurable bytes.
const (
	maxDurable      = 255
	readableDurable = 64
)

// durableName derives the default consumer name of group on subject: both
// names spelled in characters JetStream accepts, '*' as "any", '>' as "all"
// and other punctuation such as '.' as '-', cut to fit, then a digest of the
// exact pair, so that names that read alike stay distinct.
func durableName(group, subject string) string {
	sum := token(group, subject)[:8]
	name := clean(group) + "_" + clean(subject)
	if limit := readableDurable - len(sum) - 1; len(name) > limit {
		name = name[:limit]
	}
	return name + "_" + sum
}

func clean(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r == '*':
			b.WriteString("any")
		case r == '>':
			b.WriteString("all")
		case r == '_' || r == '-' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	return b.String()
}

// checkFilter refuses to point an existing durable at another subject, which
// CreateOrUpdateConsumer would do silently, moving the durable's other
// subscribers along with it.
func checkFilter(ctx context.Context, js jetstream.JetStream, stream, durable, subject string) error {
	c, err := js.Consumer(ctx, stream, durable)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	cc := c.CachedInfo().Config
	filters := cc.FilterSubjects
	if cc.FilterSubject != "" {
		filters = append([]string{cc.FilterSubject}, filters...)
	}
	if slices.Equal(filters, []string{subject}) {
		return nil
	}
	return fmt.Errorf("dove/nats: durable %q on stream %q filters %q, not %q; set Config.Durable to another name or delete that consumer", durable, stream, strings.Join(filters, ","), subject)
}

// KeyOrdered reports whether KV partition claims serialize deliveries.
func (s *Source) KeyOrdered() bool { return s.cfg.Partitions > 0 }

// Describe identifies the logical JetStream subject and its consumer group.
func (s *Source) Describe() dove.SourceInfo {
	return dove.SourceInfo{System: "nats", Topic: s.cfg.Topic, Group: s.cfg.Group}
}

// As returns the native consumer on a single-subject subscription or the list
// of native consumers for all partitions.
func (s *Source) As(target any) bool {
	switch p := target.(type) {
	case *jetstream.Consumer:
		if p != nil && len(s.consumers) == 1 {
			*p = s.consumers[0]
			return true
		}
	case *[]jetstream.Consumer:
		if p != nil {
			*p = slices.Clone(s.consumers)
			return true
		}
	}
	return false
}

// Fetch waits for one or more deliveries, returning at most max. It waits out
// transient cluster failures, such as a leader election or a rolling restart.
// Errors that retrying cannot clear, such as a deleted consumer or stream or
// a permission violation, are marked with dove.Permanent and stop a
// dove.Consumer. A deletion is noticed within seconds, also between pulls,
// and matches jetstream.ErrConsumerDeleted; a source whose consumer was made
// anew by then may go on with it. After Close, Fetch returns io.ErrClosedPipe.
func (s *Source) Fetch(ctx context.Context, max int) ([]dove.Delivery, error) {
	if max <= 0 {
		return nil, errors.New("dove/nats: fetch limit must be positive")
	}
	ctx, cancel := context.WithCancelCause(ctx)
	interrupt := context.AfterFunc(s.ctx, func() { cancel(context.Cause(s.ctx)) })
	defer func() { interrupt(); cancel(nil) }()
	select {
	case s.pull <- struct{}{}:
		defer func() { <-s.pull }()
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	// Waits double while partitions stay idle, up to maxIdleWait, and while
	// pulls fail transiently, up to maxRetryWait.
	failing, idle := scanInterval, time.Duration(0)
	for {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if err := context.Cause(s.ctx); err != nil {
			return nil, err
		}
		ds, err := s.poll(ctx, max)
		var wait time.Duration
		switch {
		case len(ds) > 0:
			return ds, nil
		case ctx.Err() != nil:
			continue // Report the caller's or Close's cause.
		case err == nil:
			failing = scanInterval
			if s.leases == nil {
				continue // An idle pull already waited for messages.
			}
			idle = min(2*idle, maxIdleWait)
			if idle == 0 {
				idle = scanInterval
			}
			wait = idle
		case fatal(err):
			return nil, dove.Permanent(err)
		case transient(err):
			failing = min(2*failing, maxRetryWait)
			wait = failing
		default:
			return nil, err
		}
		sleep(ctx, wait)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// poll makes one pass over the subscription. A partition that fails
// transiently is skipped for this pass; its error is returned only when no
// other partition supplied a delivery.
func (s *Source) poll(ctx context.Context, max int) ([]dove.Delivery, error) {
	if s.leases == nil {
		ds, err := s.pullBatch(ctx, 0, max, false)
		if err != nil || len(ds) > 0 {
			return ds, err
		}
		return s.pullBatch(ctx, 0, 1, true)
	}
	var result []dove.Delivery
	var skipped error
	for range s.consumers {
		i := s.next
		s.next = (i + 1) % len(s.consumers)
		ds, err := s.pullBatch(ctx, i, 1, false)
		if err != nil && !fatal(err) && transient(err) && ctx.Err() == nil {
			skipped = err
			continue
		}
		if err != nil {
			for _, d := range result {
				_ = d.Nack(context.WithoutCancel(ctx), 0)
			}
			return nil, err
		}
		result = append(result, ds...)
		if len(result) == max {
			break
		}
	}
	if len(result) > 0 {
		return result, nil
	}
	return nil, skipped
}

// transient reports a failure that a later pull is expected to clear without
// intervention. In nats.go v1.56.0 these are:
//   - nats.ErrTimeout and context.DeadlineExceeded: a request or pull timed
//     out. Fetch checks the caller's own deadline first.
//   - nats.ErrNoResponders and jetstream.ErrNoStreamResponse: a 503 status,
//     no server answers for the consumer or stream, as while it has no leader.
//     pullBatch checks first that they still exist.
//   - jetstream.ErrConsumerLeadershipChanged and jetstream.ErrServerShutdown:
//     409 statuses that end a pull request, which can be issued again.
//   - jetstream.ErrNoHeartbeat: a pull lost contact with its server.
//   - an API error with status 503, such as "JetStream cluster not available".
func transient(err error) bool {
	if apiErr, ok := errors.AsType[*jetstream.APIError](err); ok && apiErr.Code == 503 {
		return true
	}
	for _, target := range []error{
		natsgo.ErrTimeout, context.DeadlineExceeded, natsgo.ErrNoResponders, jetstream.ErrNoStreamResponse,
		jetstream.ErrConsumerLeadershipChanged, jetstream.ErrServerShutdown, jetstream.ErrNoHeartbeat,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// fatal reports a failure that no retry can clear: the durable consumer,
// stream or lease bucket is gone, JetStream is disabled, the request is
// malformed or not permitted, or the caller closed the connection.
func fatal(err error) bool {
	for _, target := range []error{
		jetstream.ErrConsumerDeleted, jetstream.ErrConsumerNotFound, jetstream.ErrConsumerDoesNotExist,
		jetstream.ErrStreamNotFound, jetstream.ErrBucketNotFound, jetstream.ErrBadRequest,
		jetstream.ErrJetStreamNotEnabled, jetstream.ErrJetStreamNotEnabledForAccount,
		natsgo.ErrPermissionViolation, natsgo.ErrAuthorization, natsgo.ErrConnectionClosed,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func (s *Source) pullBatch(ctx context.Context, part, limit int, wait bool) ([]dove.Delivery, error) {
	if s.grant != nil {
		return s.pullGrant(ctx, limit, wait)
	}
	var rev uint64
	var err error
	lease := token(s.cfg.Group, s.cfg.Topic, strconv.Itoa(part))
	if s.leases != nil {
		rev, err = s.leases.Create(ctx, lease, []byte(s.owner))
		if errors.Is(err, jetstream.ErrKeyExists) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
	}
	var batch jetstream.MessageBatch
	start := time.Now()
	if wait {
		batch, err = s.consumers[part].Fetch(limit, jetstream.FetchContext(ctx))
	} else {
		batch, err = s.consumers[part].FetchNoWait(limit)
	}
	var ds []dove.Delivery
	if err == nil {
		ds, err = s.receive(ctx, batch, lease, rev)
	}
	if len(ds) == 0 && rev != 0 {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.Timeout)
		releaseErr := s.leases.Delete(releaseCtx, lease, jetstream.LastRevision(rev))
		cancel()
		err = errors.Join(err, releaseErr)
	}
	silent := err == nil && !wait && len(ds) == 0 && time.Since(start) >= unanswered
	if silent || errors.Is(err, natsgo.ErrNoResponders) || errors.Is(err, jetstream.ErrNoStreamResponse) || errors.Is(err, jetstream.ErrNoHeartbeat) {
		if goneErr := s.gone(ctx, part); goneErr != nil {
			return nil, goneErr
		}
	}
	if errors.Is(err, jetstream.ErrNoHeartbeat) {
		return nil, nil
	}
	return ds, err
}

// gone returns an error matching jetstream.ErrConsumerDeleted when the server
// says, twice, that a consumer or its stream does not exist. It returns nil
// when the consumer exists, also one made anew under the same name, which the
// source goes on with, and when the lookup is inconclusive: a timeout, a lost
// connection, refused credentials or a missing leader are an outage to wait
// out.
func (s *Source) gone(ctx context.Context, part int) error {
	if !s.goneChecked.IsZero() && time.Since(s.goneChecked) < goneInterval {
		return nil
	}
	defer func() { s.goneChecked = time.Now() }()
	missing := func() error {
		ctx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
		defer cancel()
		_, err := s.consumers[part].Info(ctx)
		if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) {
			return err
		}
		return nil
	}
	if missing() == nil {
		return nil
	}
	sleep(ctx, goneConfirm)
	if err := missing(); err != nil {
		return fmt.Errorf("%w: %w", jetstream.ErrConsumerDeleted, err)
	}
	return nil
}

func (s *Source) receive(ctx context.Context, batch jetstream.MessageBatch, lease string, rev uint64) ([]dove.Delivery, error) {
	var result []dove.Delivery
	// MaxAckPending=1 ensures a leased pull returns at most one receipt.
	for {
		select {
		case <-ctx.Done():
			for _, d := range result {
				_ = d.Nack(context.WithoutCancel(ctx), 0)
			}
			return nil, context.Cause(ctx)
		case msg, ok := <-batch.Messages():
			if !ok {
				if len(result) > 0 {
					return result, nil
				}
				return nil, batch.Error()
			}
			d, err := s.delivery(ctx, msg, lease, rev)
			if err != nil {
				_ = msg.Nak()
				for _, item := range result {
					_ = item.Nack(context.WithoutCancel(ctx), 0)
				}
				return nil, err
			}
			result = append(result, d)
			// A partition claim belongs to this receipt until settlement.
			if rev != 0 {
				return result, nil
			}
		}
	}
}

// The durable group metadata retains its original on-disk representation.
type retryMetadata struct {
	Rejected int `json:"dove-rejected,string"`
}

type delivery struct {
	src *Source
	// mu serializes this receipt's settlement and lease renewals, which
	// advance revision.
	mu       sync.Mutex
	raw      jetstream.Msg
	info     *jetstream.MsgMetadata
	metaKey  string
	meta     retryMetadata
	stored   bool
	lease    string
	revision uint64
	// claim ends when this receipt's partition lease is lost or the source closes.
	claim  context.Context
	revoke context.CancelCauseFunc
	unlink func() bool
}

func (s *Source) delivery(ctx context.Context, msg jetstream.Msg, lease string, rev uint64) (*delivery, error) {
	info, err := msg.Metadata()
	if err != nil {
		return nil, err
	}
	d := &delivery{src: s, raw: msg, info: info, lease: lease, revision: rev, metaKey: token(s.cfg.Group, s.cfg.Topic, strconv.FormatUint(info.Sequence.Stream, 10), info.Timestamp.UTC().Format(time.RFC3339Nano))}
	if s.grant != nil {
		s.countGrant(d, retry)
	} else if info.NumDelivered > 1 {
		meta, err := s.metadata(ctx, false)
		if err != nil {
			return nil, err
		}
		if meta != nil {
			v, err := meta.Get(ctx, d.metaKey)
			if err == nil {
				d.stored = true
				if err := json.Unmarshal(v.Value(), &d.meta); err != nil {
					return nil, err
				}
			} else if !errors.Is(err, jetstream.ErrKeyNotFound) && !errors.Is(err, jetstream.ErrKeyDeleted) {
				return nil, err
			}
		}
	}
	if rev != 0 {
		d.claim, d.revoke = context.WithCancelCause(context.Background())
		d.unlink = context.AfterFunc(s.ctx, func() { d.revoke(context.Cause(s.ctx)) })
	}
	s.mu.Lock()
	s.active[d] = struct{}{}
	s.mu.Unlock()
	return d, nil
}

// Open the metadata bucket on demand. A conventional retry can read from
// an existing stream without provisioning KV or changing its durable.
//
// The bucket keeps an entry, a message's rejection count, for as long as
// the stream keeps messages: its TTL is the stream's MaxAge, none when the
// stream keeps messages for ever. An existing bucket is updated in place.
// The update changes only the bucket stream's MaxAge and duplicate window,
// which every supported server accepts in either direction, so instances
// of this and earlier releases can share the bucket during an upgrade. The
// bucket has no LimitMarkerTTL for that reason: once a stream allows message
// TTLs the server refuses to turn them off, which an earlier release's
// update would do. When the server refuses the update anyway, such as for
// a bucket configured by hand, the source uses the bucket as it is.
func (s *Source) metadata(ctx context.Context, create bool) (jetstream.KeyValue, error) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	if s.meta != nil {
		return s.meta, nil
	}
	bucket := "DOVE_META_" + token(s.cfg.Stream)[:16]
	var kv jetstream.KeyValue
	var err error
	if create {
		kv, err = s.provisionMeta(ctx, bucket)
	} else {
		if !s.metaAbsent.IsZero() && time.Since(s.metaAbsent) < metaRecheck {
			return nil, nil
		}
		kv, err = s.cfg.JS.KeyValue(ctx, bucket)
		if errors.Is(err, jetstream.ErrBucketNotFound) {
			s.metaAbsent = time.Now()
			return nil, nil
		}
	}
	if err != nil {
		return nil, err
	}
	s.meta = kv
	return kv, nil
}

// provisionMeta creates or updates the meta bucket, and opens an existing
// bucket as it is when the server refuses the update.
func (s *Source) provisionMeta(ctx context.Context, bucket string) (jetstream.KeyValue, error) {
	info, err := s.cfg.JS.Stream(ctx, s.cfg.Stream)
	if err != nil {
		return nil, err
	}
	cfg := jetstream.KeyValueConfig{Bucket: bucket, Replicas: s.replicas, TTL: info.CachedInfo().Config.MaxAge}
	kv, updateErr := s.cfg.JS.CreateOrUpdateKeyValue(ctx, cfg)
	if updateErr == nil {
		return kv, nil
	}
	kv, err = s.cfg.JS.KeyValue(ctx, bucket)
	if err != nil {
		return nil, errors.Join(updateErr, err)
	}
	return kv, nil
}

// Message returns a snapshot of the event and its application headers.
func (d *delivery) Message() dove.Message {
	m := decode(d.raw.Headers(), d.raw.Data())
	if m.Time.IsZero() {
		m.Time = d.info.Timestamp
	}
	if m.Topic == "" {
		m.Topic = d.raw.Subject()
		if d.src.cfg.Partitions > 0 {
			m.Topic = d.src.cfg.Topic
		}
	}
	if m.ID == "" {
		m.ID = token(d.info.Stream, strconv.FormatUint(d.info.Sequence.Stream, 10))
	}
	return m
}

// Attempt is the delivery count for this consumer group.
func (d *delivery) Attempt() int { return int(d.info.NumDelivered) }

// Rejected reports protective rejections for this durable group before this delivery.
func (d *delivery) Rejected() int { return d.meta.Rejected }

// Revoked is closed when a partitioned receipt loses its lease or the source
// closes. It is nil on unpartitioned subscriptions.
func (d *delivery) Revoked() <-chan struct{} {
	if d.claim == nil {
		return nil
	}
	return d.claim.Done()
}

// As exposes the native JetStream message.
func (d *delivery) As(target any) bool {
	p, ok := target.(*jetstream.Msg)
	if !ok || p == nil {
		return false
	}
	*p = d.raw
	return true
}

// Abandon drops only local state. After revocation the new owner controls
// the durable and its KV claim.
func (d *delivery) Abandon(context.Context) error {
	s := d.src
	s.mu.Lock()
	defer s.mu.Unlock()
	// A voluntary Close owns the negative acknowledgement and lease release.
	if !errors.Is(context.Cause(s.ctx), io.ErrClosedPipe) {
		s.forget(d)
	}
	return nil
}

// forget drops a receipt that this source no longer settles. The caller holds s.mu.
func (s *Source) forget(d *delivery) {
	delete(s.active, d)
	if d.unlink != nil {
		d.unlink()
	}
}

// idle reports whether the source holds no receipt.
func (s *Source) idle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.active) == 0
}

// isActive reports whether the source still settles d.
func (s *Source) isActive(d *delivery) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.active[d]
	return ok
}

// revokeLease gives up a receipt whose partition lease could not be renewed,
// whether it was lost or the KV request failed transiently. It cancels the
// receipt's handler without settling it: once the lease expires, any replica
// may claim the partition and receive the message after AckWait. Other
// partitions are unaffected. The caller holds d.mu.
func (d *delivery) revokeLease(err error) {
	d.src.mu.Lock()
	d.src.forget(d)
	d.src.mu.Unlock()
	d.revoke(err)
}

type settlement int

const (
	acknowledge settlement = iota
	retry
	reject
)

// Ack confirms successful handling and releases the partition lease.
func (d *delivery) Ack(ctx context.Context) error { return d.settle(ctx, acknowledge, 0) }

// Nack requests redelivery after delay.
func (d *delivery) Nack(ctx context.Context, delay time.Duration) error {
	return d.settle(ctx, retry, delay)
}

// Reject persists a protective rejection for this group before requesting redelivery.
func (d *delivery) Reject(ctx context.Context, delay time.Duration) error {
	return d.settle(ctx, reject, delay)
}

// errInactive reports a receipt that the source no longer settles.
var errInactive = errors.New("dove/nats: delivery no longer active")

// settle runs its requests holding only this receipt's lock, so that a slow
// acknowledgement holds back neither other receipts nor Fetch.
func (d *delivery) settle(ctx context.Context, op settlement, delay time.Duration) error {
	s := d.src
	d.mu.Lock()
	defer d.mu.Unlock()
	if !s.isActive(d) {
		return errInactive
	}
	// Settlement is terminal even on failure. Stop extending AckWait
	// and let any unreleased partition claim expire.
	defer func() {
		s.mu.Lock()
		s.forget(d)
		s.mu.Unlock()
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	if err := d.renewLease(ctx); err != nil {
		d.revoke(err)
		return err
	}
	if op == acknowledge {
		if err := d.raw.DoubleAck(ctx); err != nil {
			return err
		}
		if s.grant != nil {
			s.countGrant(d, op)
		}
	} else {
		if op == reject && s.grant != nil {
			s.countGrant(d, op)
		} else if op == reject {
			data, _ := json.Marshal(retryMetadata{Rejected: d.meta.Rejected + 1})
			meta, err := s.metadata(ctx, true)
			if err != nil {
				return err
			}
			if _, err := meta.Put(ctx, d.metaKey, data); err != nil {
				return err
			}
			d.stored = true
		}
		if err := d.raw.NakWithDelay(delay); err != nil {
			return err
		}
	}
	var err error
	if op == acknowledge && d.stored {
		err = s.meta.Purge(ctx, d.metaKey)
	}
	if d.revision != 0 {
		err = errors.Join(err, s.leases.Delete(ctx, d.lease, jetstream.LastRevision(d.revision)))
	}
	return err
}

func (s *Source) maintain() {
	defer close(s.done)
	interval := leaseTTL / 3
	if s.cfg.AckWait > 0 {
		interval = min(interval, max(time.Nanosecond, s.cfg.AckWait/3))
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
			s.renew()
		}
	}
}

// renew extends each receipt's lease and AckWait. A failed renewal affects
// only its own receipt: a lost lease revokes it, and a failed progress signal
// at worst lets AckWait expire, which redelivers the message. A receipt that
// is being settled is skipped, as settling renews its lease first. A closed
// connection is reported by Fetch.
func (s *Source) renew() {
	s.mu.Lock()
	active := slices.Collect(maps.Keys(s.active))
	s.mu.Unlock()
	for _, d := range active {
		// Close returns the remaining receipts.
		if s.ctx.Err() != nil {
			return
		}
		if !d.mu.TryLock() {
			continue
		}
		if s.isActive(d) {
			// Closing the source must not fail a renewal in flight, which
			// would revoke the receipt before Close could return it.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), s.cfg.Timeout)
			if err := d.renewLease(ctx); err != nil {
				d.revokeLease(err)
			} else {
				_ = d.raw.InProgress()
			}
			cancel()
		}
		d.mu.Unlock()
	}
}

// renewLease fences stale acknowledgements after a replica loses its claim.
// The caller holds d.mu, which serializes revisions with the heartbeat.
func (d *delivery) renewLease(ctx context.Context) error {
	if d.revision == 0 {
		return nil
	}
	rev, err := d.src.leases.Update(ctx, d.lease, []byte(d.src.owner), d.revision)
	if err != nil {
		return fmt.Errorf("dove/nats: partition lease lost: %w", err)
	}
	d.revision = rev
	return nil
}

// Close stops pulls and returns outstanding receipts for redelivery.
func (s *Source) Close() error { return s.close() }

func (s *Source) shutdown() error {
	s.stop(io.ErrClosedPipe)
	<-s.done
	s.pull <- struct{}{}
	defer func() { <-s.pull }()
	s.mu.Lock()
	active := slices.Collect(maps.Keys(s.active))
	s.mu.Unlock()
	var failures []error
	for _, d := range active {
		// A receipt settled since the snapshot needs nothing more.
		if err := d.Nack(context.Background(), 0); err != nil && !errors.Is(err, errInactive) {
			failures = append(failures, err)
		}
	}
	s.mu.Lock()
	clear(s.active)
	s.mu.Unlock()
	if s.onClose != nil {
		s.onClose()
	}
	return errors.Join(failures...)
}
