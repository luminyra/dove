package nats

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/dove"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// DefaultGrantPrefix is the prefix that an account of its own has the granted
// part of the platform's JetStream API under, when Grant.APIPrefix is not set.
// It differs from $JS.API because a server answers that itself, that the
// account has no JetStream, before the import does.
const DefaultGrantPrefix = "$JS.grant.API"

// Grant names a consumer that the operator of a NATS server made for an app on
// the stream of a service, such as the app's own events on that of ward. The
// app may take what the consumer filters and acknowledge it, and nothing else:
// it can neither make a consumer nor look at one or at the stream, so that no
// fault of the app reaches what others read or publish.
//
// The app has a NATS account of its own, which imports two subjects of the
// platform's account. The README has the configuration of both.
type Grant struct {
	// Stream is the stream of the service, such as WARD_EVENTS.
	Stream string `toml:"stream" json:"stream" env:"STREAM"`
	// Consumer is the durable that the operator made, such as the app's name.
	Consumer string `toml:"consumer" json:"consumer" env:"CONSUMER"`
	// APIPrefix is where the app's account has the import. Empty means
	// DefaultGrantPrefix.
	APIPrefix string `toml:"api_prefix" json:"api_prefix" env:"API_PREFIX"`
	// AckWait is the acknowledgement deadline of the consumer. A message in
	// hand has it extended every third of it. Zero means the server's
	// default, 30 seconds.
	AckWait time.Duration `toml:"ack_wait" json:"ack_wait" env:"ACK_WAIT"`
}

// NewGrantSource returns a source of the messages that the consumer of g
// delivers over conn, which the caller owns. It asks the server for nothing
// before the first Fetch, and conn may be one that is not up yet, as of
// ConnectOptions.Retry.
//
// Like a Subscriber it outlives its consumer: while the consumer or its stream
// is missing, the account lacks the import or NATS is away, Fetch fails, which
// a dove.Consumer logs and tries again with its Backoff, at most 30 seconds
// apart. Messages are delivered again after an acknowledgement was lost, so
// drop those already handled by their ID, as dove.Dedup does.
//
// Rejections of a policy are counted in this process alone.
func NewGrantSource(conn *natsgo.Conn, g Grant) (*Source, error) {
	valid := func(s string) bool { return s != "" && !strings.ContainsAny(s, invalidDurable) }
	if conn == nil || !valid(g.Stream) || !valid(g.Consumer) || g.AckWait < 0 {
		return nil, errors.New("dove/nats: a grant needs a connection, the names of a stream and of a consumer, and no negative ack wait")
	}
	prefix := strings.TrimSuffix(cmp.Or(g.APIPrefix, DefaultGrantPrefix), ".")
	if strings.ContainsAny(prefix, "*> \t\r\n") {
		return nil, fmt.Errorf("dove/nats: invalid API prefix %q", g.APIPrefix)
	}
	s := &Source{
		cfg:   Config{Stream: g.Stream, Topic: g.Stream, Group: g.Consumer, Timeout: 5 * time.Second, AckWait: cmp.Or(g.AckWait, 30*time.Second)},
		grant: &grantPull{conn: conn, subject: prefix + ".CONSUMER.MSG.NEXT." + g.Stream + "." + g.Consumer, rejected: make(map[uint64]int)},
		pull:  make(chan struct{}, 1), done: make(chan struct{}), active: make(map[*delivery]struct{}),
	}
	s.ctx, s.stop = context.WithCancelCause(context.Background())
	s.close = sync.OnceValue(s.shutdown)
	go s.maintain()
	return s, nil
}

// NewGrantConsumer returns a consumer that gives the messages of g to h, with
// the retries of [NewConsumer]: a failing one is delivered again after a
// second, then ever later, up to five minutes apart, for as long as the stream
// keeps it, unless c says otherwise.
//
//	dovenats.NewGrantConsumer(conn, dovenats.Grant{Stream: "WARD_EVENTS", Consumer: "shop"},
//		ward.Events{AppID: appID, User: userChanged}.Dove(), dove.ConsumerConfig{})
func NewGrantConsumer(conn *natsgo.Conn, g Grant, h dove.Handler, c dove.ConsumerConfig) (*dove.Consumer, error) {
	src, err := NewGrantSource(conn, g)
	if err != nil {
		return nil, err
	}
	return dove.NewConsumer(src, h, patient(c)), nil
}

// grantPull asks the consumer of a grant for messages. nats.go looks a
// consumer up before it pulls from it, which the account may not.
type grantPull struct {
	conn    *natsgo.Conn
	subject string
	// rejected counts the policy rejections of the messages in redelivery, by
	// their sequence in the stream. The Source's mu guards it.
	rejected map[uint64]int
}

const (
	// maxGrantBatch is the most messages of one pull, which the consumer's
	// MaxRequestBatch must allow.
	maxGrantBatch = 64
	// grantExpires is how long a pull waits for a message, and grantHeartbeat
	// how often the server says meanwhile that it still knows of the pull.
	// Two missed heartbeats end it, as when the server restarted.
	grantExpires   = 30 * time.Second
	grantHeartbeat = 5 * time.Second
)

var (
	errNoGrant = errors.New("dove/nats: no answer from the granted consumer: it does not exist, the account does not import it, or NATS is away")
	errAway    = errors.New("dove/nats: not connected to NATS")
)

// batch returns the messages there are, up to limit, and with wait set, the
// first that comes within grantExpires.
func (g *grantPull) batch(ctx context.Context, limit int, wait bool) ([]jetstream.Msg, error) {
	if !g.conn.IsConnected() && !g.conn.IsClosed() {
		// The client would keep the pull and send it once it is connected,
		// when nobody waits for its messages any more.
		return nil, errAway
	}
	limit = min(limit, maxGrantBatch)
	req := map[string]any{"batch": limit, "no_wait": true}
	patience := unanswered
	if wait {
		req = map[string]any{"batch": limit, "expires": grantExpires, "idle_heartbeat": grantHeartbeat}
		patience = 2 * grantHeartbeat
	}
	body, _ := json.Marshal(req)
	// One of NewRespInbox would match the subscription that the connection
	// keeps for the answers to requests, such as those to acknowledgements, and
	// the server would send every message twice.
	inbox := g.conn.NewInbox()
	sub, err := g.conn.SubscribeSync(inbox)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := g.conn.PublishRequest(g.subject, inbox, body); err != nil {
		return nil, err
	}
	var out []jetstream.Msg
	for answered := false; len(out) < limit; answered = true {
		m, err := g.next(ctx, sub, patience)
		switch {
		case ctx.Err() != nil:
			for _, m := range out {
				_ = m.Nak()
			}
			return nil, context.Cause(ctx)
		case errors.Is(err, context.DeadlineExceeded) && (len(out) > 0 || wait && answered):
			return out, nil // The server restarted, or lost sight of the pull.
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, natsgo.ErrNoResponders):
			return out, errNoGrant
		case err != nil:
			return out, err
		}
		status, text := m.Header.Get("Status"), m.Header.Get("Description")
		switch {
		case status == "" || len(m.Data) > 0:
			out = append(out, &grantMsg{Msg: m, conn: g.conn})
		case status == "100": // a heartbeat
		case status == "404" || status == "408":
			return out, nil // No more messages, or the pull expired.
		case len(out) > 0:
			return out, nil // The next pull is told why.
		default:
			return nil, fmt.Errorf("dove/nats: pull from the granted consumer: %s %s", status, cmp.Or(text, http.StatusText(http.StatusConflict)))
		}
	}
	return out, nil
}

func (g *grantPull) next(ctx context.Context, sub *natsgo.Subscription, patience time.Duration) (*natsgo.Msg, error) {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	return sub.NextMsgWithContext(ctx)
}

// pullGrant is what pullBatch is for a granted consumer.
func (s *Source) pullGrant(ctx context.Context, limit int, wait bool) ([]dove.Delivery, error) {
	msgs, err := s.grant.batch(ctx, limit, wait)
	out := make([]dove.Delivery, 0, len(msgs))
	for _, m := range msgs {
		d, err := s.delivery(ctx, m, "", 0)
		if err != nil {
			_ = m.Nak()
			continue
		}
		out = append(out, d)
	}
	if len(out) > 0 {
		return out, nil
	}
	return nil, err
}

// countGrant loads the rejections of d, records one more, or forgets them
// once d is acknowledged.
func (s *Source) countGrant(d *delivery, op settlement) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch seq := d.info.Sequence.Stream; op {
	case reject:
		s.grant.rejected[seq] = d.meta.Rejected + 1
	case acknowledge:
		delete(s.grant.rejected, seq)
	case retry:
		d.meta.Rejected = s.grant.rejected[seq]
	}
}

// grantMsg is a message of a granted consumer as jetstream.Msg, whose own
// implementation comes only out of a consumer that was looked up.
type grantMsg struct {
	*natsgo.Msg
	conn *natsgo.Conn
}

func (m *grantMsg) Data() []byte            { return m.Msg.Data }
func (m *grantMsg) Headers() natsgo.Header  { return m.Msg.Header }
func (m *grantMsg) Subject() string         { return m.Msg.Subject }
func (m *grantMsg) Reply() string           { return m.Msg.Reply }
func (m *grantMsg) Ack() error              { return m.answer("+ACK") }
func (m *grantMsg) Nak() error              { return m.answer("-NAK") }
func (m *grantMsg) InProgress() error       { return m.answer("+WPI") }
func (m *grantMsg) Term() error             { return m.answer("+TERM") }
func (m *grantMsg) answer(how string) error { return m.conn.Publish(m.Msg.Reply, []byte(how)) }

func (m *grantMsg) TermWithReason(reason string) error {
	if reason == "" {
		return m.Term()
	}
	return m.answer("+TERM " + reason)
}

func (m *grantMsg) NakWithDelay(delay time.Duration) error {
	if delay <= 0 {
		return m.Nak()
	}
	return m.answer(fmt.Sprintf(`-NAK {"delay": %d}`, delay.Nanoseconds()))
}

func (m *grantMsg) DoubleAck(ctx context.Context) error {
	_, err := m.conn.RequestWithContext(ctx, m.Msg.Reply, []byte("+ACK"))
	return err
}

func (m *grantMsg) Metadata() (*jetstream.MsgMetadata, error) {
	i, err := m.Msg.Metadata()
	if err != nil {
		return nil, err
	}
	return &jetstream.MsgMetadata{
		Sequence:     jetstream.SequencePair{Consumer: i.Sequence.Consumer, Stream: i.Sequence.Stream},
		NumDelivered: i.NumDelivered, NumPending: i.NumPending, Timestamp: i.Timestamp,
		Stream: i.Stream, Consumer: i.Consumer, Domain: i.Domain,
	}, nil
}
