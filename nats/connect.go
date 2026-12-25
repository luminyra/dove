package nats

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/veto"
	natsgo "github.com/nats-io/nats.go"
)

// Connection is the configuration of a service's NATS connection, ready to
// embed in a configuration struct read by conf.
type Connection struct {
	// URL is the NATS server URL, such as nats://host:4222, or several
	// separated by commas. Each has a scheme or a port. It is secret: it may
	// hold a password or a token.
	URL string `toml:"url" env:"URL" default:"nats://127.0.0.1:4222" secret:"true"`
	// CredsFile is a NATS credentials file (JWT and NKey seed).
	CredsFile string `toml:"creds_file" env:"CREDS_FILE"`
}

// ConnectOptions are the parts of a connection that come from the program
// rather than its configuration.
type ConnectOptions struct {
	// Name is the connection name the server shows, such as the service and
	// node.
	Name string
	// Logger receives disconnections, reconnections and asynchronous errors.
	// Nil uses slog.Default.
	Logger *slog.Logger
	// Retry keeps trying the first connection in the background instead of
	// failing when no server answers, for a service that can start before
	// NATS. Subscriber, NewConsumer and StreamPublisher work on such a
	// connection: they subscribe and create their stream once it is up.
	Retry bool
	// Options are applied after Connect's own, so they may override them.
	Options []natsgo.Option
}

// Connect opens a NATS connection the way a long-running service needs it:
// it reconnects for as long as the connection is open, also while the server
// refuses its credentials, as during a rotation, and logs
// disconnections at Warn, reconnections at Info and asynchronous errors,
// such as a slow consumer, at Warn with their subject. With Retry it also logs
// why the first connection fails, at Warn, and the connection once it is up,
// at Info. An error that comes again and again, as with each try while no
// server answers or the credentials are refused, is logged every ten minutes
// for each server and reason. No error quotes the URL, and a server that has
// neither a scheme nor a port, such as a password in the wrong place, is
// refused. The caller closes the connection.
func Connect(c Connection, o ConnectOptions) (*natsgo.Conn, error) {
	if c.URL == "" {
		return nil, errors.New("dove/nats: connection URL is empty")
	}
	if word(c.URL) {
		return nil, malformed()
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.Default()
	}
	var again repeats
	opts := []natsgo.Option{
		natsgo.MaxReconnects(-1),
		// By default the client closes the connection for good when a server
		// refuses its credentials twice.
		natsgo.IgnoreAuthErrorAbort(),
		natsgo.DisconnectErrHandler(func(_ *natsgo.Conn, err error) {
			if err != nil { // nil when the program closes the connection
				logger.Warn("disconnected from NATS", slog.Any("error", err))
			}
		}),
		natsgo.ReconnectHandler(func(nc *natsgo.Conn) {
			again.forget()
			logger.Info("reconnected to NATS", slog.String("server", nc.ConnectedUrlRedacted()))
		}),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, sub *natsgo.Subscription, err error) {
			attrs := []any{slog.Any("error", err)}
			if sub != nil {
				attrs = append(attrs, slog.String("subject", sub.Subject))
			} else if again.logged(err) {
				return
			}
			logger.Warn("NATS error", attrs...)
		}),
	}
	if o.Name != "" {
		opts = append(opts, natsgo.Name(o.Name))
	}
	if o.Retry {
		opts = append(opts, natsgo.RetryOnFailedConnect(true))
		// The client calls its handlers one at a time, so they share it.
		connected := false
		opts = append(opts, natsgo.ConnectHandler(func(nc *natsgo.Conn) {
			connected = true
			again.forget()
			logger.Info("connected to NATS", slog.String("server", nc.ConnectedUrlRedacted()))
		}), natsgo.ReconnectErrHandler(func(_ *natsgo.Conn, err error) {
			if connected || err == nil || again.logged(err) {
				return // a lost connection has been logged as such
			}
			logger.Warn("not connected to NATS yet", slog.Any("error", err))
		}))
	}
	if c.CredsFile != "" {
		opts = append(opts, natsgo.UserCredentials(c.CredsFile))
	}
	opts = append(opts, o.Options...)
	conn, err := natsgo.Connect(c.URL, opts...)
	if _, ok := errors.AsType[*url.Error](err); ok {
		// The parse error quotes the URL, password and all.
		return nil, malformed()
	}
	return conn, err
}

func malformed() error { return fmt.Errorf("dove/nats: connection URL is malformed: %v", errURL) }

var errURL = veto.Fail("INVALID_URL", "must be a URL such as nats://host:4222, or several separated by commas")

// CheckURL reports whether [Connect] can read url, as a configuration is
// checked, and connects to nothing. An empty URL is fine: whether one is
// required is for the service to say. The error does not quote the URL, which
// may hold a password. It is one of veto's, which names the setting:
//
//	veto.Field("nats.url", cfg.NATS.URL, veto.Required, nats.CheckURL)
func CheckURL(url string) error {
	if url == "" {
		return nil
	}
	conn, err := Connect(Connection{URL: url}, ConnectOptions{
		Logger: slog.New(slog.DiscardHandler), Options: []natsgo.Option{natsgo.InProcessServer(offline{})},
	})
	if err == nil {
		conn.Close()
	}
	if err == nil || errors.Is(err, errOffline) {
		return nil
	}
	return errURL
}

// errOffline is what offline answers a client that dials.
var errOffline = errors.New("offline")

// offline stands in for the server, so that the client reads its URL as it
// does to connect, and dials nothing.
type offline struct{}

func (offline) InProcessConn() (net.Conn, error) { return nil, errOffline }

// word reports whether one of the servers in urls is a word alone, without
// a scheme or a port. The client would take it for the name of a server, and
// its errors would tell it, though it may be a password in the wrong place.
func word(urls string) bool {
	for server := range strings.SplitSeq(urls, ",") {
		if server = strings.TrimSpace(server); server != "" && !strings.Contains(server, ":") {
			return true
		}
	}
	return false
}

// repeats tells which errors were logged of late, so that one that comes with
// every try does not fill the log.
type repeats struct {
	mu   sync.Mutex
	last map[string]time.Time
}

const (
	repeatEvery = 10 * time.Minute
	maxRepeats  = 100
)

// from is the client's own address in an error of the net package, as in
// "read tcp 127.0.0.1:52100->127.0.0.1:4222: connection reset by peer". Its
// port is another one with every try.
var from = regexp.MustCompile(`\S+:\d+->`)

// logged reports whether an error like err was logged within repeatEvery, and
// otherwise notes that it is now.
func (r *repeats) logged(err error) bool {
	reason, now := from.ReplaceAllString(err.Error(), ""), time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if at, ok := r.last[reason]; ok && now.Sub(at) < repeatEvery {
		return true
	}
	if r.last == nil || len(r.last) >= maxRepeats {
		r.last = make(map[string]time.Time)
	}
	r.last[reason] = now
	return false
}

// forget has every error logged again: what comes next is another outage.
func (r *repeats) forget() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.last)
}
