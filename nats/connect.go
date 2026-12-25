package nats

import (
	"errors"
	"log/slog"

	natsgo "github.com/nats-io/nats.go"
)

// Connection is the configuration of a service's NATS connection, ready to
// embed in a configuration struct read by conf.
type Connection struct {
	// URL is the NATS server URL, or several separated by commas.
	URL string `toml:"url" env:"URL" default:"nats://127.0.0.1:4222"`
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
// why the first connection fails, at Warn and again when the reason changes,
// and the connection once it is up, at Info. The caller closes the connection.
func Connect(c Connection, o ConnectOptions) (*natsgo.Conn, error) {
	if c.URL == "" {
		return nil, errors.New("dove/nats: connection URL is empty")
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.Default()
	}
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
			logger.Info("reconnected to NATS", slog.String("server", nc.ConnectedUrlRedacted()))
		}),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, sub *natsgo.Subscription, err error) {
			attrs := []any{slog.Any("error", err)}
			if sub != nil {
				attrs = append(attrs, slog.String("subject", sub.Subject))
			}
			logger.Warn("NATS error", attrs...)
		}),
	}
	if o.Name != "" {
		opts = append(opts, natsgo.Name(o.Name))
	}
	if o.Retry {
		opts = append(opts, natsgo.RetryOnFailedConnect(true))
		// The client calls its handlers one at a time, so they share these.
		connected, reason := false, ""
		opts = append(opts, natsgo.ConnectHandler(func(nc *natsgo.Conn) {
			connected = true
			logger.Info("connected to NATS", slog.String("server", nc.ConnectedUrlRedacted()))
		}), natsgo.ReconnectErrHandler(func(_ *natsgo.Conn, err error) {
			if connected || err == nil || err.Error() == reason {
				return // a lost connection has been logged as such
			}
			reason = err.Error()
			logger.Warn("not connected to NATS yet", slog.Any("error", err))
		}))
	}
	if c.CredsFile != "" {
		opts = append(opts, natsgo.UserCredentials(c.CredsFile))
	}
	opts = append(opts, o.Options...)
	return natsgo.Connect(c.URL, opts...)
}
