package nats

import (
	"bufio"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
)

func TestConnectRequiresURL(t *testing.T) {
	if _, err := Connect(Connection{}, ConnectOptions{}); err == nil {
		t.Fatal("Connect with an empty URL succeeded")
	}
}

func TestConnectWithoutServer(t *testing.T) {
	// Port 1 refuses connections on loopback.
	c := Connection{URL: "nats://127.0.0.1:1"}
	if nc, err := Connect(c, ConnectOptions{Name: "test"}); err == nil {
		nc.Close()
		t.Fatal("Connect without Retry succeeded with no server")
	}
	nc, err := Connect(c, ConnectOptions{Name: "test", Retry: true, Options: []natsgo.Option{natsgo.ReconnectWait(0)}})
	if err != nil {
		t.Fatalf("Connect with Retry: %v", err)
	}
	defer nc.Close()
	if nc.Opts.Name != "test" || nc.Opts.MaxReconnect != -1 {
		t.Fatalf("options = name %q, max reconnect %d", nc.Opts.Name, nc.Opts.MaxReconnect)
	}
}

// refusingServer speaks enough of the NATS protocol to accept a connection,
// or to refuse its credentials while refuse is set.
type refusingServer struct {
	net.Listener
	refuse  atomic.Bool
	refused atomic.Int32
}

func newRefusingServer(t *testing.T) *refusingServer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &refusingServer{Listener: l}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	return s
}

func (s *refusingServer) serve(conn net.Conn) {
	defer conn.Close()
	_, _ = io.WriteString(conn, `INFO {"server_id":"test","version":"2.12.0","proto":1,"max_payload":1048576,"auth_required":true}`+"\r\n")
	for lines := bufio.NewScanner(conn); lines.Scan(); {
		switch line := lines.Text(); {
		case strings.HasPrefix(line, "CONNECT") && s.refuse.Load():
			s.refused.Add(1)
			_, _ = io.WriteString(conn, "-ERR 'Authorization Violation'\r\n")
			return
		case line == "PING":
			_, _ = io.WriteString(conn, "PONG\r\n")
		case strings.HasPrefix(line, "PUB kick"): // drop the client, as a server that reloads its users
			return
		}
	}
}

// A connection survives a server that refuses its credentials for a while,
// as during a rotation.
func TestConnectSurvivesRefusedCredentials(t *testing.T) {
	s := newRefusingServer(t)
	nc, err := Connect(Connection{URL: "nats://" + s.Addr().String()}, ConnectOptions{
		Logger: slog.New(slog.DiscardHandler),
		Options: []natsgo.Option{
			natsgo.ReconnectWait(time.Millisecond), natsgo.ReconnectJitter(0, 0),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	wait := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(time.Millisecond) {
			if nc.IsClosed() {
				t.Fatalf("connection closed for good while waiting for %s: %v", what, nc.LastError())
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	s.refuse.Store(true)
	if err := nc.Publish("kick", nil); err != nil {
		t.Fatal(err)
	}
	wait("refusals", func() bool { return s.refused.Load() >= 4 })
	s.refuse.Store(false)
	wait("the reconnection", nc.IsConnected)
}

// lockedBuffer collects log lines written by the client's goroutines.
type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// With Retry a service starts before its server: the log says why there is
// no connection, once per reason, and when there is one.
func TestConnectRetryLogs(t *testing.T) {
	s := newRefusingServer(t)
	s.refuse.Store(true)
	var log lockedBuffer
	nc, err := Connect(Connection{URL: "nats://" + s.Addr().String()}, ConnectOptions{
		Retry: true, Logger: slog.New(slog.NewTextHandler(&log, nil)),
		Options: []natsgo.Option{natsgo.ReconnectWait(time.Millisecond), natsgo.ReconnectJitter(0, 0)},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	wait := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; log:\n%s", what, log.String())
			}
		}
	}
	wait("refusals", func() bool { return s.refused.Load() >= 5 })
	wait("the failure in the log", func() bool { return strings.Contains(log.String(), "not connected to NATS yet") })
	if out := log.String(); strings.Contains(out, "msg=\"connected to NATS\"") {
		t.Fatalf("connected while refused:\n%s", out)
	}
	s.refuse.Store(false)
	wait("the connection in the log", func() bool { return strings.Contains(log.String(), "msg=\"connected to NATS\"") })
	if n := strings.Count(log.String(), "not connected to NATS yet"); n != 1 {
		t.Fatalf("logged the same failure %d times:\n%s", n, log.String())
	}
}

func TestConnectRefusedAtFirst(t *testing.T) {
	s := newRefusingServer(t)
	s.refuse.Store(true)
	if nc, err := Connect(Connection{URL: "nats://" + s.Addr().String()}, ConnectOptions{}); err == nil {
		nc.Close()
		t.Fatal("Connect succeeded with refused credentials")
	}
}
