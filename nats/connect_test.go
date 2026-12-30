package nats

import (
	"bufio"
	"errors"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/veto"
	natsgo "github.com/nats-io/nats.go"
)

func TestConnectRequiresURL(t *testing.T) {
	if _, err := Connect(Connection{}, ConnectOptions{}); err == nil {
		t.Fatal("Connect with an empty URL succeeded")
	}
}

func TestConnectHidesURL(t *testing.T) {
	for _, url := range []string{"nats://me:SECRET%zz@nats:4222", "nats://me:SECRET@nats:port", "nats://ok:4222,nats://me:pa/SECRET@nats:x",
		"SECRET", "whsec_SECRET+/=", "nats://ok:4222, SECRET"} {
		for _, retry := range []bool{false, true} {
			nc, err := Connect(Connection{URL: url}, ConnectOptions{Retry: retry})
			if err == nil {
				nc.Close()
				t.Fatalf("Connect took %s", url)
			}
			if !strings.Contains(err.Error(), "malformed") || strings.Contains(err.Error(), "SECRET") {
				t.Errorf("%s: %v", url, err)
			}
		}
	}
}

func TestCheckURL(t *testing.T) {
	for _, url := range []string{"", "nats://nats", "nats:4222", "tls://a,b:4222", "nats://me:SECRET@a:4222, nats://b:4222", "ws://nats:80"} {
		if err := CheckURL(url); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
	for _, url := range []string{"nats", "SECRET", "nats://a:4222,SECRET", "nats://me:SECRET%zz@nats:4222", "nats://me:SECRET@nats:port", "ws://a,nats://b"} {
		if err := CheckURL(url); err == nil || !strings.HasPrefix(err.Error(), "must be a URL") || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: %v", url, err)
		}
	}
}

func TestCheckURLNamesTheSetting(t *testing.T) {
	err := veto.Field("nats.url", "nats", veto.Required, CheckURL)
	if err == nil || !strings.HasPrefix(err.Error(), "nats.url must be a URL") {
		t.Error(err)
	}
}

func TestWord(t *testing.T) {
	for _, urls := range []string{"nats://nats", "nats:4222", "tls://a,b:4222", "[::1]:4222", "nats://a:4222,"} {
		if word(urls) {
			t.Errorf("%s is refused", urls)
		}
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

// watched connects with Retry to servers, trying again every millisecond.
func watched(t *testing.T, log *lockedBuffer, servers ...string) (*natsgo.Conn, func(string, func() bool)) {
	t.Helper()
	nc, err := Connect(Connection{URL: "nats://" + strings.Join(servers, ",nats://")}, ConnectOptions{
		Retry: true, Logger: slog.New(slog.NewTextHandler(log, nil)),
		Options: []natsgo.Option{natsgo.ReconnectWait(time.Millisecond), natsgo.ReconnectJitter(0, 0), natsgo.DontRandomize(), natsgo.Timeout(50 * time.Millisecond)},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc, func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; log:\n%s", what, log.String())
			}
		}
	}
}

// brokenServer accepts connections and lets serve treat them.
func brokenServer(t *testing.T, serve func(*net.TCPConn)) (addr string, tries *atomic.Int32) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	tries = new(atomic.Int32)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			tries.Add(1)
			go serve(conn.(*net.TCPConn))
		}
	}()
	return l.Addr().String(), tries
}

// However often a server is tried, its log line comes once: with several
// servers that fail each in its way, and with errors that name the client's
// port, which is another one each time.
func TestConnectRetryLogsOnce(t *testing.T) {
	t.Parallel()
	reset, resets := brokenServer(t, func(c *net.TCPConn) { _ = c.SetLinger(0); _ = c.Close() })
	silent, silences := brokenServer(t, func(c *net.TCPConn) { _, _ = io.Copy(io.Discard, c); _ = c.Close() })
	for name, servers := range map[string][]string{
		"refused": {"127.0.0.1:1", "127.0.0.1:2"},
		"reset":   {reset},
		"silent":  {silent},
		"all":     {"127.0.0.1:1", reset, silent},
	} {
		t.Run(name, func(t *testing.T) {
			var log lockedBuffer
			resets.Store(0)
			silences.Store(0)
			start := time.Now()
			_, wait := watched(t, &log, servers...)
			wait("tries", func() bool {
				switch name {
				case "refused":
					return time.Since(start) > 200*time.Millisecond
				case "reset":
					return resets.Load() >= 30
				}
				return silences.Load() >= 6
			})
			// The first line may be that no server is available. A reset shows
			// as one of three errors: when it is read, when it is written to,
			// and as an end of the stream.
			lines, most := strings.Count(log.String(), "\n"), len(servers)+1
			if name == "reset" || name == "all" {
				most += 2
			}
			if lines == 0 || lines > most || strings.Contains(log.String(), "NATS error") {
				t.Fatalf("%d lines, want at most %d:\n%s", lines, most, log.String())
			}
		})
	}
}

// Once connected, a lost connection is logged as such, and not as one that
// was never there. Credentials refused from then on are logged once.
func TestConnectRetryLogsAfterwards(t *testing.T) {
	s := newRefusingServer(t)
	var log lockedBuffer
	nc, wait := watched(t, &log, s.Addr().String())
	wait("the connection", nc.IsConnected)
	s.refuse.Store(true)
	if err := nc.Publish("kick", nil); err != nil {
		t.Fatal(err)
	}
	wait("refusals", func() bool { return s.refused.Load() >= 10 })
	s.refuse.Store(false)
	wait("the reconnection", func() bool { return strings.Contains(log.String(), "reconnected to NATS") })
	out := log.String()
	if strings.Contains(out, "not connected to NATS yet") {
		t.Fatalf("connected before, and yet:\n%s", out)
	}
	if n := strings.Count(out, "NATS error"); n != 1 {
		t.Fatalf("logged refused credentials %d times:\n%s", n, out)
	}
	// Another outage is logged anew.
	s.refuse.Store(true)
	if err := nc.Publish("kick", nil); err != nil {
		t.Fatal(err)
	}
	wait("the second outage", func() bool { return strings.Count(log.String(), "NATS error") == 2 })
}

func TestRepeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r repeats
		a, b := errors.New("read tcp 10.0.0.1:5000->10.0.0.2:4222: reset"), errors.New("read tcp 10.0.0.1:5001->10.0.0.2:4222: reset")
		if r.logged(a) || !r.logged(b) || r.logged(errors.New("read tcp 10.0.0.1:5001->10.0.0.3:4222: reset")) {
			t.Error("not one line for each server")
		}
		time.Sleep(repeatEvery)
		if r.logged(b) || !r.logged(a) {
			t.Error("no reminder, or more than one")
		}
		r.forget()
		if r.logged(a) {
			t.Error("forgot nothing")
		}
		for i := range 10 * maxRepeats {
			r.logged(errors.New(strconv.Itoa(i)))
		}
		if len(r.last) > maxRepeats {
			t.Errorf("remembers %d errors", len(r.last))
		}
	})
}

func TestConnectRefusedAtFirst(t *testing.T) {
	s := newRefusingServer(t)
	s.refuse.Store(true)
	if nc, err := Connect(Connection{URL: "nats://" + s.Addr().String()}, ConnectOptions{}); err == nil {
		nc.Close()
		t.Fatal("Connect succeeded with refused credentials")
	}
}
