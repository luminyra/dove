//go:build integration

package nats_test

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// subscribed runs a dove.Consumer on a new subscription. Each message is
// announced on handling and then waits for a value on release.
func subscribed(t *testing.T, cfg nats.Config, topic string) (c *dove.Consumer, handling chan string, release chan struct{}) {
	t.Helper()
	src, err := nats.NewSubscription(cfg, nats.Subscription{Topic: topic, Group: "g"})
	if err != nil {
		t.Fatal(err)
	}
	handling, release = make(chan string, 16), make(chan struct{}, 16)
	c = dove.NewConsumer(src, func(ctx context.Context, m dove.Message) error {
		handling <- m.ID
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}, dove.ConsumerConfig{Concurrency: 1})
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, handling, release
}

// handled waits for a message. A partition whose settlement failed is free
// again only when its 30-second lease has expired.
func handled(t *testing.T, handling chan string, want string) {
	t.Helper()
	for deadline := time.After(75 * time.Second); ; {
		select {
		case id := <-handling:
			if id == want { // else an earlier message delivered again
				return
			}
		case <-deadline:
			t.Fatalf("message %s was not delivered", want)
		}
	}
}

func deleteConsumers(t *testing.T, cfg nats.Config) {
	t.Helper()
	stream, err := cfg.JS.Stream(t.Context(), cfg.Stream)
	if err != nil {
		t.Fatal(err)
	}
	names := stream.ConsumerNames(t.Context())
	for name := range names.Name() {
		if err := stream.DeleteConsumer(t.Context(), name); err != nil {
			t.Fatal(err)
		}
	}
	if err := names.Err(); err != nil {
		t.Fatal(err)
	}
}

func remakeStream(t *testing.T, cfg nats.Config) {
	t.Helper()
	stream, err := cfg.JS.Stream(t.Context(), cfg.Stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.JS.DeleteStream(t.Context(), cfg.Stream); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.JS.CreateStream(t.Context(), stream.CachedInfo().Config); err != nil {
		t.Fatal(err)
	}
}

// Deletions that no pull was there to see still stop the consumer.
func TestIntegrationNATSDeletedConsumerStops(t *testing.T) {
	for name, tc := range map[string]struct {
		partitions int
		busy       bool
		remove     func(*testing.T, nats.Config)
	}{
		"consumer during handler":                 {0, true, deleteConsumers},
		"stream made anew during handler":         {0, true, remakeStream},
		"partitioned consumers":                   {2, false, deleteConsumers},
		"partitioned consumers during handler":    {2, true, deleteConsumers},
		"stream made anew":                        {0, false, remakeStream},
		"stream made anew with partitions":        {2, false, remakeStream},
		"stream made anew, partitioned, handling": {2, true, remakeStream},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := integrationStream(t, "DELETED", []string{"deleted.>"})
			cfg.Partitions = tc.partitions
			// A topic of its own: an earlier case may leave a partition leased.
			topic := "deleted." + strings.NewReplacer(" ", "-", ",", "").Replace(name)
			c, handling, release := subscribed(t, cfg, topic)
			if tc.busy {
				publishTo(t, cfg, topic, "one")
				handled(t, handling, "one")
			}
			tc.remove(t, cfg)
			release <- struct{}{}
			stopped := make(chan error, 1)
			go func() { stopped <- c.Wait() }()
			select {
			case err := <-stopped:
				if !errors.Is(err, jetstream.ErrConsumerDeleted) {
					t.Fatal(err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("the consumer still runs without its durable")
			}
		})
	}
}

func publishTo(t *testing.T, cfg nats.Config, topic, id string) {
	t.Helper()
	var p dove.Publisher = nats.NewPublisher(cfg.JS)
	if cfg.Partitions > 0 {
		p = nats.NewPartitionedPublisher(cfg.JS, cfg.Partitions)
	}
	if err := p.Publish(t.Context(), dove.Message{Topic: topic, ID: id, Key: id}); err != nil {
		t.Fatal(err)
	}
}

// A durable made anew under the same name before the check is used again.
func TestIntegrationNATSRemadeConsumerResumes(t *testing.T) {
	for name, partitions := range map[string]int{"single": 0, "partitioned": 2} {
		t.Run(name, func(t *testing.T) {
			cfg := integrationStream(t, "REMADE", []string{"remade.>"})
			cfg.Partitions = partitions
			_, handling, release := subscribed(t, cfg, "remade.jobs")
			publishTo(t, cfg, "remade.jobs", "one")
			handled(t, handling, "one")
			deleteConsumers(t, cfg)
			other, err := nats.NewSubscription(cfg, nats.Subscription{Topic: "remade.jobs", Group: "g"})
			if err != nil {
				t.Fatal(err)
			}
			_ = other.Close()
			publishTo(t, cfg, "remade.jobs", "two")
			for range 4 {
				release <- struct{}{}
			}
			handled(t, handling, "two")
		})
	}
}

// A server that is away for longer than several checks, and comes back with
// its streams, stops nothing. The script starts a server of its own for this
// test, which stops and starts it.
func TestIntegrationNATSServerRestart(t *testing.T) {
	server := restartableServer(t)
	conn := server.connect()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "RESTART", Subjects: []string{"restart.>"}}); err != nil {
		t.Fatal(err)
	}
	single := nats.Config{JS: js, Stream: "RESTART"}
	parted := nats.Config{JS: js, Stream: "RESTART", Partitions: 2}
	c1, handling1, release1 := subscribed(t, single, "restart.single")
	c2, handling2, release2 := subscribed(t, parted, "restart.parted")
	publishTo(t, single, "restart.single", "before")
	publishTo(t, parted, "restart.parted", "before")
	handled(t, handling1, "before")
	handled(t, handling2, "before")
	server.docker("stop")
	for range 8 {
		release1 <- struct{}{}
		release2 <- struct{}{}
	}
	time.Sleep(15 * time.Second)
	server.docker("start")
	server.await(conn)
	publishTo(t, single, "restart.single", "after")
	publishTo(t, parted, "restart.parted", "after")
	handled(t, handling1, "after")
	handled(t, handling2, "after")
	for _, c := range []*dove.Consumer{c1, c2} {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}
}

// restartable is the server that the script starts for tests that stop it.
type restartable struct {
	t         *testing.T
	container string
}

func restartableServer(t *testing.T) restartable {
	t.Helper()
	container := os.Getenv("NATS_RESTART_CONTAINER")
	if container == "" {
		t.Skip("NATS_RESTART_CONTAINER is not set")
	}
	return restartable{t, container}
}

// docker runs a docker command, stop or start, on the container.
func (r restartable) docker(command string) {
	r.t.Helper()
	if out, err := exec.Command("docker", command, r.container).CombinedOutput(); err != nil {
		r.t.Fatalf("docker %s: %v: %s", command, err, out)
	}
}

// dial skips the lookup of the host, a made-up name that only the dialer needs
// to know: where DNS takes seconds to refuse it, Conn.Close waits for that.
func (r restartable) dial() (*natsgo.Conn, error) {
	return natsgo.Connect("nats://restarted:4222", natsgo.SetCustomDialer(containerDialer(r.container)), natsgo.SkipHostLookup(), natsgo.MaxReconnects(-1),
		natsgo.ReconnectWait(100*time.Millisecond), natsgo.RetryOnFailedConnect(true))
}

func (r restartable) connect() *natsgo.Conn {
	r.t.Helper()
	conn, err := r.dial()
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(conn.Close)
	r.await(conn)
	return conn
}

func (r restartable) await(conn *natsgo.Conn) {
	r.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !conn.IsConnected(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			r.t.Fatal("not connected", conn.LastError())
		}
	}
}

// containerDialer dials a container's NATS port, which Docker may publish at
// another host port after a restart.
type containerDialer string

func (d containerDialer) Dial(network, _ string) (net.Conn, error) {
	out, err := exec.Command("docker", "port", string(d), "4222/tcp").Output()
	if err != nil {
		return nil, err
	}
	addr, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
	return net.DialTimeout(network, addr, 2*time.Second)
}
