package nats

import (
	"testing"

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
