//go:build integration

package nats

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/luminyra/dove"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type failedAck struct{ jetstream.Msg }

func (failedAck) DoubleAck(context.Context) error { return fail }

func TestIntegrationFailedAckRedelivery(t *testing.T) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		t.Fatal("NATS_URL is not set; run make integration-nats")
	}
	conn, err := natsgo.Connect(url)
	requireOK(t, err)
	defer conn.Close()
	js, err := jetstream.New(conn)
	requireOK(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), leaseTTL+15*time.Second)
	defer cancel()
	const stream = "FAILEDACK"
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{"failedack.>"}})
	requireOK(t, err)
	defer js.DeleteStream(context.Background(), stream)
	cfg := Config{JS: js, Stream: stream, Topic: "failedack.jobs", Group: "test", Partitions: 1, AckWait: time.Second}
	s := sourceFor(t, cfg)
	defer s.Close()
	p := NewPartitionedPublisher(js, 1)
	requireOK(t, p.Publish(ctx, dove.Message{Topic: cfg.Topic, ID: "first"}, dove.Message{Topic: cfg.Topic, ID: "next"}))
	batch, err := s.Fetch(ctx, 1)
	requireOK(t, err)
	d := batch[0].(*delivery)
	d.mu.Lock()
	d.raw = failedAck{d.raw}
	d.mu.Unlock()
	requireError(t, d.Ack(ctx), fail)
	for i, id := range []string{"first", "next"} {
		batch, err = s.Fetch(ctx, 1)
		requireOK(t, err)
		if batch[0].Message().ID != id || i == 0 && batch[0].Attempt() <= 1 {
			t.Fatal(batch)
		}
		requireOK(t, batch[0].Ack(ctx))
	}
}
