package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/internal/envelope"
	"github.com/nats-io/nats.go/jetstream"
)

func supportsBatchIDs(version string) bool {
	var major, minor, patch int
	if _, err := fmt.Sscanf(version, "%d.%d.%d", &major, &minor, &patch); err != nil {
		return false
	}
	return major > 2 || major == 2 && (minor > 12 || minor == 12 && patch >= 1)
}

// PublishAtomic commits a batch to one configured stream using JetStream's
// atomic publish protocol. A new request must receive the final commit ack.
func (b *broker) PublishAtomic(ctx context.Context, ms ...dove.Message) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return io.ErrClosedPipe
	}
	if b.atomicRequest == nil {
		return unavailable("atomic")
	}
	raw, err := b.prepare(ms)
	if err != nil {
		return err
	}
	id, _ := envelope.Stamp("", time.Time{})
	for i, msg := range raw {
		msg.Header.Set("Nats-Batch-Id", id)
		msg.Header.Set("Nats-Batch-Sequence", strconv.Itoa(i+1))
		msg.Header.Set(jetstream.ExpectedStreamHeader, b.cfg.Stream)
		final := i+1 == len(raw)
		if final {
			msg.Header.Set("Nats-Batch-Commit", "1")
		}
		timeout, cancel := context.WithTimeout(ctx, b.cfg.Timeout)
		reply, err := b.atomicRequest(timeout, msg)
		cancel()
		if err != nil {
			return publishError(err)
		}
		if !final && len(reply.Data) == 0 {
			continue
		}
		var ack struct {
			Error  *jetstream.APIError `json:"error"`
			Stream string              `json:"stream"`
			Seq    uint64              `json:"seq"`
			Batch  string              `json:"batch"`
			Count  int                 `json:"count"`
		}
		if err := json.Unmarshal(reply.Data, &ack); err != nil {
			return err
		}
		if ack.Error != nil {
			return ack.Error
		}
		if !final || ack.Stream != b.cfg.Stream || ack.Seq == 0 || ack.Batch != id || ack.Count != len(raw) {
			return errors.New("dove/nats: invalid atomic batch acknowledgement")
		}
	}
	return nil
}
