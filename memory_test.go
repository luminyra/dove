package dove_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/dove/dovetest"
)

func TestMemoryContract(t *testing.T) {
	dovetest.Run(t, dovetest.Features{ConsumerGroups: true, Persistent: true, Delay: true, KeyOrder: true, Atomic: true, PublishDedup: true, Reject: true, Describe: true}, func(*testing.T) dove.Broker { return dove.NewMemory() })
}

func TestMemorySchedulingAndOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		b := dove.NewMemory()
		s, err := b.Subscribe("orders", "payments")
		if err != nil {
			t.Fatal(err)
		}
		replica, err := b.Subscribe("orders", "payments")
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		if err := b.Publish(ctx, dove.Message{Topic: "orders", ID: "delayed", Key: "a", DeliverAt: now.Add(time.Hour)}, dove.Message{Topic: "orders", ID: "quick", Key: "a"}, dove.Message{Topic: "orders", ID: "quick-2", Key: "a"}, dove.Message{Topic: "orders", ID: "other", Key: "b"}); err != nil {
			t.Fatal(err)
		}
		one, err := s.Fetch(ctx, 1)
		if err != nil || one[0].Message().ID != "quick" {
			t.Fatal(one, err)
		}
		other, err := replica.Fetch(ctx, 5)
		if err != nil || len(other) != 1 || other[0].Message().ID != "other" {
			t.Fatal(other, err)
		}
		second, err := s.Fetch(ctx, 5)
		if err != nil || len(second) != 1 || second[0].Message().ID != "quick-2" {
			t.Fatal(second, err)
		}
		for _, d := range append(append(one, second...), other...) {
			if err := d.Ack(ctx); err != nil {
				t.Fatal(err)
			}
		}
		ds, err := s.Fetch(ctx, 1)
		if err != nil || ds[0].Message().ID != "delayed" || !time.Now().Equal(now.Add(time.Hour)) {
			t.Fatal(ds, err, time.Now())
		}

		d := ds[0]
		if err := d.(dove.RejectableDelivery).Reject(ctx, time.Minute); err != nil {
			t.Fatal(err)
		}
		due, err := replica.Fetch(ctx, 1)
		if err != nil || len(due[0].Message().Headers) != 0 || due[0].(dove.RejectableDelivery).Rejected() != 1 || time.Since(now) != time.Hour+time.Minute {
			t.Fatal(due, err)
		}
		var m dove.Message
		var native *dove.Memory
		if !b.As(&native) || native != b || !s.As(&native) || !due[0].As(&m) || m.ID != "delayed" {
			t.Fatal("native views")
		}
		for _, bad := range []any{nil, 123, (**dove.Memory)(nil), (*[]dove.Capability)(nil)} {
			if b.As(bad) || s.As(bad) || d.As(bad) {
				t.Fatal("unexpected view")
			}
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err = s.Fetch(ctx, 1); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		if err = b.Publish(ctx, m); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		if _, err = b.Subscribe("orders", "other"); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		if _, err = b.Subscribe("", ""); err == nil {
			t.Fatal("accepted empty subscription")
		}
		if err = due[0].Ack(ctx); err == nil {
			t.Fatal("acked after broker closed")
		}
	})
}

func TestCloseWakesFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := dove.NewMemory()
		s, _ := b.Subscribe("orders", "group")
		done := make(chan error, 1)
		go func() { _, err := s.Fetch(t.Context(), 1); done <- err }()
		synctest.Wait()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := s.Fetch(ctx, 1); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
