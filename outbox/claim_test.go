package outbox

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/tick"
)

// Claims of one occurrence go to one replica until they expire.
func TestClaimer(t *testing.T) {
	o := openOutbox(t)
	c := o.Claimer()
	ctx := t.Context()
	soon := time.Now().Add(time.Hour)
	if won, err := c.Claim(ctx, "job@1", soon); err != nil || !won {
		t.Fatal(won, err)
	}
	if won, err := openHandle(t, o, "").Claimer().Claim(ctx, "job@1", soon); err != nil || won {
		t.Fatal("claimed twice", won, err)
	}
	if won, err := c.Claim(ctx, "job@2", soon); err != nil || !won {
		t.Fatal(won, err)
	}
	if _, err := c.Claim(ctx, "job@3", time.Now().Add(-time.Second)); err == nil {
		t.Fatal("claimed after expiry")
	}
	execRelaySQL(t, o, "UPDATE dove_outbox_dedup SET expires=1")
	if won, err := c.Claim(ctx, "job@1", soon); err != nil || !won {
		t.Fatal("expired claim kept", won, err)
	}
	execRelaySQL(t, o, "DROP TABLE dove_outbox_dedup")
	if _, err := c.Claim(ctx, "job@4", soon); err == nil {
		t.Fatal("missing table")
	}
	if _, _, err := c.(tick.Holder).Hold(ctx, "job", soon); err == nil {
		t.Fatal("missing table")
	}
}

// A claim that reaches the database only after the occurrence expired is
// refused: the winner's row may have lapsed by then, or have been deleted.
func TestClaimerLateArrival(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			o := openOutbox(t)
			c := o.Claimer()
			ctx := t.Context()
			expires := time.Now().Add(time.Second)
			if won, err := c.Claim(ctx, "job@1", expires); err != nil || !won {
				t.Fatal(won, err)
			}
			o.db.SetMaxOpenConns(1)
			conn, err := o.db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				if won, err := c.Claim(ctx, "job@1", expires); err == nil || won {
					t.Errorf("deleted=%v: a late claim got %v, %v", deleted, won, err)
				}
			}()
			synctest.Wait() // The second claim waits for the connection.
			time.Sleep(2 * time.Second)
			if deleted {
				if _, err := conn.ExecContext(ctx, "DELETE FROM dove_outbox_dedup"); err != nil {
					t.Fatal(err)
				}
			}
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			<-done
		})
	}
}

// A lease keeps a job from running on two replicas at once until it is
// released or expires; a stale holder cannot release its successor's lease.
func TestClaimerHold(t *testing.T) {
	o := openOutbox(t)
	h := o.Claimer().(tick.Holder)
	ctx := t.Context()
	soon := time.Now().Add(time.Hour)
	release, ok, err := h.Hold(ctx, "job", soon)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, ok, err := h.Hold(ctx, "job", soon); err != nil || ok {
		t.Fatal("held twice", ok, err)
	}
	if err := release(ctx); err != nil {
		t.Fatal(err)
	}
	next, ok, err := h.Hold(ctx, "job", soon)
	if err != nil || !ok {
		t.Fatal("release kept the lease", ok, err)
	}
	if err := release(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := h.Hold(ctx, "job", soon); ok {
		t.Fatal("stale release removed the successor's lease")
	}
	if err := next(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := h.Hold(ctx, "job", time.Now().Add(-time.Second)); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, ok, err := h.Hold(ctx, "job", soon); err != nil || !ok {
		t.Fatal("expired lease kept", ok, err)
	}
}

// Schedulers sharing the outbox run a Skip job on one replica at a time.
func TestClaimerKeepsReplicasFromOverlapping(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := openOutbox(t)
		var running, overlaps, runs atomic.Int32
		var schedulers []*tick.Scheduler
		for range 3 {
			s := &tick.Scheduler{Claimer: o.Claimer()}
			s.Add(tick.Job{Name: "report", Schedule: tick.Every(time.Minute), Overlap: tick.Skip, Timeout: 3 * time.Minute, Run: func(ctx context.Context) error {
				if running.Add(1) > 1 {
					overlaps.Add(1)
				}
				runs.Add(1)
				time.Sleep(150 * time.Second)
				running.Add(-1)
				return nil
			}})
			if err := s.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			schedulers = append(schedulers, s)
		}
		time.Sleep(10 * time.Minute)
		var wg sync.WaitGroup
		for _, s := range schedulers {
			wg.Go(func() { _ = s.Close() })
		}
		wg.Wait()
		if overlaps.Load() != 0 || runs.Load() < 3 || runs.Load() > 5 {
			t.Fatalf("%d runs, %d overlaps", runs.Load(), overlaps.Load())
		}
	})
}
