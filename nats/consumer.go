package nats

import (
	"cmp"
	"math"
	"time"

	"github.com/luminyra/dove"
)

// NewConsumer returns a consumer that gives the messages of sub, on the stream
// of cfg, to h: a dove.Consumer of a [Subscriber], for a service that consumes
// the events of another. It neither needs the stream at the start nor stops
// when the stream or the durable is deleted, but runs until its Shutdown or
// Close. The subscriber logs with c.Logger. For a connection of the
// subscriber's own, use NewSubscriber and dove.NewConsumer.
//
// The zero retry settings of c differ from those of dove.NewConsumer, whose
// five attempts within two seconds would lose the events of a short outage of
// the handler's database. Here a failing event is delivered again after a
// second, then ever later, up to five minutes apart:
//
//   - MaxAttempts of zero never gives an event up, as long as the stream keeps
//     it, unless c.DeadLetter takes those given up: then it selects five.
//   - Backoff.Delay, Backoff.MaxDelay and Backoff.Jitter of zero select a
//     second, five minutes and 0.2.
//
// So h must mark an event that no retry can handle, such as a malformed one,
// with dove.Permanent, which drops it with a log entry or sends it to
// c.DeadLetter. With dove.OrderByKey, an event that keeps failing also holds
// up those that follow it in its lane; set MaxAttempts there.
//
// NewConsumer fails when cfg or sub is invalid; the consumer's Start checks c.
func NewConsumer(cfg Config, sub Subscription, h dove.Handler, c dove.ConsumerConfig) (*dove.Consumer, error) {
	src, err := NewSubscriber(cfg, sub, SubscriberOptions{Logger: c.Logger})
	if err != nil {
		return nil, err
	}
	return dove.NewConsumer(src, h, patient(c)), nil
}

// patient fills in the retry settings of NewConsumer.
func patient(c dove.ConsumerConfig) dove.ConsumerConfig {
	if c.MaxAttempts == 0 && c.DeadLetter == nil {
		c.MaxAttempts = math.MaxInt32
	}
	c.Backoff.Delay = cmp.Or(c.Backoff.Delay, time.Second)
	c.Backoff.MaxDelay = cmp.Or(c.Backoff.MaxDelay, max(5*time.Minute, c.Backoff.Delay))
	c.Backoff.Jitter = cmp.Or(c.Backoff.Jitter, 0.2)
	return c
}
