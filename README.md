<img align="right" src="https://images.luminyra.dev/luminyra/github/dove/logo-v5.webp" alt="A flying dove carrying a sealed letter." width="96" height="96">

# dove

At-least-once event delivery for Go 1.27. A publisher sends messages and a
consumer runs an idempotent handler for each delivery. A source belongs to one
topic and consumer group. Replicas in the same group share work. For hops
where speed matters more than durability, [direct delivery](#push-to-a-node)
pushes a message to a named node at most once, and
[request and reply](#ask-a-service-and-wait-for-the-answer) asks a service
and waits for its answer.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/dove/cover-v4.webp" alt="A carrier dove flies along a dotted route with a letter." width="640"></p>

## Process an order

```go
broker := dove.NewMemory()
source, err := broker.Subscribe("orders.created", "payments")
if err != nil {
    return err
}
consumer := dove.NewConsumer(source, chargeOrder, dove.ConsumerConfig{
    MaxAttempts: 5,
    DeadLetter:  broker,
})
app.Add(srv.Serve("payments", consumer))
```

Publish an order with `broker.Publish(ctx, dove.Message{Topic: "orders.created",
Key: orderID, Payload: body})`. Unless supplied, the publisher sets a UUIDv7 ID
and the publication time. Use the same application-supplied ID when retrying
a publish with an uncertain outcome. Store handled IDs with business effects
so a repeated delivery cannot charge twice.

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/dove/demo-v4.webp"><img src="https://images.luminyra.dev/luminyra/github/dove/demo-v4.webp" alt="The first attempt fails temporarily. The handler succeeds on redelivery and the consumer acknowledges the event." width="760"></a></p>

The consumer acknowledges a successful handler. Errors and panics trigger
redelivery after `resil.Retry.Backoff`. A permanent error or the last attempt
publishes to `<topic>.dlq`, preserving the ID, payload, and headers and adding
`dove-original-topic`, `dove-error`, and `dove-attempt`. Transient publication failures retry with backoff, in place for ordered consumers. Start validates DeadLetterTopic against the source topic (a sample for unknown or wildcard topics). The consumer checks every destination again at delivery. Invalid topics and permanent publish failures delay redelivery with Nack. The dove-error header is single-line UTF-8 capped at 1 KiB. Only ErrTooLarge after truncation drops the original with an error log and increments Consumer.DeadLetterDrops(). Without a
dead-letter publisher, the consumer logs the exhausted delivery and acknowledges
it, so the message is lost: `Start` warns once that no `DeadLetter` is
configured, and `Consumer.Discards()` counts these messages. Use `dove.LogAttrs` with an obs log handler to include the topic, message ID,
attempt, group and, when available, `messaging.system`.

Concurrency defaults to one, the handler deadline to 30 seconds, and the
attempt limit to five. A handler should honor its context; one that returns
nil after its deadline still succeeded and is acknowledged, with a warning.
Shutdown stops fetching and waits for active handlers. Close cancels them and
closes the source without waiting for them; `Wait` does. Each handler can
extract tracing context from the message's Headers.

A failed `Ack`, `Nack` or `Reject` is logged with the message ID and the broker
redelivers the message; the consumer keeps running. A failed `Fetch` is retried
after `Backoff`, waiting at most 30 seconds. `Wait` returns a Fetch error only
when the source is closed (`io.ErrClosedPipe`), reports `ErrUnsupported`, or
marks the error with `dove.Permanent`, as a source does for failures that no
retry can clear. A source must report its closing with `io.ErrClosedPipe`;
`dovetest.Run` checks it, and a consumer keeps retrying any other error until
it is shut down. A publisher should likewise mark a message it can never send
with `dove.Permanent`; the NATS publishers mark a message larger than the
server accepts and one with a header key that NATS cannot carry.

## Payloads, ordering and batches

Use `dove.Encode` to select a codec at publication. `dove.Typed` reads the content type through a codec registry and treats decoding errors as permanent. A message without this header uses the first registered codec.

Each `Fetch(ctx, max)` returns between one and max receipts. Call `Ack(ctx)` on success or `Nack(ctx, delay)` to request redelivery. Use `OrderByKey` to retry a failed key in place while other lanes keep working. Start checks for a key-ordered source. `NewBatchConsumer` groups messages by count or elapsed time since the first receipt. A `BatchError` identifies individual failures by index. Handlers must tolerate retries. Batches are handled one at a time: `Concurrency` only sets how many `OrderByKey` lanes run in parallel, and `Start` refuses `Middleware`, which wraps single-message handlers only.

`dove.Guard` adapts a circuit breaker or limiter into middleware. Memory and NATS implement `dove.RejectableDelivery`. Calling `Reject(ctx, delay)` schedules redelivery and increments the group's rejection count. The consumer checks `Attempt() - Rejected()` against its failure budget, and waits `Backoff` of the failures before a retry and `Backoff` of the rejections, at most 30 seconds, before a rejected delivery comes back, so a long-open circuit does not push recovery out by hours. Application headers stay independent of the count.

With the default ordering, the consumer calls `Reject` for a policy rejection, including a rejected index in a `BatchError`. For a delivery without this capability, it calls `Nack` and logs one warning per consumer. Those rejections count toward the attempt limit. With `OrderByKey`, the consumer holds the receipt and retries the handler in place so a later message with the same key waits. Rejections during that wait are accounted for locally.

Use `dove.FromContext(ctx)` inside a handler to read its `HandlerInfo`. A source implementing `dove.DescribedSource` supplies the messaging system, topic and group through `Describe()`. A single-message handler also receives the message ID and one-based attempt. A batch handler receives the subscription fields, with an empty message ID and a zero attempt.

`dove.Dedup` takes a store and group name; an empty group selects the one the consumer's source describes. A store of your own records `dove.DedupOwner(ctx)` with each lease and completes or releases only its own. A delivery that the broker can withdraw, such as a partitioned NATS receipt whose lease was lost, implements `dove.RevocableDelivery`: the consumer cancels its handler and abandons it instead of settling it. Its in-process store bounds memory, leases in-flight IDs and reclaims expired records before evicting completed records in LRU order. An evicted ID may be handled again. Set the lease longer than the handler timeout. Completion and release outlive the handler's deadline by up to five seconds, so a timed-out attempt frees its lease for the redelivery. A delivery that finds another live lease fails with `dove.ErrInFlight`, which the consumer treats like a policy rejection: it is redelivered after at most 30 seconds and does not count toward the attempt limit. Store completion and application writes in one transaction for durable, effectively-once effects.

`dove.PublisherSystem(p)` names the messaging system of a publisher that implements `dove.SystemPublisher`, such as `"memory"` or `"nats"`, for telemetry. `dove.Supports` checks optional features before deployment. Memory schedules by DeliverAt, suppresses repeated IDs within a topic, supports atomic batches and pins an active key to a single replica. Its broker and source expose the parent broker through As with a pointer to a *Memory; its delivery exposes a snapshot through a *Message.

## Share an event format

A service that tells others of its events declares their types and data in a
package that any service can import. The `envelope` module,
`github.com/luminyra/dove/envelope`, holds what such packages share and
requires nothing but the standard library, neither dove nor NATS:

- `envelope.Type`, with `Matches` and `MatchesAny` for patterns such as `order.*`;
- `envelope.Subject(prefix, app, type)` and the filters `envelope.Subjects(prefix, app)` and `envelope.Filter(prefix, app, types)`;
- `envelope.Message[D]`, the JSON body `{"type":…,"timestamp":…,"data":…}`, whose ID travels outside it;
- `TypeOf`, `Decode` and `Deliver` to read a body, and `HeadOf` for what every body says.

Every service keeps to the same contract, so that a program can read the events of any:

| | |
|---|---|
| App | `data.appId`, in every event |
| User | `data.userId`: whom the event is about, or who did what it tells of, a user or a machine that acts as one. An event of nobody, such as a release, has none |
| Event ID | Not in the body: dove's message ID, the `Dove-Id` header on NATS, and the `webhook-id` header of a webhook. A repeated delivery, and the same event by either way, has the same ID. Drop one already handled |
| Time | `timestamp`, when it happened, RFC 3339 in UTC |
| Names | Camel case, those of the service's API |
| Version | None. A service adds types and fields, which a receiver ignores until it knows them; what changes its meaning gets a new type |
| Subject | `<prefix>.<app>.<type>`, such as `shop.events.acme.order.paid` |

What concerns several apps, such as a user they share, is an event for each,
with an ID and an `appId` of its own.

The app is always one token of the subject: letters, digits, `-` and `_`
stand for themselves, and any other byte is written as `%` and two hexadecimal
digits, so the app `acme.eu` has `shop.events.acme%2Eeu.order.paid`. An event
of no app has `_` in that place. `Subjects(prefix, "acme")` is
`shop.events.acme.>`, and `Filter(prefix, "", "order.>")` is
`shop.events.*.order.>`, for every app.

### Let an app read its own events alone

Give the app a NATS account of its own, and make its consumer for it. The app
imports two subjects of the platform's account, to take what that consumer
filters and to acknowledge it, and nothing else:

```
accounts {
  PLATFORM {
    jetstream: enabled
    users: [ ... ]
    exports: [
      { service: "$JS.API.CONSUMER.MSG.NEXT.SHOP_EVENTS.acme", response_type: stream, accounts: [ACME] }
      { service: "$JS.ACK.SHOP_EVENTS.acme.>", accounts: [ACME] }
    ]
  }
  ACME {
    limits: { max_connections: 4, max_subscriptions: 100, max_payload: 4KB }
    users: [ ... ]
    imports: [
      { service: { account: PLATFORM, subject: "$JS.API.CONSUMER.MSG.NEXT.SHOP_EVENTS.acme" }, to: "$JS.grant.API.CONSUMER.MSG.NEXT.SHOP_EVENTS.acme" }
      { service: { account: PLATFORM, subject: "$JS.ACK.SHOP_EVENTS.acme.>" } }
    ]
  }
}
```

The operator makes the durable `acme` on `SHOP_EVENTS` with the filter
`envelope.Subjects("shop.events", "acme")`, explicit acknowledgement and a
`MaxRequestBatch` of 64 or more. The app then needs a connection and the two
names:

```go
events := shop.Events{AppID: "acme", OrderPaid: ship}
consumer, err := nats.NewGrantConsumer(conn, nats.Grant{Stream: "SHOP_EVENTS", Consumer: "acme"}, events.Dove(), dove.ConsumerConfig{})
```

After adding an account, restart NATS, or send it `HUP` twice: NATS 2.12 leaves
out what a new account imports until it loads its configuration a second time.
The consumer logs until then that the server answers nobody. It also starts
before NATS does, on a connection with `ConnectOptions.Retry`, and goes on after
an outage: while there is no connection it logs so and asks for nothing.

Do not give the app more than that, and permissions in a shared account are not
enough:

- NATS does not check the reply subject of a request against permissions, only against the account. In the platform's account, an app that pulls with the reply `shop.events.other.order.paid` writes to another app's events, and with one of its own it fills the stream.
- Whoever may create a consumer says where the server delivers to, which may be any subject of the platform's account that somebody listens to.
- A request for information about a consumer or a stream waits in a queue that every account shares.

NATS has no rate limit. An app that sends requests as fast as it can, on one
connection or more, still takes the server's time from everyone. An app that is
not trusted that far belongs on a server of its own, or gets a webhook.

A receiver compares `data.appId` with the app it serves, as
`envelope.ForApp` and the `AppID` of a service's `Events` do. The
[configuration that the tests use](nats/testdata/accounts.conf) also limits the
app's user to the two subjects.

A subscriber warns when its stream takes no subject of the topic, as with a
typing error in either: JetStream makes such a consumer without complaint, and
nothing ever arrives. An account without `$JS.API.STREAM.INFO.<stream>` goes
without that warning. The connection's log then has one line on the refused
request instead, which does no harm. A granted consumer has the filter that the
operator gave it, and makes no such check.

A body that does not decode, or whose data does not fit its type, fails with
`envelope.ErrMalformed`. A service's SDK gives each event to a function of its
type, and a webhook receiver and a consumer share it: `dove.EventHandler`
turns it into a handler that marks malformed bodies with `dove.Permanent` and
retries the function's own errors.

```go
func (e Events) Handle(ctx context.Context, id string, body []byte) error {
    t, err := envelope.TypeOf(body)
    if err != nil {
        return err
    }
    switch t {
    case OrderPaid:
        return envelope.Deliver(ctx, id, body, e.OrderPaid)
    }
    return nil // a type added later
}

consumer := dove.NewConsumer(source, dove.EventHandler(events.Handle, envelope.ErrMalformed), cfg)
```

## Choose a source

- **Memory** keeps topic history in process and supports consumer groups and
  delayed redelivery. Storage lasts for the lifetime of the broker.
- **NATS JetStream** opens an existing stream with `nats.NewBroker`. Enable
  `AllowMsgSchedules` for server-side delivery schedules. Invalid topics and messages exceeding the server payload limit fail permanently. Oversized messages also match `dove.ErrTooLarge`. Ordinary publications
  deduplicate each topic and message ID within the stream's duplicate window.
  Numbered partition subjects and renewable KV claims keep one replica per
  active key. Configure the same partition count on each replica. An
  unpartitioned `nats.NewSource` names its durable after the group and the
  topic, such as `payments_orders-created_1a2b3c4d`, so one group can
  subscribe to several topics, and it refuses to point an existing durable at
  another subject. Releases before this one named it after the bare group:
  set `Config.Durable` to the group name to resume that durable where it
  stopped, or the new durable starts from the beginning of the stream. Fetch
  waits out leader elections and server restarts. A deleted consumer or stream,
  a permission violation or a closed connection stops the consumer. When pulls
  go unanswered, the source asks the server whether its durable still exists
  and stops with `jetstream.ErrConsumerDeleted` once it is told twice that it
  does not; a timeout, a lost connection or a missing leader never counts as a
  deletion. `NewSubscription` makes the durable again, starting where
  `DeliverPolicy` says, and [`NewSubscriber`](#outlive-the-stream) does so by
  itself. A durable already made anew under the same name is used on. A failed
  claim renewal cancels only that partition's handler, leaving its message to
  be redelivered once the claim expires. A failed settlement stops the heartbeat. An unconfirmed message can be redelivered after AckWait and any remaining partition lease expire. Settlements and claim renewals of
  different receipts run in parallel. Idle partitions are polled less often,
  down to once a second. Publish to partitioned topics with
  `nats.NewPartitionedPublisher(js, partitions)` or the broker; a plain
  `nats.NewPublisher` sends to the bare topic, which no partitioned source
  reads. `Config.Consumer` adjusts the durable consumers dove creates, such as
  `DeliverPolicy` for a new group. `nats.NewSubscription(cfg, sub)` takes the
  topic, group and durable in a `nats.Subscription`, apart from the connection
  settings, and replaces `NewSource` with the same fields in `Config`.
  A message due later waits under `<topic>._dove_due.<id>`, so a stream that
  lists its subjects needs `<topic>._dove_due.*`; a stream covering only the
  `<topic>._mq_due.*` subjects of earlier releases is still scheduled to, and
  their pending schedules still fire. Protective rejection counts expire with
  the stream's `MaxAge`: a source updates its `DOVE_META_<hash>` bucket's TTL
  when it first rejects a message, and uses the bucket as it is if the server
  refuses. To set it by hand, run
  `nats stream edit KV_DOVE_META_<hash> --max-age <MaxAge>`.
  Atomic batches require one stream with `AllowAtomicPublish`. Servers from
  2.12.1 support the message ID header inside a batch. The transport module
  requires `coll` v0.1.1 for batch preparation.

Run `go run ./examples/orders` for an in-process example. Run `make check` for
every module. The `integration-nats` and
`integration-outbox` targets start disposable Docker servers and exercise
their actual delivery and transaction semantics.


Open the NATS connection with `nats.Connect`. It reconnects for as long as
the connection is open, also while the server refuses its credentials, as
during a rotation, and logs disconnections, reconnections and
asynchronous errors. `nats.Connection` carries `toml` and `env` tags, so a
service can put it in its conf configuration:

```go
conn, err := nats.Connect(cfg.NATS, nats.ConnectOptions{Name: "orders", Logger: logger})
```

`ConnectOptions.Retry` lets the service start before NATS: `Connect` returns
at once, keeps connecting in the background and logs why it is not connected
yet and when it is. An error that repeats, from the same server, is logged
again only every ten minutes, also when it is that the server refuses the
credentials. Publish through an outbox relay with
`nats.NewStreamPublisher` and consume with `nats.NewConsumer`, both described
below, and nothing else has to wait for the connection: the outbox keeps the
events, and the subscription is made once there is a connection and a stream.
Such a service needs no readiness check on NATS. A failed check would take it
out of service discovery and stop the requests it can still answer; record the
connection as a metric, as `oteldove.ObserveConnection` does.

A service that owns the stream of its events publishes with
`nats.NewStreamPublisher`, which creates the stream before the first
publication when there is none of its name and leaves an existing one as its
owner configured it. A publication that finds no stream, as after it was
deleted, fails, and the next one creates it again, so give the publisher to
an outbox relay or retry. Timeouts and lost connections cost no lookup of the
stream, so an outage does not end in a burst of them. `nats.EnsureStream` does
the check alone, such as before `nats.NewBroker`.

```go
publisher := nats.NewStreamPublisher(js, jetstream.StreamConfig{
    Name: "ORDERS", Subjects: []string{"orders.>"}, MaxAge: 7 * 24 * time.Hour,
})
app.Add(srv.Serve("relay", box.Relay(publisher, outbox.RelayConfig{})))
```

### Outlive the stream

A service that consumes the events of another should start before that service
has created its stream, and serve on when the stream is deleted. The consumer
of `nats.NewConsumer` does both, and runs until its `Shutdown`:

```go
charge, err := nats.NewConsumer(
    nats.Config{JS: js, Stream: "ORDERS"},
    nats.Subscription{Topic: "orders.paid", Group: "payments"},
    chargeOrder, dove.ConsumerConfig{Concurrency: 4, Logger: logger},
)
if err != nil {
    return err
}
app.Add(srv.Serve("orders", charge))
```

A failing event is delivered again after a second, then ever later, up to five
minutes apart, for as long as the stream keeps it, so an outage of the
handler's database loses none. The handler marks an event that no retry can
handle with `dove.Permanent`. `MaxAttempts` and `Backoff` change this, and with
a `DeadLetter` publisher an event is given up after five attempts unless
`MaxAttempts` says otherwise.

Underneath is `nats.NewSubscriber`, a source for a consumer of your own. It
subscribes on the first `Fetch`, and again whenever its durable or stream was
deleted; only `Close` ends it. The consumer waits its `Backoff`, at most 30
seconds, between tries, and logs each failure.

`Config.Consumer` sets where a new durable starts. By default it is the
beginning of the stream, also for a durable made again after its deletion;
with `jetstream.DeliverNewPolicy` the group skips what was published before,
and what is published between the deletion and the next subscription.
`SubscriberOptions.Connect` gives the subscriber a connection of its own,
which it opens again when it was closed for good and closes at the end; leave
it nil to share the connection of `Config.JS`. Handlers that run when the
subscription ends finish and settle on the old one. `Shutdown` waits for
running handlers within its context, also while the server is away.

## Push to a node

Some hops need speed more than durability, such as pushing a chat message to
the node that holds the recipient's connection, whose clients fill any gap
from the conversation's sequence numbers. A `dove.DirectBroker` sends each
message straight to the receivers listening on the inbox that its Topic
names, without storing it. `dove.NewDirect` works in process, for tests and
single-process applications; `nats.NewDirect` uses core NATS publish and
subscribe, not JetStream, on the subject `<prefix>.<inbox>`, with the prefix
`dove.direct` unless `DirectConfig.Prefix` sets another, the same for every
publisher and receiver. No stream should cover those subjects.

```go
direct, err := nats.NewDirect(nats.DirectConfig{Conn: conn, Prefix: "im.push"})
if err != nil {
    return err
}
receiver, err := direct.Listen(nodeID, "")
if err != nil {
    return err
}
inbox := dove.NewInbox(receiver, pushToConnections, dove.InboxConfig{
    Concurrency: 16,
    Ordering:    dove.OrderByKey,
})
app.Add(srv.Serve("push", inbox))
```

A chat service publishes with `direct.Publish(ctx, dove.Message{Topic: nodeID,
Key: conversationID, Payload: body})`; one call may address several nodes.
Delivery is **at most once**: nothing is stored, acknowledged or retried, so
a message is lost when no receiver listens, when its receiver falls behind,
when the connection drops or when the node restarts. Messages from one
publisher reach one receiver in publication order as long as they travel over
one connection; messages from different publishers, or from one publisher
over several connections, have no order. Keep the durable path, a `Broker`
with a `Consumer` or the outbox, for anything that must not be lost, such as
storing the message or counting it unread, and use the direct path only for
the copy that a lost message costs no more than a client's catch-up.

`Publish` stamps the ID and time as the durable publishers do and returns once
the connection holds the messages, without waiting for the server. A message
without receivers is discarded without an error. It refuses a future
`DeliverAt` with `ErrUnsupported`, and the NATS publisher marks a message
larger than the server accepts, or one with a header key that NATS cannot
carry, with `dove.Permanent`. `Listen(inbox, group)`
returns once the server has confirmed the subscription, within
`DirectConfig.Timeout`, so a later publication reaches it. Receivers with an
empty group each get every message, which suits a broadcast inbox; receivers
that share a group, a NATS queue group, get one copy between them. Headers
travel as with the durable path, so `oteldove.Publisher` can wrap a direct
publisher, and `oteldove.Middleware` in `InboxConfig.Middleware` continues
the trace.

`dove.NewInbox` runs a handler for each message of a receiver and is a srv
endpoint. Concurrency defaults to one, which keeps the receiver's order;
`OrderByKey` keeps the order of each key, such as a conversation, while
`Concurrency` lanes run in parallel. `dove.FromContext` returns the system,
the inbox as the topic, the group, the message ID and attempt one. A handler
error or panic is logged and the message is gone. Busy handlers stop the inbox
from receiving, and the receiver buffers what arrives meanwhile: up to
`DirectConfig.Pending` messages in process, 1024 by default, or, over NATS,
`PendingMsgs` and `PendingBytes`, the client's limits of 500,000 messages and
64 MiB by default, which the connection's `SubChanLen`, 65,536 by default,
also bounds. What arrives at a full buffer is dropped. `Receive` reports drops
with an error matching `dove.ErrDropped` whose `dove.DropCount` gives their
number, and the inbox logs them and passes the number to `InboxConfig.OnDrop`,
for a metric. The NATS client also reports `ErrSlowConsumer` to the
connection's error handler, which the application owns. `Shutdown` drains:
it unsubscribes, handles the messages already buffered and waits for running
handlers within its context. `Close` cancels handlers and discards the buffer.
`dovetest.RunDirect` checks a `DirectBroker` of your own; to wait for an
answer, [ask a service](#ask-a-service-and-wait-for-the-answer).

## Ask a service and wait for the answer

A gateway that forwards a client's command to the service behind it, and
returns that service's answer, needs a reply rather than a delivery. A
`dove.RequestBroker` sends a request to the responders of the subject that
its Topic names and waits for the first reply. `dove.NewExchange` works in
process, for tests and single-process applications; `nats.NewExchange` uses
core NATS request and reply, not JetStream, on the subject
`<prefix>.<subject>`, with the prefix `dove.rpc` unless
`ExchangeConfig.Prefix` sets another, the same for every requester and
responder, and replies come back through the connection's shared response
inbox. No stream should cover those subjects.

```go
exchange, err := nats.NewExchange(nats.ExchangeConfig{Conn: conn, Prefix: "im.rpc"})
if err != nil {
    return err
}
calls, err := exchange.Answer("chat", "chat")
if err != nil {
    return err
}
responder := dove.NewResponder(calls, handleChat, dove.ResponderConfig{
    Concurrency: 64,
    Middleware:  []dove.Middleware{oteldove.Middleware(ins)},
})
app.Add(srv.Serve("chat-rpc", responder))
```

The gateway asks with `exchange.Request(ctx, dove.Message{Topic: "chat",
ID: requestID, Payload: body, Headers: identity})`, which reaches
`im.rpc.chat`, and gives `ctx` the deadline it can wait. The payload is
opaque, and headers travel both ways, so the user, session, device, command
and trace context of a request reach the handler as they are. Responders that
share a group, a NATS queue group, take one request each between them, which
spreads the load over a service's replicas without service discovery;
responders without a group each get every request, and the first reply wins.
Nothing is stored or retried: a request without responders fails at once with
an error matching `dove.ErrNoResponders` (code `DOVE_NO_RESPONDERS`), which
NATS reports through its no-responders status, and a request or reply that is
lost, or a responder that falls behind or restarts, leaves the requester
waiting until `ctx` ends, when `Request` returns `ctx.Err()`. A request larger
than the transport carries, 1 MiB by default in process
(`ExchangeConfig.MaxPayload`) and the server's `max_payload` over NATS, fails
with `dove.ErrTooLarge` (code `DOVE_TOO_LARGE`), marked with `dove.Permanent`.
A future `DeliverAt` fails with `ErrUnsupported`. Retry only requests whose
handler is idempotent, since a lost reply does not mean a lost request.

A `dove.ReplyHandler` takes the request and returns the reply or an error.
The responder sends an error back in the reply's headers: `dove-error` holds
its message, `dove-error-code` its outermost `errs.Code` and
`dove-error-public` its outermost `errs.Public`, so a handler can wrap a
lower error with the code it means. Each header is single-line UTF-8 capped
at 1 KiB, as on a dead letter. `Request` turns such a reply into an
error that matches `dove.ErrRemote` and carries the same code and public
message, for the gateway to map to its client: `errs.Code.From(err)` returns
`NOT_FOUND` for a handler's `errs.New("no such chat",
errs.Code.Attr("NOT_FOUND"))`. A reply larger than the transport carries,
an error reply included, is replaced with such an error whose code is `DOVE_TOO_LARGE`, which also
matches `dove.ErrTooLarge`. A panic is recovered and sent back as an error
without a code. The responder logs errors without a code and panics as
failures and errors with a code at debug level, as answers. A successful
reply's Topic is the request's unless the handler sets one, and the
responder removes the error headers from it. `dove.ReplyError(reply)`
decodes these headers for a `RequestBroker` of your own.

`dove.NewResponder` is a srv endpoint, like an inbox. Concurrency defaults to
one and the handler deadline to 30 seconds. `Middleware`, such as
`oteldove.Middleware`, sees the request and the handler's error;
`dove.FromContext` returns the system, the subject as the topic, the group,
the request ID and attempt one. A receiver that falls behind drops requests,
which it reports as an inbox's receiver does, to the log and
`ResponderConfig.OnDrop`; over NATS, `ExchangeConfig.PendingMsgs` and
`PendingBytes` set its limits. `Shutdown` drains: it unsubscribes, answers
the requests already buffered and waits for running handlers within its
context, so a rolling restart loses no request that reached a replica.
`Close` cancels handlers and discards the buffer. `dovetest.RunRequest`
checks a `RequestBroker` of your own.

## Commit an event with an order

Apply `box.Schema()`, one statement at a time for the outbox's table prefix and dialect, or `outbox.Schema(dialect)` in a migration, and open the outbox with the application's SQL database. On PostgreSQL and MySQL, `Config.Table` may name a schema, such as `orders.dove_outbox`, for an application that keeps each service's tables in its own schema. Stage the event with `box.Publisher(tx).Publish(ctx, message)` before committing the order transaction. When the transaction travels in the context, as with `github.com/luminyra/cask`, `box.TxPublisher(db.TxOf)` returns one publisher that stages in whichever transaction the publishing context carries. Register `box.Relay(broker, outbox.RelayConfig{})` as a service endpoint. The relay polls every 500 milliseconds by default and preserves order per key; messages without a key have no order and are spread over lanes of their own. It claims a lane in a short transaction that writes a lease on the lane row, publishes outside any transaction, and records the results in a second short transaction, so a slow or failing broker never holds up the business transactions. Replicas forward different lanes in parallel; a lane whose relay crashed is taken over when its lease expires (`Lease`, 30 seconds by default), which can publish a message again. A key whose message fails holds back only its own later messages, for a delay that grows with each failed poll up to `Retry.MaxDelay` or five minutes: the other keys still go, and what was published is marked so that it is not published again. A failed second transaction is retried twice before the lane is left to its lease, after which the messages published but not marked go out again. One `Publish` locks the lanes of its keys in ascending order, so transactions staging the same keys cannot deadlock; a transaction that calls `Publish` several times should keep its keys in a consistent order. A relay forwards the lanes of a poll one after another by default; `Concurrency` forwards that many in parallel, each lane still in order, sharing the poll's `BatchSize` rows and taking a database connection each, so keep the pool larger. A message staged with a future `DeliverAt` waits in the table until then, holding back the later messages of its key to keep their order, while the key's earlier messages, other keys and messages without a key go on; the relay then publishes it with `DeliverAt` unchanged, now past, so any broker carries it. Cleanup runs at startup and hourly, in batches of 1000 rows. A negative `Retention` deletes rows as soon as they are forwarded, for payloads such as one-time links, and deletes a row that cannot be decoded after logging its sequence number and lane. The schema indexes the rows still to send by lane, partially on PostgreSQL and SQLite, and the sent rows for cleanup. `outbox.Config` and `RelayConfig` fill from configuration with the tags of `github.com/luminyra/conf`.

The relay polls when it starts and then every `Interval`, so a message waits up to `Interval` after its transaction commits. While more rows are due than `BatchSize` and they are being published, polls follow each other at once, so a backlog drains as fast as the publisher takes it; put a rate limiter in the publisher if the receiving side needs one. A poll that fails more messages than it publishes waits for `Interval`, as during an outage of the broker. `box.Wake()` makes every running relay of the outbox poll at once; call it after the commit, with cask's `AfterCommit` when the transaction travels in the context. Wake never blocks, and wakes that come in during a poll make one more poll. Polling stays for messages staged by other replicas, whose relays are not woken.

```go
publisher := box.TxPublisher(db.TxOf)
err := db.Tx(ctx, func(ctx context.Context) error {
	if err := orders.Insert(ctx, &order); err != nil {
		return err
	}
	db.AfterCommit(ctx, func(context.Context) { box.Wake() })
	return publisher.Publish(ctx, dove.Message{Topic: "orders.created", Key: order.Account, Payload: payload})
})
```

Without cask, call `box.Wake()` once `tx.Commit()` returns nil.

`box.Claimer()` is a `tick.Claimer` kept in the outbox's deduplication table, for `RelayConfig.Claimer` or any scheduler whose replicas share the database. It also implements `tick.Holder`, so a `tick.Skip` job with a `Timeout` runs on one replica at a time.

A message that fails with `dove.Permanent` or `ErrUnsupported`, or transiently for `MaxAttempts` polls, is a dead letter. With `DeadLetter` set, the relay publishes it under `DeadLetterTopic` with the headers `dove.Consumer` sets, including `dove-error-code`; without it, the row stays in the table with `dead` and `last_error` set, an error is logged, and cleanup keeps it. Either way the key's next message follows. `MaxAttempts` is zero by default, so a broker outage never makes dead letters. A relay publishes a lane's rows for at most half the `Lease`, 15 seconds by default; the row it is publishing when that time is up counts as a failed poll only when it was the first of the lane's batch, so the rows before it never use up the attempts of a slow but working broker. Keep the publisher's own timeout, such as `smtp.Config.Timeout`, under half the `Lease`. Requeue a kept dead letter with `UPDATE dove_outbox SET dead=NULL, attempts=0, retry_at=0 WHERE seq=?`.

A crash between broker publication and SQL commit can resend the same ID. For SQL side effects, wrap the handler with `dove.Dedup(outbox.DedupStore(box), cfg)` and call `outbox.CompleteTx(ctx, tx, "")`, where the empty key selects the message being handled, before committing. The runnable [payment example](outbox/example_test.go) handles the same event twice.

## Send email

The `smtp` module, `github.com/luminyra/dove/smtp`, turns email into messages and sends them. The SMTP Message-ID is stable across retries of a nonempty dove ID, and random when that ID is absent. `smtp.Message(topic, smtp.Mail{...})` encodes an email keyed by its recipient: plain text, or, with `HTML` set, `multipart/alternative` with the text and the HTML, which the mail sends as it is, so escape what it quotes; stage it in the outbox with the order, and give the relay `smtp.New(cfg, logger)` as its publisher. A message that can never be sent, such as one whose recipient or content the server refuses for good with a 5xx reply to RCPT TO or DATA, is logged with the stage and the reply code, and the reply text at debug level only, since it may quote the recipient, and fails with `dove.Permanent`, so that the relay makes it a dead letter; any other failure leaves it for the relay to retry, including a 5xx reply to the greeting, EHLO, STARTTLS, AUTH or MAIL FROM, which means the session or the configuration is at fault, such as rotated credentials. `smtp.Message` checks the mail with `Mail.Validate` first. `Publisher.Handle` sends one message as a `dove.Handler` and, like `Publish`, marks a message that can never be sent with `dove.Permanent`, for a consumer to dead-letter. `Publisher.Send` sends one mail outside a relay and returns the Message-ID that the server names in its reply, for servers that replace the mail's own, such as Cloudflare Email Service. `Config.LocalName` sets the EHLO name, the machine's host name by default; `Validate` refuses a username in the clear to a server other than localhost. Where others choose the mail server, set `Config.Dial` to the `DialContext` of a [`client.Guard`](https://github.com/luminyra/trans) so that it reaches no internal address. `smtp.Config` fills from configuration with the tags of `github.com/luminyra/conf`, and `smtptest.Start` runs an in-process SMTP server for tests.

```go
msg, err := smtp.Message("shop.email", smtp.Mail{To: email, Subject: "Your order shipped", Text: body})
if err != nil {
	return err
}
if err := box.Publisher(tx).Publish(ctx, msg); err != nil {
	return err
}

mailer, err := smtp.New(cfg.SMTP, logger)
if err != nil {
	return err
}
relay := box.Relay(mailer, outbox.RelayConfig{})
```
