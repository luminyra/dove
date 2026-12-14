<img align="right" src="https://images.luminyra.dev/luminyra/github/dove/logo.webp" alt="A wooden dove carrying a sealed envelope." width="96" height="96">

# dove

At-least-once event delivery for Go 1.27. A publisher sends messages and a
consumer runs an idempotent handler for each delivery. A source belongs to one
topic and consumer group. Replicas in the same group share work.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/dove/cover.webp" alt="A wooden dove carries a sealed letter above a walnut mail sorter." width="640"></p>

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

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/dove/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/dove/demo.webp" alt="A publisher sends an order event. The consumer retries transient failures and acknowledges the delivery after processing succeeds." width="760"></a></p>

The consumer acknowledges a successful handler. Errors and panics trigger
redelivery after `resil.Retry.Backoff`. A permanent error or the last attempt
publishes to `<topic>.dlq`, preserving the ID, payload, and headers and adding
`dove-original-topic`, `dove-error`, and `dove-attempt`. When publishing the dead
letter fails the original remains eligible for another attempt. Without a
dead-letter publisher, the consumer logs the exhausted delivery and acknowledges
it. Use `dove.LogAttrs` with an obs log handler to include the topic, message ID,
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
with `dove.Permanent`.

## Payloads, ordering and batches

Use `dove.Encode` to select a codec at publication. `dove.Typed` reads the content type through a codec registry and treats decoding errors as permanent. A message without this header uses the first registered codec.

Each `Fetch(ctx, max)` returns between one and max receipts. Call `Ack(ctx)` on success or `Nack(ctx, delay)` to request redelivery. Use `OrderByKey` to retry a failed key in place while other lanes keep working. Start checks for a key-ordered source. `NewBatchConsumer` groups messages by count or elapsed time since the first receipt. A `BatchError` identifies individual failures by index. Handlers must tolerate retries. Batches are handled one at a time: `Concurrency` only sets how many `OrderByKey` lanes run in parallel, and `Start` refuses `Middleware`, which wraps single-message handlers only.

`dove.Guard` adapts a circuit breaker or limiter into middleware. Memory and NATS implement `dove.RejectableDelivery`. Calling `Reject(ctx, delay)` schedules redelivery and increments the group's rejection count. The consumer checks `Attempt() - Rejected()` against its failure budget, and waits `Backoff` of the failures before a retry and `Backoff` of the rejections, at most 30 seconds, before a rejected delivery comes back, so a long-open circuit does not push recovery out by hours. Application headers stay independent of the count.

With the default ordering, the consumer calls `Reject` for a policy rejection, including a rejected index in a `BatchError`. For a delivery without this capability, it calls `Nack` and logs one warning per consumer. Those rejections count toward the attempt limit. With `OrderByKey`, the consumer holds the receipt and retries the handler in place so a later message with the same key waits. Rejections during that wait are accounted for locally.

Use `dove.FromContext(ctx)` inside a handler to read its `HandlerInfo`. A source implementing `dove.DescribedSource` supplies the messaging system, topic and group through `Describe()`. A single-message handler also receives the message ID and one-based attempt. A batch handler receives the subscription fields, with an empty message ID and a zero attempt.

`dove.Dedup` takes a store and group name; an empty group selects the one the consumer's source describes. A store of your own records `dove.DedupOwner(ctx)` with each lease and completes or releases only its own. A delivery that the broker can withdraw, such as a partitioned NATS receipt whose lease was lost, implements `dove.RevocableDelivery`: the consumer cancels its handler and abandons it instead of settling it. Its in-process store bounds memory, leases in-flight IDs and evicts completed records in LRU order. An evicted ID may be handled again. Set the lease longer than the handler timeout. Completion and release outlive the handler's deadline by up to five seconds, so a timed-out attempt frees its lease for the redelivery. A delivery that finds another live lease fails with `dove.ErrInFlight`, which the consumer treats like a policy rejection: it is redelivered after at most 30 seconds and does not count toward the attempt limit. Store completion and application writes in one transaction for durable, effectively-once effects.

`dove.PublisherSystem(p)` names the messaging system of a publisher that implements `dove.SystemPublisher`, such as `"memory"` or `"nats"`, for telemetry. `dove.Supports` checks optional features before deployment. Memory schedules by DeliverAt, suppresses repeated IDs within a topic, supports atomic batches and pins an active key to a single replica. Its broker and source expose the parent broker through As with a pointer to a *Memory; its delivery exposes a snapshot through a *Message.

## Choose a source

- **Memory** keeps topic history in process and supports consumer groups and
  delayed redelivery. Storage lasts for the lifetime of the broker.
- **NATS JetStream** opens an existing stream with `nats.NewBroker`. Enable
  `AllowMsgSchedules` for server-side delivery schedules. Ordinary publications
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
  a permission violation or a closed connection stops the consumer. A failed
  claim renewal cancels only that partition's handler, leaving its message to
  be redelivered once the claim expires. Settlements and claim renewals of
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
the root, NATS and outbox modules. The `integration-nats` and
`integration-outbox` targets start disposable Docker servers and exercise
their actual delivery and transaction semantics.

## Commit an event with an order

Apply `box.Schema()`, one statement at a time for the outbox's table prefix and dialect, or `outbox.Schema(dialect)` in a migration, and open the outbox with the application's SQL database. Stage the event with `box.Publisher(tx).Publish(ctx, message)` before committing the order transaction. When the transaction travels in the context, as with `github.com/luminyra/cask`, `box.TxPublisher(db.TxOf)` returns one publisher that stages in whichever transaction the publishing context carries. Register `box.Relay(broker, outbox.RelayConfig{})` as a service endpoint. The relay polls every 500 milliseconds by default and preserves order per key; messages without a key have no order and are spread over lanes of their own. It claims a lane in a short transaction that writes a lease on the lane row, publishes outside any transaction, and records the results in a second short transaction, so a slow or failing broker never holds up the business transactions. Replicas forward different lanes in parallel; a lane whose relay crashed is taken over when its lease expires (`Lease`, 30 seconds by default), which can publish a message again. A key whose message fails holds back only its own later messages, for a delay that grows with each failed poll up to `Retry.MaxDelay` or five minutes: the other keys still go, and what was published is marked so that it is not published again. A failed second transaction is retried twice before the lane is left to its lease, after which the messages published but not marked go out again. One `Publish` locks the lanes of its keys in ascending order, so transactions staging the same keys cannot deadlock; a transaction that calls `Publish` several times should keep its keys in a consistent order. Cleanup runs at startup and hourly, in batches of 1000 rows. A negative `Retention` deletes rows as soon as they are forwarded, for payloads such as one-time links, and deletes a row that cannot be decoded after logging its sequence number and lane. The schema indexes the rows still to send by lane, partially on PostgreSQL and SQLite, and the sent rows for cleanup. `outbox.Config` and `RelayConfig` fill from configuration with the tags of `github.com/luminyra/conf`.

`box.Claimer()` is a `tick.Claimer` kept in the outbox's deduplication table, for `RelayConfig.Claimer` or any scheduler whose replicas share the database. It also implements `tick.Holder`, so a `tick.Skip` job with a `Timeout` runs on one replica at a time.

A message that fails with `dove.Permanent` or `ErrUnsupported`, or transiently for `MaxAttempts` polls, is a dead letter. With `DeadLetter` set, the relay publishes it under `DeadLetterTopic` with the headers `dove.Consumer` sets, including `dove-error-code`; without it, the row stays in the table with `dead` and `last_error` set, an error is logged, and cleanup keeps it. Either way the key's next message follows. `MaxAttempts` is zero by default, so a broker outage never makes dead letters. Requeue a kept dead letter with `UPDATE dove_outbox SET dead=NULL, attempts=0, retry_at=0 WHERE seq=?`.

A crash between broker publication and SQL commit can resend the same ID. For SQL side effects, wrap the handler with `dove.Dedup(outbox.DedupStore(box), cfg)` and call `outbox.CompleteTx(ctx, tx, "")`, where the empty key selects the message being handled, before committing. The runnable [payment example](outbox/example_test.go) handles the same event twice.

## Send email

The `smtp` module, `github.com/luminyra/dove/smtp`, turns email into messages and sends them. `smtp.Message(topic, smtp.Mail{...})` encodes a plain-text email keyed by its recipient; stage it in the outbox with the order, and give the relay `smtp.New(cfg, logger)` as its publisher. A message that can never be sent, such as one whose recipient or content the server refuses for good with a 5xx reply to RCPT TO or DATA, is logged with the stage and the reply code, and the reply text at debug level only, since it may quote the recipient, and fails with `dove.Permanent`, so that the relay makes it a dead letter; any other failure leaves it for the relay to retry, including a 5xx reply to the greeting, EHLO, STARTTLS, AUTH or MAIL FROM, which means the session or the configuration is at fault, such as rotated credentials. `smtp.Message` checks the mail with `Mail.Validate` first. `Publisher.Handle` sends one message as a `dove.Handler` and, like `Publish`, marks a message that can never be sent with `dove.Permanent`, for a consumer to dead-letter. `Config.LocalName` sets the EHLO name, the machine's host name by default; `Validate` refuses a username in the clear to a server other than localhost. `smtp.Config` fills from configuration with the tags of `github.com/luminyra/conf`, and `smtptest.Start` runs an in-process SMTP server for tests.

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
