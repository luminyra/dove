# Changelog

## [Unreleased]

### Added

- The new module `github.com/luminyra/dove/smtp`, to be released as `smtp/v0.1.0`, sends email as a `dove.Publisher`, such as an outbox relay's: `Message` encodes a plain-text `Mail` keyed by its recipient, `New` checks a `Config` with conf and YAML tags, whose `Validate` names each bad field with veto, and messages the server refuses for good are logged and dropped while other failures are retried. `smtp/smtptest` runs an SMTP server for tests. It is a module of its own, so dove itself does not depend on veto.
- `outbox.TxPublisher` stages messages in the transaction that a function finds in the publishing context, such as cask's `DB.TxOf`.
- Outbox dead letters: `RelayConfig.MaxAttempts`, `DeadLetter` and `DeadLetterTopic`. A message that fails with `dove.Permanent` or `ErrUnsupported`, or transiently for `MaxAttempts` polls, goes to `DeadLetter` under `DeadLetterTopic` (`<topic>.dlq` by default) with the `dove-error`, `dove-original-topic` and `dove-attempt` headers of `dove.Consumer`. Without `DeadLetter` it stays in the table with `dead` and `last_error` set and is logged as an error; cleanup keeps it, and `UPDATE dove_outbox SET dead=NULL, attempts=0, retry_at=0 WHERE seq=?` requeues it. Either way the key's next message follows. `MaxAttempts` defaults to zero, retrying transient failures without limit. A row whose envelope cannot be decoded is kept as a dead letter, or deleted with a negative `Retention` (see Changed).
- `nats.Config.Durable` names the durable of an unpartitioned `NewSource`.
- `nats.NewSubscription(cfg, nats.Subscription{Topic, Group, Durable})` opens a source with the connection settings of a `Config` and the subscription settings apart, so that one `Config` serves every subscription of a service. `Subscription` has the same YAML, JSON and environment tags as the fields it replaces. `NewSource` and `Config.Topic`, `Group` and `Durable` keep working (see Deprecated).
- `dove.SystemPublisher` and `dove.PublisherSystem(p)` name the messaging system behind a publisher, for telemetry such as obs/oteldove. `Memory.System()` returns `"memory"`; the NATS publisher, partitioned publisher and broker return `"nats"`. Wrappers should return the system of the publisher they wrap. The outbox staging publisher wraps none and has no system.
- `(*outbox.Outbox).Claimer()` returns a `tick.Claimer` that records claims in the outbox's `_dedup` table, so that schedulers sharing the database, such as `RelayConfig.Claimer`, run each occurrence once without another store. It also implements `tick.Holder`: a job with `tick.Skip` overlap and a `Timeout` runs on one replica at a time, its lease kept in the same table until the run ends or the timeout passes. The relay's cleanup removes expired claims and leases. This needs tick with `tick.Holder`.
- `outbox.Config` and `outbox.RelayConfig` have conf, YAML and JSON tags (`TABLE`, `DIALECT`, `INTERVAL`, `BATCH_SIZE`, `RETENTION`, `LEASE`, `MAX_ATTEMPTS`), with their defaults in `default` tags, as cask's `PoolConfig` does. `Retry`, `DeadLetter`, `DeadLetterTopic`, `Claimer` and `Logger` are code-only and excluded with `-`.
- `dove.RevocableDelivery`, a public optional interface for deliveries that the broker can withdraw, replaces the internal ownership convention; NATS deliveries implement it, and the consumer still recognizes the convention of transports built against earlier releases, such as nats/v0.1.0. `dove.DedupOwner(ctx)` returns the lease owner, so that a `DedupStore` of your own can fence stale handlers as the built-in ones do. `DedupConfig.Group` may be empty to use the group in `HandlerInfo`.
- `dovetest.Run` checks that a closed source reports `io.ErrClosedPipe`, which tells a consumer to stop. The `Source` documentation states the requirement.
- `nats.NewPartitionedPublisher(js, partitions)` routes keys to the subjects that partitioned sources read; `NewPublisher` sends to the bare topic, which they never read. `nats.Config.Consumer` adjusts the durable consumers that dove creates, such as `DeliverPolicy`, after which dove sets the fields it depends on.
- `(*outbox.Outbox).Schema()` returns the DDL for the outbox's own table prefix and dialect, one statement per element. A negative `RelayConfig.Retention` deletes rows as soon as they are forwarded, for payloads such as one-time links. Outbox dead letters carry `dove-error-code` like the consumer's.

### Changed

- **Migration required.** The outbox relay claims a lane in a short transaction that writes a lease on the lane row, publishes outside any transaction, and records the results in a second short transaction. Before, it published while holding the lane's row lock (on SQLite, the database write lock), so a slow broker blocked the business transactions writing to that lane, and relays starved on busy lanes. A relay now waits for the lane lock up to the larger of `Interval` and one second instead of skipping a locked lane. `RelayConfig.Lease` (30 seconds) bounds how long a lane stays with a relay that crashed; a relay stops publishing a lane after half the lease. A lane taken over can publish a message again, within at-least-once delivery. Failed messages are retried after `Retry.Backoff` of their failed polls, at most `Retry.MaxDelay` or five minutes, and a key waiting for a retry no longer fills the batch of its lane. Messages without a key are no longer ordered: they take no lane lock and are spread over 16 lanes of their own, so they no longer serialize every transaction that stages one. The relay's queries now have indexes of their own: on PostgreSQL and SQLite, a partial index `<table>_unsent` on `(lane,seq)` of the rows neither sent nor dead, which the lane discovery and the claim read, and `<table>_sent` on `(sent)` for cleanup, replacing `<table>_pending`; on MySQL, which has no partial indexes, `<table>_unsent` on `(sent,dead,lane,seq)` beside `<table>_pending`. Index names follow the table prefix. Apply `Schema` to new databases; upgrade tables created by outbox/v0.1.0 with these statements, the common ones valid on SQLite, PostgreSQL and MySQL, followed by the index statements of your dialect (replace `dove_outbox` for a custom table, in index names as well), then restart every relay on the new version together, since older relays ignore leases. Older writers may keep running until they are upgraded. Rows staged before the upgrade are forwarded in order within each lane.

  ```sql
  ALTER TABLE dove_outbox_lanes ADD COLUMN owner VARCHAR(64) NULL;
  ALTER TABLE dove_outbox_lanes ADD COLUMN expires BIGINT NOT NULL DEFAULT 0;
  ALTER TABLE dove_outbox ADD COLUMN key_hash CHAR(64) NOT NULL DEFAULT '';
  ALTER TABLE dove_outbox ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE dove_outbox ADD COLUMN retry_at BIGINT NOT NULL DEFAULT 0;
  ALTER TABLE dove_outbox ADD COLUMN last_error TEXT NULL;
  ALTER TABLE dove_outbox ADD COLUMN dead BIGINT NULL;
  DELETE FROM dove_outbox_lanes WHERE lane=-1; -- the old SQLite relay lock, now unused

  -- PostgreSQL and SQLite:
  CREATE INDEX IF NOT EXISTS dove_outbox_unsent ON dove_outbox(lane,seq) WHERE sent IS NULL AND dead IS NULL;
  CREATE INDEX IF NOT EXISTS dove_outbox_sent ON dove_outbox(sent);
  DROP INDEX IF EXISTS dove_outbox_pending;

  -- MySQL:
  CREATE INDEX dove_outbox_unsent ON dove_outbox(sent,dead,lane,seq);
  ```

  On a large PostgreSQL table, `CREATE INDEX CONCURRENTLY` (outside a transaction) avoids blocking writes while the index builds; create the new indexes before dropping `dove_outbox_pending`. Projects that compare their migrations with `outbox.Schema`, such as ward, must add the index statements to their own migration.

- **NATS durable names.** An unpartitioned `nats.NewSource` names its durable after the group and the topic, such as `payments_orders-created_1a2b3c4d`: both in the characters JetStream accepts, cut to 64 bytes in all, and a digest of the exact pair. Before, it used the bare group name, so a group subscribing to two topics shared one durable and the second subscription replaced the first one's filter: one received the other's messages, and the first topic's messages reached no one. `NewSource` now also refuses to point an existing durable at another subject. Partitioned sources and `Broker.Subscribe` keep their names. To upgrade without consuming again, set `Config.Durable` (or `NATS_DURABLE`) to the old group name for each source that already runs, one topic per durable; otherwise the new durable starts from the beginning of the stream, and the old durable stays on the server until deleted, for example with `nats consumer rm <stream> <group>`.

- **NATS schedule subjects renamed: `<topic>._mq_due.<id>` becomes `<topic>._dove_due.<id>`.** A message due later is published to the new subject when the stream's subjects cover it, and to the old one when the stream covers only the old one, so that a stream not yet changed keeps working. Schedules already pending under the old subjects still fire: the server delivers each to its target topic whatever its subject, and consumers read the target topics only. Streams with a wildcard such as `orders.>` need no change. For a stream that lists subjects, add `<topic>._dove_due.*` beside `<topic>._mq_due.*`, for example with `nats stream edit <stream> --subjects ...` naming every subject, old and new; until then new instances keep scheduling on the old subjects. Keep the old subjects in the stream until every instance runs this release and the old schedules have fired, which takes as long as the longest delay in use. A rolling upgrade is safe in any order: old and new instances read the same target topics; old instances schedule on the old subjects, new ones on the new subjects once the stream covers them; each schedule fires once, as its subject and message ID are its own. An old instance never sees the new subjects. Support for the old subjects goes in the release after this one, so remove `<topic>._mq_due.*` from the stream only then, once no old schedule is pending (`nats stream subjects <stream> '*._mq_due.>'` lists none).
- **NATS rejection counts expire with the stream's messages.** The `DOVE_META_<hash>` bucket that keeps protective rejection counts gets the stream's `MaxAge` as its TTL, none if the stream keeps messages for ever, instead of keeping counts for ever. The purge markers that acknowledgements leave expire with the same TTL. A source that rejects messages updates an existing bucket in place when it first needs it; if the server refuses the update, such as for a bucket configured by hand, it uses the bucket as it is, so a mismatch never stops a source. The update changes only the bucket stream's `MaxAge` and duplicate window, which every supported server accepts in either direction, so a rolling upgrade needs no care: an instance of an earlier release that opens the bucket afterwards resets its TTL to none, and the next new instance to open it sets it again. The bucket deliberately has no `LimitMarkerTTL`, because a server refuses to turn message TTLs off once a stream allows them, which an earlier release's update would do. To set the TTL by hand, find the bucket with `nats kv ls` (`<hash>` is the first 16 hex digits of the SHA-256 of `<len>:<stream>`), then run `nats stream edit KV_DOVE_META_<hash> --max-age <MaxAge>`.
- With a negative `RelayConfig.Retention`, a row whose envelope cannot be decoded is deleted after an error log with its sequence number, lane and decoding error, never its payload, instead of being kept as a dead letter, so that delete-on-send tables hold no payloads. With a zero or positive `Retention` it is still kept as a dead letter.
- **Batch consumers refuse `Middleware`.** `Start` reports an error instead of ignoring it, as Middleware wraps single-message handlers only. The `BatchConfig` documentation states that `Concurrency` only sets the number of `OrderByKey` lanes.
- A handler that returns nil after `HandlerTimeout` succeeded and is acknowledged, with a warning; before, each redelivery repeated its side effects until it was dead-lettered.
- A protective rejection waits `Backoff` of the delivery's rejections, at most 30 seconds, and a failure `Backoff` of its failures, without the rejections. Before, both used the attempt number, so after a long-open circuit a message could wait hours. `Start` checks `Backoff` with `resil.Retry.Validate`.
- `ErrInFlight` and `ErrUnsupported` are sentinels without the stack and time of package initialization; errors that wrap them record where they were returned. This needs errs with `errs.Sentinel`.
- Partitioned NATS sources poll idle partitions less often, doubling the wait up to one second, instead of claiming, pulling and releasing every partition every 50 milliseconds.
- The outbox relay validates `Retry`, keeps its five-minute default limit between failed polls whatever `resil.Retry` defaults to, cleans up once at startup as well as hourly, and deletes expired rows in batches of 1000. Rows are stored with explicit field names, unchanged on disk, so that a change to `dove.Message` cannot change their meaning.

### Deprecated

- `nats.NewSource` and `nats.Config.Topic`, `Group` and `Durable`: use `nats.NewSubscription` with a `nats.Subscription`. They keep working; `NewSubscription` overrides them with the subscription's fields.

### Fixed

- The outbox relay marks the messages it published even when another key in the same lane fails, instead of rolling the whole batch back and publishing them again on every poll. A failing key holds back only its own later messages, and the keys of a lane are published in the order of their first messages rather than at random.
- The hourly outbox cleanup names its claim after the scheduled hour rather than the clock, which may read just before the hour now that `tick.Every` fires on the hour on every replica. The first cleanup runs at the next full hour.
- `Dedup` releases or completes its lease even after the handler's context has ended, using the context's values and at most five seconds, so a handler timeout no longer leaves the lease behind. `ErrInFlight` is now a protective rejection like `resil.ErrRejected`: it is redelivered after the backoff, capped at 30 seconds, without counting toward `MaxAttempts`. Before, one timeout under `Dedup` sent the message to the dead-letter topic, or dropped it, without running the handler again.
- A failed `Ack`, `Nack` or `Reject` is logged and no longer stops the consumer or cancels its other handlers. A failed `Fetch` is retried after `Backoff`, capped at 30 seconds; the consumer stops only when the source is closed (`io.ErrClosedPipe`), reports `ErrUnsupported`, or marks the error with `Permanent`. The same applies to batch consumers.
- The outbox relay tries a failed settlement twice more, each time within its own five seconds, before leaving the lane to its lease. Before, one database hiccup held the lane for the whole lease, after which the published rows went out again.
- One outbox `Publish` locks the lanes of its keys in ascending order, each once, so two transactions staging the same keys in different orders no longer deadlock.
- NATS settlements and lease renewals hold only their own receipt's lock during their requests, so a slow acknowledgement no longer holds back the other receipts, the heartbeat and Fetch. A receipt being settled skips that heartbeat.
- NATS: `Source.Fetch` waits out transient cluster errors, such as no responders, a leadership change, a server shutdown or a timeout, and marks errors that no retry can clear, such as a deleted consumer or stream, with `dove.Permanent`. A failed partition lease claim skips the partition for that pass, and a failed renewal revokes only its own receipt instead of stopping the whole source.

## [0.1.0] - 2026-12-09

Released as `v0.1.0`, `nats/v0.1.0` and `outbox/v0.1.0`.

### Added

- Publishers, consumer groups, bounded concurrent processing, graceful shutdown and dead-letter routing.
- A common broker contract with batched fetches, native handles and capability checks. `Nack(ctx, delay)` schedules redelivery. `RejectableDelivery` tracks protective rejections separately for each group across retries.
- `DescribedSource` reports the subscription's system, topic and group. Handlers and middleware can read `HandlerInfo` with `FromContext`. `LogAttrs` includes the messaging system when available.
- Scheduled and atomic in-memory publication, deterministic key ownership, and a reusable broker contract suite.
- Typed messages, observable deliveries, ordered retries, batch settlement, handler middleware and bounded in-memory deduplication.
- An independent NATS JetStream transport module.
- A SQL outbox with transactional staging, ordered relay and a durable deduplication store in the outbox/v0.1.0 module.
- NATS server-side scheduling, topic-scoped publish deduplication, stream-local atomic batches and leased key partitions in nats/v0.1.0.
