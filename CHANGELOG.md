# Changelog

## [Unreleased]

Planned module version: v0.1.0.

### Changed

- The NATS broker prepares publish batches with `coll.TryMap` and returns the first message preparation error.

### Added

- Publishers, consumer groups, bounded concurrent processing, graceful shutdown and dead-letter routing.
- A common broker contract with batched fetches, native handles and capability checks. `Nack(ctx, delay)` schedules redelivery. `RejectableDelivery` tracks protective rejections separately for each group across retries.
- `DescribedSource` reports the subscription's system, topic and group. Handlers and middleware can read `HandlerInfo` with `FromContext`. `LogAttrs` includes the messaging system when available.
- Scheduled and atomic in-memory publication, deterministic key ownership, and a reusable broker contract suite.
- Typed messages, observable deliveries, ordered retries, batch settlement, handler middleware and bounded in-memory deduplication.
- An independent NATS JetStream transport module.
- A SQL outbox with transactional staging, ordered relay and a durable deduplication store in the outbox/v0.1.0 module.
- NATS server-side scheduling, topic-scoped publish deduplication, stream-local atomic batches and leased key partitions in nats/v0.1.0.
