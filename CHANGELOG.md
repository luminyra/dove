# Changelog

## [Unreleased]

## [0.7.0] - 2026-12-31

Released as `v0.7.0`.

### Added

- `Consumer.Discards` counts the messages that a consumer without a `DeadLetter` gave up and acknowledged. Before, only the error log told of them; `DeadLetterDrops` still counts those that were too large to archive.

### Changed

- A consumer without a `DeadLetter` logs one warning at `Start`: a message that fails permanently or uses up its attempts is lost. An `Inbox` does not, as it has no redelivery.

## [0.6.1, nats 0.10.1, outbox 0.6.1, smtp 0.5.1] - 2026-12-29

Released as `v0.6.1`, `nats/v0.10.1`, `outbox/v0.6.1`, `smtp/v0.5.1`.

### Dependencies

- [`dove`](https://github.com/luminyra/dove/compare/v0.6.0...v0.6.1) updates its Go module dependencies, including `codec v0.7.1`, `conc v0.6.0`, `resil v0.8.1`, `rx v0.3.3`.
- [`nats`](https://github.com/luminyra/dove/compare/nats/v0.10.0...nats/v0.10.1) updates its Go module dependencies, including `resil v0.8.1`, `veto v0.4.1`.
- [`outbox`](https://github.com/luminyra/dove/compare/outbox/v0.6.0...outbox/v0.6.1) updates its Go module dependencies, including `resil v0.8.1`.
- [`smtp`](https://github.com/luminyra/dove/compare/smtp/v0.5.0...smtp/v0.5.1) updates its Go module dependencies, including `veto v0.4.1`.

## [envelope 0.2.0, nats 0.10.0, smtp 0.5.0] - 2026-12-27

Released as `envelope/v0.2.0`, `nats/v0.10.0`, `smtp/v0.5.0`.

### Added

- smtp: `Config.Dial` opens the connection to the mail server, for a service whose users choose that server: with the `DialContext` of trans's `client.Guard` it reaches no internal address.
- nats: `CheckURL` checks the URL of a connection as `Connect` reads it, without connecting, for a service that checks its configuration. The error does not quote the URL.
- envelope: `Filter` returns the filter of some types of an app's events, or of every app's, such as `ward.events.*.user.>`. `HeadOf` reads what every body says: the type, the time, `data.appId` and `data.userId`.
- The README states the contract that the events of every service keep, and how an app gets its own events alone: an account of its own at NATS, that imports one consumer. A test proves it against a server.
- nats: `NewGrantConsumer` and `NewGrantSource` read a consumer that the operator of a NATS server made for an app, a `Grant`. They need the right to pull from it and to acknowledge, and no other: they never look at a consumer or a stream, or make one. `Grant.APIPrefix` says where the app's account has the import, `$JS.grant.API` by default.
- envelope: `ForApp` checks that a body is of the app that a receiver serves.
- nats: with `ConnectOptions.Retry`, `Connect` logs why the first connection fails, at Warn, and the connection once it is up, at Info. Before, a service that started without NATS said nothing about it.
- nats: a `Subscriber` warns when its stream takes no subject of the topic. JetStream makes a consumer with such a filter, too, and nothing ever arrives. An account without the permission for `$JS.API.STREAM.INFO.<stream>` goes without the warning, and NATS reports the refused request, which the connection logs once.

### Changed

- envelope: `Subject` and `Subjects` write the app as one token of the subject, with any byte but letters, digits, `-` and `_` as `%XX`, and an event of no app with `_`. Before, the filter of the app `acme` also took the events of an app `acme.eu`, and an app named `*` or `>` stood for others. The subjects of apps without such characters stay the same.
- envelope: `TypeOf` fails with `ErrMalformed` for a body without a type, which receivers used to drop in silence.

- nats: `Connect` logs an error that comes with every attempt to connect once for each server, and as a reminder every ten minutes, in place of every two seconds. That holds before the first connection and while the server refuses the credentials later.
- The integration tests fail without `NATS_URL`. They used to fall back to a server on this computer.
- nats: `Connection.URL` is tagged as a secret, since it may hold a password: `conf.Redact` logs it as `***`. `Connect` says that a URL is malformed without quoting it.
- **Breaking:** nats: `Connect` refuses a server that has neither a scheme nor a port, such as `nats`: write `nats://nats` or `nats:4222`. A password or token in the place of the URL was looked up as the name of a server, and the error told it.

### Removed

- envelope: `Unmarshal`, for services with a body of their own. Every service has the common one.

## [nats 0.9.0] - 2026-12-24

Released as `nats/v0.9.0`.

### Added

- nats: `NewConsumer` returns a `dove.Consumer` of a `Subscriber`, for a service that consumes the events of another: one call in place of `NewSubscriber`, `dove.NewConsumer` and the retry settings. Unless its `ConsumerConfig` says otherwise, it delivers a failing event again after a second, then up to five minutes apart, and never gives it up without a `DeadLetter` publisher to take it.

## [smtp 0.4.0] - 2026-12-23

Released as `smtp/v0.4.0`.

### Added

- smtp: `Publisher.Send` sends one mail and returns the Message-ID that the server names in its reply, for servers that replace the mail's own, as Cloudflare Email Service does. The "mail sent" log line carries it as `message_id`, for `Publish` and `Handle` too.

## [nats 0.8.0, outbox 0.6.0, smtp 0.3.3] - 2026-12-23

Released as `nats/v0.8.0`, `outbox/v0.6.0`, `smtp/v0.3.3`.

### Added

- nats: `NewStreamPublisher` returns a `Publisher` that creates its stream before the first publication when there is none, and again after a publication that found no stream, as when it was deleted. Timeouts and lost connections do not look the stream up. `EnsureStream` creates a stream that does not exist and leaves an existing one alone.
- nats: `NewSubscriber` returns a `Source` that subscribes once its stream exists and again when its durable or stream was deleted, so its consumer neither needs the stream at the start nor stops with it. `SubscriberOptions.Connect` gives it a connection of its own, opened again after it was closed for good. `NewSubscription` is unchanged: its consumer still stops with `jetstream.ErrConsumerDeleted`.

### Changed

- outbox: a relay with more rows due than `BatchSize` polls again at once instead of after `Interval`, for as long as it publishes more messages than fail. With the defaults, a backlog drained at no more than about 170 messages a second whatever the publisher could take; 3000 messages now take 0.1 s to 0.7 s on PostgreSQL instead of 17 s. During an outage, and when messages are refused for good, polls remain `Interval` apart, so a relay neither spins nor turns its backlog into dead letters any faster. `BatchSize` and `Interval` no longer act as a rate limit: if the receiving side needs one, limit the publisher.
- nats, outbox and smtp require dove v0.6.0, and outbox tick v0.4.0.

### Fixed

- outbox: `Claimer` fails a claim that the database answers only after the occurrence expired. Before, such a claim could take over the expired one of the replica that had already run the occurrence, so a job at a short interval ran twice when the database or the replica stalled for an interval.
- outbox: the hourly cleanup deletes expired deduplication claims in one pass over the table and by primary key. Before, each batch of 1000 searched the table again: with 100,000 expired claims among a million, cleanup took 18.5 s on PostgreSQL and 8.9 s on MySQL, and now takes 0.8 s and 3.8 s. It skips rows that others have locked, so it no longer waits for a handler or for another replica's cleanup, nor holds up claims behind such a wait. The tables are unchanged. On MySQL this needs version 8.0, or MariaDB 10.6, for `SKIP LOCKED`.
- smtp: an empty `Config.Security` selects `StartTLS`, as documented. Before, `New` and `Validate` refused it. It never sends in plain text: `Plaintext` still has to be asked for by name.

## [0.6.0, envelope 0.1.0] - 2026-12-23

Released as `v0.6.0`, `envelope/v0.1.0`.

### Added

- envelope: a new module without dependencies, `github.com/luminyra/dove/envelope`, for the event packages of services: the event type and its patterns, the subjects, the JSON body, and decoding whose failures match `ErrMalformed`.
- `EventHandler` turns a function that handles an event's ID and body, such as a webhook receiver's, into a `Handler` that marks malformed bodies with `Permanent`.

### Fixed

- `Direct` forgets whose turn it is in a group when the group's last receiver detaches. Before, a program that opened inboxes with ever new names and a group kept one small entry for each until it exited.

## [nats 0.7.3] - 2026-12-22

Released as `nats/v0.7.3`.

### Fixed

- nats: a connection opened with `Connect` keeps reconnecting while the server refuses its credentials. Before, the client closed it for good on the second refusal by the same server, so a credential rotation or a restart with a stale user file stopped every consumer with `nats: connection closed`. The first connection still fails at once unless `Retry` is set.
- nats: a `Source` notices that its durable or stream was deleted while it was not waiting in a pull, as during a handler, and on a partitioned subscription at any time. Before, it went on for ever without messages or an error. `Fetch` now fails with the permanent `jetstream.ErrConsumerDeleted`, as it did for a deletion during a pull, and `Consumer.Wait` returns it. The source looks its consumer up only after unanswered pulls, at most every 5 seconds, and outages, leader elections and refused credentials still never stop it. A service that ends when `Wait` returns will now end in this case instead of idling: subscribe again to make the durable anew.

## [nats 0.7.2, outbox 0.5.1, smtp 0.3.2] - 2026-12-20

Released as `nats/v0.7.2`, `outbox/v0.5.1`, `smtp/v0.3.2`.

### Fixed

- nats: a lease renewal in flight when a `Source` closed failed with the closed context and revoked its receipt, which `Close` then neither returned nor released, so the message waited for `AckWait` and the partition lease for its TTL. Renewals now outlive the source's cancellation, within `Timeout`, and stop once it closes.
- nats: a header key that NATS cannot carry (`nats.ErrBadHeaderMsg`) fails with `dove.Permanent` from every publisher, the broker, `Publisher`, `Direct`, and `Exchange` requests and replies, so the outbox dead-letters such a message instead of retrying it for ever ahead of its key.
- nats: a receipt that cannot be read returns the receipts pulled before it to the stream even when the fetch's context has ended.
- outbox: the row being published when a lane's publishing time, half the `Lease`, runs out counts as a failed attempt only when it was the first of the batch. Before, a row that the earlier rows had left no time could use up `MaxAttempts` and become a dead letter with a slow but working broker.
- outbox: `DedupStore`'s `Claim` takes a key whose claim row cleanup deleted between its statements instead of failing the delivery with `sql.ErrNoRows`. The relay reports errors from closing its result sets.

### Changed

- nats: a missing metadata bucket is remembered for a second, so a burst of redeliveries looks it up once.
- nats: publications no longer hold the broker's lock while they wait for the server, so a slow publication holds back neither `Close` nor other publications.
- nats, outbox and smtp require dove v0.5.2 and the latest luminyra releases: codec v0.5.1, conc v0.5.0, resil v0.7.0 and rx v0.3.1.

## [0.5.2] - 2026-12-20

Released as `v0.5.2`.

### Fixed

- A `Responder` sends `dove-error`, `dove-error-code` and `dove-error-public` as single-line UTF-8 capped at 1 KiB, as on a dead letter, and replaces an error reply that is still larger than the transport carries with the `DOVE_TOO_LARGE` reply. Before, such an error reply was lost and the requester waited until its context ended.

### Changed

- Message IDs are stamped with the standard library's `uuid.NewV7`.

## [0.5.1] - 2026-12-20

Released as `v0.5.1`.

### Changed

- The root module requires the latest luminyra releases: codec v0.5.1, conc v0.5.0, resil v0.7.0 and rx v0.3.1. No code changes were needed.

## [nats 0.7.1, smtp 0.3.1] - 2026-12-19

Released as `nats/v0.7.1`, `smtp/v0.3.1`.

### Changed

- nats and smtp require the latest luminyra releases, veto v0.3.2 among them.

## [outbox 0.5.0] - 2026-12-19

Released as `outbox/v0.5.0`.

### Added

- outbox: `Config.Table` may be qualified by a schema on PostgreSQL and MySQL, such as `orders.dove_outbox`. The lane and deduplication tables share the schema, and indexes are named after the unqualified table.

## [outbox 0.4.2] - 2026-12-18

Released as `outbox/v0.4.2`.

### Changed

- outbox: PostgreSQL placeholders are numbered by a small lexer instead of a regular expression, leaving a `?` in a string literal, quoted identifier or comment alone.

## [outbox 0.4.1] - 2026-12-18

Released as `outbox/v0.4.1`.

### Fixed

- outbox: a dead letter's `dove-error` header has CR, LF and NUL replaced by spaces and is cut to 1 KiB, as `dove.Consumer` does, so an `errors.Join` error no longer puts newlines in a header. With a `DeadLetter`, `Relay.Start` refuses a `DeadLetterTopic` that maps to an invalid topic.

## [smtp 0.3.0] - 2026-12-16

Released as `smtp/v0.3.0`.

### Added

- smtp: `Mail.HTML`. A mail with HTML is sent as `multipart/alternative` with its text and HTML parts, both quoted-printable.

## [nats 0.7.0] - 2026-12-16

Released as `nats/v0.7.0`.

### Changed

- nats: `Connection` carries `toml` tags instead of `yaml` tags.

## [outbox 0.4.0] - 2026-12-16

Released as `outbox/v0.4.0`.

### Changed

- outbox: `Config` and `RelayConfig` carry `toml` tags instead of `yaml` tags.

## [smtp 0.2.0] - 2026-12-16

Released as `smtp/v0.2.0`.

### Changed

- smtp: `Config` carries `toml` tags instead of `yaml` tags.

## [nats 0.6.0] - 2026-12-15

Released as `nats/v0.6.0`.

### Added

- nats: `Connect`, `Connection` and `ConnectOptions` open a service's NATS connection with unlimited reconnects, credentials and logged disconnects, reconnects and asynchronous errors, replacing the copies in ward, weir, pier and lark.

## [nats 0.5.0, outbox 0.3.1, smtp 0.1.1] - 2026-12-15

Released as `nats/v0.5.0`, `outbox/v0.3.1`, `smtp/v0.1.1`.

- Reject invalid or oversized NATS messages, check outbox row counts and preserve SMTP Message-ID on retries.

## [0.5.0] - 2026-12-15

Released as `v0.5.0`.

- Check responder contexts and SQL row counts. Index deduplication expirations so a full store can reclaim a slot without scanning live leases.

- Validate dead-letter topics at startup and retry invalid routes and permanent publish failures. Cap dove-error at 1 KiB and count only oversized drops. Back off ordered retries and preserve SMTP Message-ID across retries.

- Mark invalid JetStream topics and oversized publications permanent, including scheduled and atomic messages.

- JetStream stops renewing receipts on failed or canceled settlement so the broker can redeliver them.

## [outbox 0.3.0] - 2026-12-15

Released as `outbox/v0.3.0`.

### Added

- `(*outbox.Outbox).Wake()` makes every running relay of the outbox poll at once instead of at its next `Interval`, and `(*outbox.Relay).Wake()` one relay. Call it right after the transaction that staged messages commits, such as with cask's `db.AfterCommit(ctx, func(context.Context) { box.Wake() })`, to forward them within milliseconds. Wake never blocks and coalesces: a wake during a poll makes one more poll when it ends. Relays in other processes are not woken and find the messages at their next poll.
- `RelayConfig.Concurrency` (`CONCURRENCY`, default 1) forwards that many lanes of one poll in parallel within one relay, each lane's messages still one after another, so the order within a key holds. Each lane in progress takes a database connection to claim and settle it. The lanes in progress share the poll's `BatchSize` rows, a lane alone taking all of them, so `BatchSize` still bounds a poll. The default keeps the lanes one after another, as before; raise it on PostgreSQL and MySQL when one broker round trip per message limits throughput, keeping the connection pool larger than `Concurrency`. A publisher that panics now fails its lane, which is retried, instead of ending the poll.

### Changed

- **Behavior change: the relay honors `dove.Message.DeliverAt`.** A message staged with a future `DeliverAt` stays in the table until then, its time stored in the row's `retry_at` column, and the later messages of its key wait behind it to keep the key's order; the earlier messages of the key, other keys and messages without a key go on. The relay then publishes it with `DeliverAt` unchanged, now past. Before, the relay published it at once and left the delay to the broker, which NATS honored with a schedule and brokers without delays refused with `ErrUnsupported`, making a dead letter. A lane whose rows all wait is no longer claimed on every poll. No migration is needed: rows staged by earlier releases have `retry_at` 0 and go at once, and relays of outbox/v0.2.0 hold back the whole key while one of its rows waits, earlier rows included, so writers and relays can be upgraded in any order.
- The relay polls as soon as it starts, then `Interval` after the end of each poll, instead of on multiples of `Interval`. A failed poll is logged as `outbox: relay poll failed` instead of tick's `scheduled job failed`.

## [0.4.0] - 2026-12-15

Released as `v0.4.0` and `nats/v0.4.0`.

### Added

- Request and reply, for a gateway that forwards a client's command to the service behind it and returns the answer. A `dove.RequestBroker` is a `dove.Requester`, whose `Request(ctx, req)` sends a request to the responders of the subject that its Topic names and returns the first reply within `ctx`, and opens a `dove.CallReceiver` with `Answer(subject, group)`: receivers that share a group get one request between them, receivers without a group each get every request. Headers travel both ways. Nothing is stored or retried: a request without responders fails with `dove.ErrNoResponders` (code `DOVE_NO_RESPONDERS`), a request or reply larger than the transport carries with `dove.ErrTooLarge` (code `DOVE_TOO_LARGE`, marked with `dove.Permanent`), the end of `ctx` with `ctx.Err()`, and a future `DeliverAt` with `ErrUnsupported`.
- `dove.NewResponder(calls, handler, dove.ResponderConfig)` answers each request of a `CallReceiver` with a `dove.ReplyHandler` as a srv endpoint, with `Concurrency`, `HandlerTimeout`, `Middleware`, such as `oteldove.Middleware`, which sees the request and the handler's error, `OnDrop` and `Logger`. A handler error or panic is sent back in the reply's `dove-error`, `dove-error-code` and `dove-error-public` headers (`dove.HeaderError`, `HeaderErrorCode`, `HeaderErrorPublic`), from the outermost `errs.Code` and `errs.Public`, and `Request` returns it as an error matching `dove.ErrRemote` with the same code and public message; `dove.ReplyError(reply)` decodes it for a broker of your own. A reply larger than the transport carries is replaced with such an error that also matches `ErrTooLarge`. Errors with a code are logged at debug level, others and panics as errors. Handlers receive `HandlerInfo` with the subject as the topic. `Shutdown` drains the receiver, answering the requests it buffered, and `Close` discards them.
- `dove.NewExchange(dove.ExchangeConfig{Pending, MaxPayload})` is an in-process `RequestBroker` whose receivers buffer `Pending` requests, 1024 by default, and whose requests and replies may hold `MaxPayload` bytes of payload and headers, 1 MiB by default.
- `nats.NewExchange(nats.ExchangeConfig{Conn, Prefix, Timeout, PendingMsgs, PendingBytes})` is a `RequestBroker` over core NATS request and reply on `<prefix>.<subject>`, `dove.rpc.<subject>` by default, with replies through the connection's shared response inbox and queue groups for named groups. Requests and replies carry dove's envelope headers, so trace context travels as on the durable path. The server's no-responders status fails a request with `dove.ErrNoResponders`, and a request or reply larger than the server's `max_payload` fails with `dove.ErrTooLarge`, matching the client's `ErrMaxPayload` too. `Answer` returns once the server has confirmed the subscription within `Timeout`, five seconds by default; `PendingMsgs` and `PendingBytes` set the subscription's pending limits. A request published without a reply subject is handled and its reply discarded. The transport module needs the dove release that adds `RequestBroker`.
- `dovetest.RunRequest` checks a `RequestBroker`: a round trip with headers, queue groups, missing responders, handler errors and panics with their codes, the requester's deadline, oversized requests and replies, and a responder that drains or closes. The integration suite runs it against NATS.

## [0.3.0] - 2026-12-14

Released as `v0.3.0` and `nats/v0.3.0`.

### Added

- Direct delivery, for hops where speed matters more than durability, such as pushing a chat message to the node that holds the recipient's connection. A `dove.DirectBroker` publishes each message to the receivers listening on the inbox that its Topic names, at most once: nothing is stored, acknowledged or retried, so a message is lost when no receiver listens, when its receiver falls behind or when the connection drops. Messages from one publisher reach one receiver in publication order over one connection; different publishers have no order. `Listen(inbox, group)` opens a `dove.Receiver`: receivers with an empty group each get every message, receivers that share a group one copy between them. `Receive` reports messages dropped at a full buffer with an error matching `dove.ErrDropped` (code `DOVE_DROPPED`), whose `dove.DropCount` gives their number; `dove.Dropped(n)` makes one for a receiver of your own. `Drain` stops new messages and returns the buffered ones before `io.ErrClosedPipe`. A future `DeliverAt` fails with `ErrUnsupported`.
- `dove.NewInbox` runs a handler for each message of a receiver as a srv endpoint, with `InboxConfig` `Concurrency`, `HandlerTimeout`, `Ordering` (`OrderByKey` keeps each key's order across parallel lanes), `Middleware`, such as `oteldove.Middleware`, `OnDrop`, which receives the number of dropped messages, for a metric, and `Logger`. A handler error or panic is logged and not redelivered. Handlers receive `HandlerInfo` with the inbox as the topic. `Shutdown` drains the receiver, handling the messages it buffered, and `Close` discards them.
- `dove.NewDirect(dove.DirectConfig{Pending})` is an in-process `DirectBroker` whose receivers buffer `Pending` messages, 1024 by default, and report the rest as dropped; its groups take turns.
- `nats.NewDirect(nats.DirectConfig{Conn, Prefix, Timeout, PendingMsgs, PendingBytes})` is a `DirectBroker` over core NATS publish and subscribe on `<prefix>.<inbox>`, `dove.direct.<inbox>` by default, with queue groups for named groups. Messages carry dove's envelope headers, so trace context travels as on the durable path. `Publish` returns once the connection holds the messages and marks one larger than the server accepts with `dove.Permanent`; `Listen` returns once the server has confirmed the subscription within `Timeout`, five seconds by default; `PendingMsgs` and `PendingBytes` set the subscription's pending limits, past which the client drops messages, which the receiver reports. A closed connection fails `Receive` with `dove.Permanent`, which stops an inbox. The transport module needs the dove release that adds `DirectBroker`.
- `dovetest.RunDirect` checks a `DirectBroker`: delivery to the named inbox only, copies for each receiver without a group and one per group, publication order, draining, closing and an inbox. The integration suite runs it against NATS.

## [0.2.0] - 2026-12-14

Released as `v0.2.0`, `nats/v0.2.0`, `outbox/v0.2.0` and `smtp/v0.1.0`.

### Added

- The new module `github.com/luminyra/dove/smtp`, released as `smtp/v0.1.0`, sends email as a `dove.Publisher`, such as an outbox relay's: `Message` encodes a plain-text `Mail` keyed by its recipient, `New` checks a `Config` with conf and YAML tags, whose `Validate` names each bad field with veto, and messages whose recipient or content the server refuses for good, with a 5xx reply to RCPT TO or DATA, are logged with the stage and the reply code and fail with `dove.Permanent` (see Changed), the reply text, which may quote the recipient, at debug level only, while other failures are retried, including a 5xx reply to the greeting, EHLO, STARTTLS, AUTH or MAIL FROM. A mail the server has accepted counts as sent even if QUIT then fails. `smtp/smtptest` runs an SMTP server for tests, and can be told to offer authentication or fail any step. It is a module of its own, so dove itself does not depend on veto.
- `outbox.TxPublisher` stages messages in the transaction that a function finds in the publishing context, such as cask's `DB.TxOf`.
- Outbox dead letters: `RelayConfig.MaxAttempts`, `DeadLetter` and `DeadLetterTopic`. A message that fails with `dove.Permanent` or `ErrUnsupported`, or transiently for `MaxAttempts` polls, goes to `DeadLetter` under `DeadLetterTopic` (`<topic>.dlq` by default) with the `dove-error`, `dove-original-topic` and `dove-attempt` headers of `dove.Consumer`. Without `DeadLetter` it stays in the table with `dead` and `last_error` set and is logged as an error; cleanup keeps it, and `UPDATE dove_outbox SET dead=NULL, attempts=0, retry_at=0 WHERE seq=?` requeues it. Either way the key's next message follows. `MaxAttempts` defaults to zero, retrying transient failures without limit. A row whose envelope cannot be decoded is kept as a dead letter, or deleted with a negative `Retention` (see Changed).
- `nats.Config.Durable` names the durable of an unpartitioned `NewSource`.
- `nats.NewSubscription(cfg, nats.Subscription{Topic, Group, Durable})` opens a source with the connection settings of a `Config` and the subscription settings apart, so that one `Config` serves every subscription of a service. `Subscription` has the same YAML, JSON and environment tags as the fields it replaces. `NewSource` and `Config.Topic`, `Group` and `Durable` keep working (see Deprecated).
- `dove.SystemPublisher` and `dove.PublisherSystem(p)` name the messaging system behind a publisher, for telemetry such as obs/oteldove. `Memory.System()` returns `"memory"`; the NATS publisher, partitioned publisher and broker return `"nats"`. Wrappers should return the system of the publisher they wrap. The outbox staging publisher wraps none and has no system.
- `(*outbox.Outbox).Claimer()` returns a `tick.Claimer` that records claims in the outbox's `_dedup` table, so that schedulers sharing the database, such as `RelayConfig.Claimer`, run each occurrence once without another store. It also implements `tick.Holder`: a job with `tick.Skip` overlap and a `Timeout` runs on one replica at a time, its lease kept in the same table until the run ends or the timeout passes. The relay's cleanup removes expired claims and leases. This needs tick with `tick.Holder`.
- `outbox.Config` and `outbox.RelayConfig` have conf, YAML and JSON tags (`TABLE`, `DIALECT`, `INTERVAL`, `BATCH_SIZE`, `RETENTION`, `LEASE`, `MAX_ATTEMPTS`), with their defaults in `default` tags, as cask's `PoolConfig` does. `Retry`, `DeadLetter`, `DeadLetterTopic`, `Claimer` and `Logger` are code-only and excluded with `-`.
- `smtp.Mail.Validate` checks the recipient, subject and text, and `smtp.Message` calls it, so that a mail that could never be sent fails where it is staged. `smtp.Publisher.Handle` sends one message as a `dove.Handler` for a `dove.Consumer`, and marks a message that can never be sent with `dove.Permanent`. `smtp.Config.LocalName` (`LOCAL_NAME`) is the EHLO name, the machine's host name by default instead of `localhost`. `Config.Validate` refuses a username with `security: none` to a server other than localhost, which net/smtp would refuse on every delivery. Ending the context closes the connection, so a stopping relay no longer waits for the timeout.
- `dove.RevocableDelivery`, a public optional interface for deliveries that the broker can withdraw, replaces the internal ownership convention; NATS deliveries implement it, and the consumer still recognizes the convention of transports built against earlier releases, such as nats/v0.1.0. `dove.DedupOwner(ctx)` returns the lease owner, so that a `DedupStore` of your own can fence stale handlers as the built-in ones do. `DedupConfig.Group` may be empty to use the group in `HandlerInfo`.
- `dovetest.Run` checks that a closed source reports `io.ErrClosedPipe`, which tells a consumer to stop. The `Source` documentation states the requirement.
- `nats.NewPartitionedPublisher(js, partitions)` routes keys to the subjects that partitioned sources read; `NewPublisher` sends to the bare topic, which they never read. `nats.Config.Consumer` adjusts the durable consumers that dove creates, such as `DeliverPolicy`, after which dove sets the fields it depends on.
- `(*outbox.Outbox).Schema()` returns the DDL for the outbox's own table prefix and dialect, one statement per element. `outbox.CompleteTx(ctx, tx, "")` completes the message being handled, so that handlers need not rebuild the escaped key. A negative `RelayConfig.Retention` deletes rows as soon as they are forwarded, for payloads such as one-time links. Outbox dead letters carry `dove-error-code` like the consumer's.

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
- **Behavior change: `smtp.Publisher.Publish` fails on a message that can never be sent.** A message whose payload is not a `Mail`, whose recipient is malformed, or whose recipient or content the server refuses with a 5xx reply to RCPT TO or DATA now fails with an error marked with `dove.Permanent`, as `Handle` does, instead of being logged and dropped with a nil error. An outbox relay makes it a dead letter: published to `DeadLetter` under `DeadLetterTopic`, with `dove-error` such as `smtp: RCPT TO refused with 550`, or kept in the table with `dead` and `last_error` set and logged as an error. The error text and the logs name the stage and the reply code, never the recipient; the reply text stays at debug level. Projects that relied on refused mail disappearing should configure `DeadLetter`, or requeue or delete the kept rows; cleanup keeps dead rows. `Publish` still stops at the first failure.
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
