# Delivery Semantics

ASTER provides **at-least-once** delivery across all messaging transports (`InMemory`, `RabbitMQ`, and `Kafka`). ASTER does **not** provide exactly-once delivery, does **not** claim exactly-once processing, and requires consumer handlers and observers to be designed for duplicate deliveries.

## End-to-End Guarantee

Because broker acknowledgements, database commits, network timeouts, and process crashes cannot be folded into a single distributed two-phase commit across arbitrary transports, duplicate deliveries can occur on several boundaries:

1. **Outbox publish vs. mark-sent:** `OutboxDispatcher` may publish a message to the broker and then fail to record completion in SQL Server (process crash or transient connection loss), causing the outbox row to be dispatched again after lease expiry or restart.
2. **Broker acknowledgement failure:** A consumer handler completes or schedules a retry/DLQ write, and the subsequent broker ack/commit (`BasicAck`, `StoreOffset`, or consumer rebalance/channel drop) fails before reaching the broker.
3. **Consumer crashes and rebalances:** Uncommitted Kafka offsets or unacknowledged RabbitMQ quorum deliveries are redelivered to another consumer instance after `PartitionsLost` or consumer cancellation.
4. **Stop/shutdown boundaries:** When a host stops under load, in-flight handlers or `OutboxDispatcher` work may be interrupted after partial side effects.

## Transactional Outbox and Idempotent Inbox

The EF Core + SQL Server persistence packages (`Aster.Messaging.Persistence.EFCore` and `Aster.Messaging.Persistence.SqlServer`) strengthen **at-least-once** publishing and provide an idempotent **inbox** guard when configured:

- **Transactional outbox:** Application state changes and outbox rows are committed atomically in the same application `DbContext` transaction so messages are not published for rolled-back domain changes and domain commits do not lose outbound messages.
- **Inbox deduplication (`InboxConsumeMiddleware`):** Deduplicates incoming `MessageId` values per consumer endpoint, clears `DbContext.ChangeTracker` on duplicate/retry state transitions as designed, and stamps `ProcessedAtUtc` via `TimeProvider`.
- **Retrying EF Core execution strategy warning:** Combining a retrying EF Core execution strategy with `MaxAttempts > 1` emits startup/validation **Warning `3005`** (`AsterPersistenceValidationHostedService`), because nested retries across EF Core and ASTER multiply total retry attempts and latency. Prefer keeping message-level retries explicit or aligning EF Core execution strategies accordingly.
- **`PublisherConfirms` fail-closed:** When `OutboxOptions` requires publisher confirms and a transport cannot confirm broker receipt, dispatch fails closed rather than silently marking outbox rows sent.
- **Clock skew (`NotBefore`):** Scheduled dispatch (`NotBefore`) uses `TimeProvider` timestamps across application and database nodes; clock skew across producers and dispatchers directly affects earliest dispatch visibility.

For schema setup, model configuration, and cleanup services, see [Outbox & Inbox](outbox-inbox.md).

## Transport-Specific Semantics

| Aspect | InMemory | RabbitMQ | Kafka |
| --- | --- | --- | --- |
| **Durability** | Non-durable; queued messages, pending timers, and in-flight work are lost on stop | Durable when broker queues/messages are durable; quorum queues default `delivery-limit` to `20` | Durable committed log; `auto.offset.reset=earliest` on new consumer groups |
| **Shutdown behavior** | `DisposeAsync` waits up to `30` seconds for active work | Sends `basic.cancel` with an internal timeout independent of the caller's token, then closes channels (channel close waits up to `2` seconds) | Stops poll/consume loops and skips uncommitted tail offsets on crash or `PartitionsLost` |
| **Retry / redelivery** | Immediate retry + in-memory delayed redelivery timers | Immediate retry + broker retry TTL queues (without broker-side jitter) | Immediate retry in-process only; `DelayedRedelivery` is `false` in v1 |
| **Requeue / rotation** | In-memory FIFO requeue | Tail rotation on `Requeue` (increments delivery count on failure; never `BasicNack(requeue: true)` on quorum DLQ) | In-process `Seek` preserves `DeliveryCount > 1` within process; restart resets `DeliveryCount = 1` |
| **Request / reply** | Supported (`TemporaryEndpoints = true`) | Supported (`TemporaryEndpoints = true`) | Unsupported (`TemporaryEndpoints = false`) |

### RabbitMQ Dead-Letter & `Inspect` / `Requeue` Caveats

- Quorum queues default `delivery-limit` to `20`, and queue-naming rules forbid suffixes colliding with `.dead-letter` conventions (`x.dead-letter`).
- Oversized messages rejected to DLX incur broker `x-death` metadata behavior.
- `Inspect` on RabbitMQ dead-letter queues uses rotation, which can reorder messages and risk duplicates if a subsequent ack fails; property mapping preserves only an allow-listed subset of broker properties (omitting `UserId`, `Expiration`, `AppId`, `Priority`, and `ReplyTo`).

See [RabbitMQ Transport](transports-rabbitmq.md) for topology rules and validation checks.

### Kafka Offset & Reduced-DLQ Caveats

- `StoreOffset` enforces an assignment epoch guard so stale handlers completing after rebalance/`PartitionsLost` do not commit offsets owned by another consumer.
- When `KafkaTransport` dead-letters a message in v1, the DLQ envelope uses a reduced representation: message payload body is dropped and only allow-listed headers truncated to `256` characters are carried, so `Requeue` from reduced Kafka DLQ entries is skipped.

See [Kafka Transport](transports-kafka.md) and [Retry, Redelivery & DLQ](retry-redelivery-dlq.md) for full details.

## `IDeadLetterObserver` Idempotency

`IDeadLetterObserver` notifications are also **at-least-once**. An observer may be invoked multiple times for the same `MessageId` — including cases where dead-letter observation runs right before shutdown cancellation abandons the message without acking the broker.

Design all `IDeadLetterObserver` implementations to be idempotent, keyed by `(MessageId, RedeliveryCount, Reason)` (or an equivalent durable deduplication key), and keep observer work fast and non-blocking.

## Request / Reply Semantics

Request/reply correlation via `RequestReplyCoordinator` uses temporary reply endpoints on transports where `ITransportCapabilities.TemporaryEndpoints` is `true` (`InMemory` and `RabbitMQ`):

- A `RequestTimeoutException` only signals that no reply arrived at the caller before the deadline; it does **not** roll back or cancel remote handler execution.
- Handler responses sent via `ConsumeContext.Respond` are buffered and transmitted after the consumer pipeline completes.
- `RequestOptions.MessageId` is currently ignored; ASTER assigns outbound request identifiers internally.

See [Request / Reply](request-reply.md) for configuration and timeout tuning.

## Consumer Idempotency Checklist

1. **Assume duplicates:** Treat every `IConsumer<T>` invocation as repeatable, even when using `InboxConsumeMiddleware` (for example across different endpoints, expired retention windows, or non-DB side effects).
2. **Use deterministic business keys:** Key external side effects (HTTP calls, payments, emails) on `MessageId` or domain idempotency keys rather than assuming single execution.
3. **Keep `IDeadLetterObserver` idempotent:** Deduplicate on `(MessageId, RedeliveryCount, Reason)`.
4. **Separate non-transactional side effects:** Emit domain events to the outbox in the same transaction as entity updates; invoke non-transactional I/O from isolated handlers or sagas with idempotent guards.
5. **Respect header reservation rules:** Do not pass `aster-*`, `traceparent`, or `tracestate` in `MessageOptions.Headers`; ASTER validates and rejects reserved header keys.
