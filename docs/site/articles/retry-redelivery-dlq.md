# Retry, Delayed Redelivery & Dead-Letter Queues

ASTER provides a two-tier failure pipeline (`Aster.Messaging.Abstractions` + `Aster.Messaging`) plus dead-letter observers and cross-transport DLQ administration. By default, **immediate retries (`MaxAttempts = 1`) and delayed redelivery (`Intervals = []`) are disabled** so Phase 3–5 behavior is unchanged unless configured.

## Tier 1: Immediate In-Process Retries (`IRetryPolicy`)

```csharp
messaging.DefaultRetry.MaxAttempts = 3; // 1..10
messaging.DefaultRetry.InitialDelay = TimeSpan.FromMilliseconds(100); // 0..30s
messaging.DefaultRetry.MaxDelay = TimeSpan.FromSeconds(1);            // >= InitialDelay, <= 30s
messaging.DefaultRetry.BackoffFactor = 2.0;                           // 1..10
messaging.DefaultRetry.JitterFactor = 0.2;                            // 0..1
messaging.DefaultRetry.AttemptTimeout = TimeSpan.FromSeconds(30);     // null or 100ms..10min

// Per-endpoint override (Retry or RetryPolicy, never both)
messaging.ConfigureEndpoint<OrderConsumer>(ep =>
{
    ep.Retry = new RetryPolicyOptions { MaxAttempts = 4 };
});
```

- **Fresh scope per attempt:** Every attempt creates a new `AsyncServiceScope`, a fresh `ConsumeContext` (`DeliveryInfo(DeliveryCount, RedeliveryCount, Attempt)`), and—for attempt >= 2—deserializes a fresh message instance from `Envelope.Body`. With `AddAsterInbox<TDbContext>`, each failed attempt rolls back its inbox transaction and the retry runs in a new transaction.
- **Per-attempt timeout (`AttemptTimeout`):** Enforced via a linked cancellation token. If `AttemptTimeout` fires (while the transport stop token is not cancelled), the `OperationCanceledException` is mapped to `TimeoutException` (`Transient`).
- **MaxRetryBudget (default 15 minutes, range 1–25 minutes):** Checked statically on `RetryPolicyOptions` (`MaxAttempts × (AttemptTimeout ?? 0) + worst-case backoffSum <= MaxRetryBudget`) and enforced at runtime for custom `IRetryPolicy` implementations (`EventId 2108`). The 15-minute default sits below RabbitMQ's default 30-minute `consumer_timeout` so immediate retries do not cause channel timeouts.

## Error Classification (`IErrorClassifier`)

`DefaultErrorClassifier.Instance` treats the following exceptions (and `AggregateException` whose flattened inner exceptions are all permanent) as `ErrorDisposition.Permanent`—skipping both immediate retry and delayed redelivery:

- `MessageRejectedException`
- `ArgumentException` (and subclasses)
- `FormatException`
- `InvalidCastException`
- `NotSupportedException`
- `NotImplementedException`
- `System.Text.Json.JsonException`
- `MessagingConfigurationException`
- `UnsupportedTransportCapabilityException`
- `SagaEventNotAllowedException`
- `SagaDataTooLargeException`

All other exceptions default to `ErrorDisposition.Transient`. Custom classifiers replace the default; delegate to `DefaultErrorClassifier.Instance.Classify(ex)` when extending it. If a classifier throws (`EventId 2101`), the error is treated as `Permanent`.

## Tier 2: Delayed Redelivery (`IRedeliveryPolicy`)

When immediate retries are exhausted (or budget prevents further immediate retries), endpoints configured with `Redelivery` / `RedeliveryPolicy` schedule delayed redelivery via `ITransportRedeliveryScheduler`:

```csharp
messaging.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(5));
messaging.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(30));
messaging.DefaultRedelivery.Intervals.Add(TimeSpan.FromMinutes(2));
```

- Intervals are strictly ascending, between `1 s` and `24 h`, whole milliseconds, at most `10` entries.
- Choose progressively increasing intervals to mitigate thundering-herd spikes (RabbitMQ retry queues use deterministic per-queue TTLs with **no** jitter).
- Transports with `Capabilities.DelayedRedelivery == false` (such as Kafka in v1) fail startup validation with `UnsupportedTransportCapabilityException` if any endpoint configures redelivery intervals.
- **Shutdown precedence (`NIT1`):** Cancellation of the runtime `stopToken` during `ScheduleRedelivery` abandons the delivery (`OperationCanceledException`) instead of dead-lettering it.
- Only after `ScheduleRedelivery` confirms acceptance does the runtime return and ACK the original message.
- On `InMemoryTransport`, delayed redelivery uses `InMemoryTransport.TimeProvider` timers (deterministic with `FakeTimeProvider` in tests, lost on `Stop`).

## Dead-Letter Observers (`IDeadLetterObserver`)

Register singleton observers via `messaging.AddDeadLetterObserver<TObserver>()`.

- Observers run sequentially in registration order with a 5-second timeout each; observer failures are logged (`EventId 2104`) and swallowed.
- `DeadLetterContext` carries safe metadata (`TransportName`, `EndpointName`, `MessageId`, `Contract`, `Reason`, `ExceptionType` controlled by `DeadLetter.RecordExceptionType`, `Attempts`, `RedeliveryCount`), never payload or user headers.
- **Idempotency requirement:** Observers may be invoked more than once for the same `MessageId` (for instance, if a stop-token cancellation abandons the message after an observer ran, or if a crash occurs before broker dead-letter ACK). Always make observers idempotent keyed by `(MessageId, RedeliveryCount, Reason)`.

## Dead-Letter Admin (`IDeadLetterAdmin`)

Inject `IDeadLetterAdmin` to inspect or requeue dead-lettered messages on any started transport supporting `IDeadLetterQueueAdmin` (`InMemory`, `RabbitMQ`, `Kafka`):

- Restricted strictly to configured non-temporary endpoints in `IMessagingTopology.Endpoints` (`ArgumentException` otherwise); `maxMessages` must be `1..10_000`.
- Serialized per endpoint via `SemaphoreSlim` within the process.
- `Inspect` returns `DeadLetterMessageInfo` records containing no payload bytes or user headers.
- See [RabbitMQ Transport](transports-rabbitmq.md) and [Kafka Transport](transports-kafka.md) for transport-specific `Inspect`/`Requeue` behavior (including RabbitMQ rotation reordering and Kafka skipping reduced body-dropped records).
