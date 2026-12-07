# Observability (`Aster.Messaging.OpenTelemetry`)

ASTER emits distributed tracing (`ActivitySource`) and metrics (`Meter`) directly from `Aster.Messaging`, `Aster.Messaging.Persistence`, and `Aster.Messaging.Persistence.EFCore` using only .NET BCL primitives (`System.Diagnostics`), with zero required third-party dependencies.

`Aster.Messaging.OpenTelemetry` adds convenience registration extensions on `TracerProviderBuilder` and `MeterProviderBuilder`.

## Registration

```csharp
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddAsterMessagingInstrumentation()
        .AddOtlpExporter())
    .WithMetrics(metrics => metrics
        .AddAsterMessagingInstrumentation()
        .AddOtlpExporter());
```

`AddAsterMessagingInstrumentation()` subscribes to both activity sources / meters defined on `AsterTelemetry`:

- `AsterTelemetry.MessagingSourceName` = `"Aster.Messaging"`
- `AsterTelemetry.PersistenceSourceName` = `"Aster.Messaging.Persistence"`

Disable telemetry in-process via `messaging.Telemetry.Enabled = false`.

## Distributed Tracing Spans

| Span Name | Kind | Producer / Source | Notes |
|---|---|---|---|
| `publish {contract}` | `Producer` | `Aster.Messaging` | Injects active span as outgoing `TraceParent` |
| `send {endpoint}` | `Producer` | `Aster.Messaging` | Injects active span as outgoing `TraceParent` |
| `process {endpoint}` | `Consumer` | `Aster.Messaging` | Parent parsed from incoming `TraceParent` / `tracestate`; root span if invalid; attaches `ActivityEvent("aster.retry")` on immediate retries |
| `outbox dispatch {transport}` | `Producer` | `Aster.Messaging.Persistence` | Links back via `ActivityLink` to `OutboxMessage.TraceParent` |
| `request {endpoint}` | `Client` | `Aster.Messaging` | Created by `IRequestClient<TRequest, TResponse>.GetResponse` |
| `saga {sagaName}` | `Internal` | `Aster.Messaging` | Created inside `SagaConsumerInvoker` |

### Span Attributes & Privacy

Recorded attributes follow OpenTelemetry messaging semantic conventions (`messaging.system`, `messaging.operation.type`, `messaging.operation.name`, `messaging.destination.name`, `messaging.message.id`, `messaging.message.conversation_id`, `messaging.message.body.size`, `error.type`) plus ASTER attributes (`aster.transport.name`, `aster.endpoint.name`, `aster.message.type`, `aster.message.schema_version`, `aster.delivery.attempt`, `aster.redelivery.count`). On Kafka producer/consumer spans, a passive `ActivityListener` also attaches `messaging.destination.partition.id` and `messaging.consumer.group.name`.

- **Never recorded on spans or metrics:** message payloads, user headers, `TenantId` values, `PartitionKey` values, credentials, or exception messages/stack traces (`error.type` records only the exception CLR `FullName` truncated to 256 characters; error status uses fixed safe strings).
- **`tracestate` limit & baggage:** `tracestate` longer than `512` characters is dropped; W3C `baggage` is never read or written.

## Metrics & Bounded Cardinality

All metric tag keys belong to a fixed allow-list (`messaging.system`, `aster.transport.name`, `aster.endpoint.name`, `messaging.destination.name`, `aster.message.type`, `messaging.operation.name`, `outcome`, `error.type`, `kind`, `reason`, `saga`), and every tag value is strictly bounded:

- `aster.endpoint.name`: configured endpoint name, `"aster.reply"` for temporary reply endpoints, or `"_other"`.
- `aster.message.type`: registered `<name>/v<version>`, or `"_unknown"` for forged/unregistered incoming types.
- `messaging.destination.name`: configured endpoint/request-client destination, registered contract, or `"_other"`.
- `outcome` (for `aster.messaging.outbox.dispatched`): `"published"`, `"rescheduled"`, `"dead_lettered"`, `"lease_lost"`, `"completion_failed"`, `"mark_outcome_unknown"`, or `"released"`. (`"lease_lost"` is recorded only when the store reports our lease token no longer owns the delivery and no prior failed attempt could have committed; `"completion_failed"` is recorded when a store completion write throws or exhausts retries and the item stays leased until expiry — covering `MarkPublished` `EventId 2002`, `MarkPublishedBatch` `EventId 3061` / `BeforeBatchMark`, concurrent deferred `Reschedule`/`MarkDeadLettered` flushes `EventId 3068` isolated per item, `ReleaseLease` `EventId 2008`, and sequential `MaxPublishConcurrency = 1` or pre-publish validation `Reschedule`/`MarkDeadLettered` exceptions, which emit `completion_failed` with `error.type`, leave the failed item leased, release unstarted remainder, and propagate out of `RunOnceAsync` for `EventId 2007` backoff — except when an `OperationCanceledException`, including internal `CompletionTimeout` cancellation, occurs concurrently with host shutdown, in which case no outcome metric is recorded for that delivery, the item stays leased until expiry while unstarted remainder is released, and `OperationCanceledException` propagates out of `RunOnceAsync` so the host loop exits cleanly without store backoff; `"mark_outcome_unknown"` (`EventId 3066`/`3067`) is recorded when a retry returns not-found after an earlier timed-out/interrupted attempt or after any failed attempt on a multi-chunk `> 500`-item batch store call whose earlier 500-row chunks may already have committed.)
- `error.type`: exception `FullName` (truncated to 256 chars) if in `System.*`, `Microsoft.*`, `Aster.*`, or a registered consumer assembly; otherwise `"_OTHER"`.

| Instrument | Type | Unit | Source |
|---|---|---|---|
| `messaging.client.sent.messages` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `messaging.client.consumed.messages` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `messaging.client.operation.duration` | `Histogram<double>` | `s` | `Aster.Messaging` |
| `messaging.process.duration` | `Histogram<double>` | `s` | `Aster.Messaging` |
| `aster.messaging.publish.batch_size` | `Histogram<int>` | `{message}` | `Aster.Messaging` (`messaging.operation.name = "publish"`), `Aster.Messaging.Persistence` (`messaging.operation.name = "dispatch"`) |
| `aster.messaging.consume.retries` | `Counter<long>` | `{retry}` | `Aster.Messaging` |
| `aster.messaging.redeliveries` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.dead_letters` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.request.late_responses` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.request.reply_failures` | `Counter<long>` | `{message}` | `Aster.Messaging` |
| `aster.messaging.saga.transitions` | `Counter<long>` | `{transition}` | `Aster.Messaging` |
| `aster.messaging.inbox.duplicates` | `Counter<long>` | `{message}` | `Aster.Messaging.Persistence` (via consumer runtime / inbox) |
| `aster.messaging.outbox.dispatched` | `Counter<long>` (tag `outcome` = `published\|rescheduled\|dead_lettered\|lease_lost\|completion_failed\|mark_outcome_unknown\|released`) | `{delivery}` | `Aster.Messaging.Persistence` |
| `aster.messaging.outbox.pending` | `ObservableGauge<long>` | `{delivery}` | `Aster.Messaging.Persistence` (cached snapshot) |
| `aster.messaging.outbox.oldest_pending_age` | `ObservableGauge<double>` | `s` | `Aster.Messaging.Persistence` (cached snapshot) |
| `aster.messaging.cleanup.deleted` | `Counter<long>` | `{row}` | `Aster.Messaging.Persistence` |

> **Outbox gauge behavior:** `OutboxDispatcher` refreshes the `OutboxStatistics` snapshot on `OutboxDispatcherOptions.StatisticsInterval` (default `30 s`, `TimeSpan.Zero` disables). Observable gauge callbacks read the cached snapshot in memory and never perform database I/O.

## Structured Logging

All internal logging uses `[LoggerMessage]` source generation across assigned EventId bands (`2000–2199` runtime, `2400–2599` Kafka, `2601–2602`/`1001–1005` InMemory, `2701–2704` Request/Reply, `2801–2831` Redis, `2001–2011`/`3005`/`3060–3068`/`3200–3204`/`3501–3504`/`3601–3613`/`3701–3717` Persistence, `3401–3404` Sagas, `4001–4025` RabbitMQ) and never logs payloads, headers, tenant/partition values, URIs, credentials, or raw exception messages.

> **Category-scoped EventIds:** EventIds are unique per logger category (`ILogger<T>`) and per package rather than globally across the entire ecosystem. Two intentional cross-package overlaps exist across distinct logger categories:
> - `2001`–`2003`: `Aster.Messaging` (`MessagingRuntime`, category `Aster.Messaging.MessagingRuntime`: `MessageRejected`, `ConsumerFaulted`, `DisposeCleanupFailed`) vs. `Aster.Messaging.Persistence` (`OutboxDispatcher`, category `Aster.Messaging.Persistence.EntityFrameworkCore.OutboxDispatcher`: `LeaseLost`, `MarkPublishedFailed`, `DeliveryRescheduled`).
> - `3201`: `Aster.Messaging.Persistence.EFCore` (`MessagingCleanupService`, category `Aster.Messaging.Persistence.EntityFrameworkCore.MessagingCleanupService`: `InboxRetentionBelowHorizon`) vs. `Aster.Messaging.Persistence.MongoDb` (`MongoMessagingStartupValidator`, category `Aster.Messaging.Persistence.MongoDb.MongoMessagingStartupValidator`: `InboxRetentionShorterThanHorizon`).
>
> When filtering or alerting on EventIds in structured log sinks, include the logger category (`CategoryName`) alongside `EventId`.

| EventId | Level | Component | Meaning |
|---|---|---|---|
| `2420` | `Error` | Kafka | Dead-letter produce blocked; partition paused and transport health `Unhealthy` |
| `2421` | `Debug` | Kafka | Periodic and shutdown consumer diagnostics counters (consumed, empty/EOF polls, accepted/rejected, seeks, pauses/resumes, stored offsets; zero payload) |
| `3005` | `Warning` | Persistence | Retrying EF Core execution strategy combined with `MaxAttempts > 1` |
| `3060` | `Information` | Persistence | `OutboxDispatcher` concurrency enabled (`MaxPublishConcurrency > 1`) |
| `3061` | `Warning` | Persistence | `MarkPublishedBatch` failed; buffered leases left to expire |
| `3062` | `Warning` | Persistence | `MarkPublishedBatch` lost one or more leases |
| `3063` | `Warning` | Persistence | `MaxPublishConcurrency > 1` ignored because store lacks `IOutboxBatchStore` |
| `3064` | `Warning` | Persistence | Native batch result count mismatch; chunk released without attempt penalty |
| `3065` | `Debug` | Persistence | Per-pass `OutboxDispatcher` timing diagnostics (concurrency, claimed, processed, chunks, claim/publish/mark/release/total ms; zero payload) |
| `3066` | `Information` | Persistence | Single `MarkPublished` retry returned not-found after an earlier timed-out or interrupted attempt (`mark_outcome_unknown`) |
| `3067` | `Information` | Persistence | `MarkPublishedBatch` retry returned not-found delivery(s) after an earlier timed-out or interrupted attempt (`mark_outcome_unknown`) |
| `3068` | `Warning` | Persistence | Deferred `OutboxDispatcher` failure flush (`Reschedule` / `MarkDeadLettered`) threw during native-batch or key-lane completion (`outcome="completion_failed"`); remaining failures/lanes continue and the failed delivery stays leased until expiry |
