# Migration Guide

This guide covers upgrading between ASTER versions and migrating cleanly from MediatR and AutoMapper patterns to ASTER's explicit, startup-validated design.

## Upgrading from `1.0.0-rc.4` to Next (`1.0.0`)

### Outbox Dispatcher `completion_failed` vs `lease_lost` Metric Tag & Key-Lane Isolation (`Aster.Messaging.Persistence`)

- **New `outcome = "completion_failed"` tag on `aster.messaging.outbox.dispatched`:** Previously (`1.0.0-rc.4`), failed database completion writes—such as `MarkPublished`/`MarkPublishedBatch` exhausting retries or throwing, `Reschedule`/`MarkDeadLettered` throwing during deferred-failure flushes (`EventId 3068`), or `ReleaseLease` throwing (`EventId 2008`)—recorded `outcome = "lease_lost"`, which was misleading because the lease was not lost (the row simply stayed leased until natural lease expiry). Now those failures—as well as sequential (`MaxPublishConcurrency = 1`) or pre-publish validation `Reschedule`/`MarkDeadLettered` exceptions (which emit `completion_failed`, leave the item leased, release unstarted remainder, and propagate for `EventId 2007` store backoff)—emit **`outcome = "completion_failed"`**, while **`outcome = "lease_lost"`** is emitted **only** when the store explicitly reports that our `LeaseToken` no longer owns the row (and `"mark_outcome_unknown"` covers not-found retries after an earlier timed-out/interrupted attempt or any failed attempt on a multi-chunk `> 500`-item batch store call).
  - **Dashboard & alert action:** Update dashboards, SLO queries, and alerts that previously filtered only on `outcome = "lease_lost"` to also inspect `outcome = "completion_failed"` (corresponding to `EventId` `2002`, `2008`, `3061`, and `3068`) if you track database completion failures / pending lease-expiry waits.
- **Key-lane deferred-failure isolation parity (`EventId 3068`):** `RunKeyLaneAsync` (non-native-batch `MaxPublishConcurrency > 1` transports such as RabbitMQ/Redis) now isolates exceptions from deferred `Reschedule`/`MarkDeadLettered` writes per item using the same handling as native-batch `FlushPendingFailuresAsync`: it logs safe `Warning` `EventId 3068` (`DeferredFailureFlushFailed`), records `outcome = "completion_failed"`, leaves the failed delivery leased until expiry while releasing any subsequent unstarted items in that `PartitionKey` lane, continues other lanes without halting the pass, and never swallows host-shutdown `OperationCanceledException`.
- **Transient mark-retry additions:** SQL Server errors `701`, `802`, `8645`, and `8651` and PostgreSQL SQLSTATE `53200` (`out_of_memory`, alongside existing `53300`) are now classified as transient for bounded `MarkPublished`/`MarkPublishedBatch` retries.
- **Category-scoped EventIds:** EventIds are unique per logger category (`ILogger<T>`) and per package (`2001`–`2003` appear in both `Aster.Messaging` and `Aster.Messaging.Persistence`; `3201` appears in both `Aster.Messaging.Persistence.EFCore` and `Aster.Messaging.Persistence.MongoDb`). Include `CategoryName` alongside `EventId` in log queries/alerts (see [Observability](observability.md)).

---

## Upgrading from `1.0.0-rc.3` to `1.0.0-rc.4`

### Pre-GA API Naming & Compatibility (`1.0.0-rc.3` → `1.0.0-rc.4`)

To align SQL Server and RabbitMQ API naming with the PostgreSQL, Kafka, and Redis packages before 1.0 GA while preserving full source and binary compatibility with `1.0.0-rc.1`–`1.0.0-rc.3`, the following members and types were introduced. Every shipped (`1.0.0-rc.1`–`1.0.0-rc.3`) member/type listed below remains available as a forwarding alias marked `[Obsolete(..., error: false)]` and `[EditorBrowsable(EditorBrowsableState.Never)]` and will be **removed in `2.0`**:

| Package | Old Name (Obsolete, removed in 2.0) | New Name | Compatibility Notes |
|---|---|---|---|
| `Aster.Messaging.Persistence.SqlServer` | `AddAsterMessagingSchema(connectionString, schema)` | `AddAsterSqlServerMessagingSchema(connectionString, schema)` | Obsolete extension forwards directly to `AddAsterSqlServerMessagingSchema`. |
| `Aster.Messaging.Persistence.SqlServer` | `AsterMessagingSchemaMigrator.MigrateAsync(services, ct)` | `AsterSqlServerMessagingSchemaMigrator.MigrateAsync(services, ct)` | Obsolete static class forwards directly to `AsterSqlServerMessagingSchemaMigrator.MigrateAsync`. |
| `Aster.Messaging.Transport.RabbitMQ` | `StartupConnectMode` (`enum`) | `RabbitMqStartupConnectMode` (`enum`) | C# enums cannot alias one another; `StartupConnectMode` remains obsolete alongside `RabbitMqStartupConnectMode` (`Block = 0`, `Background = 1`). |
| `Aster.Messaging.Transport.RabbitMQ` | `RabbitMqTransport.StartupConnectMode` (`StartupConnectMode`) | `RabbitMqTransport.ConnectMode` (`RabbitMqStartupConnectMode`) | `ConnectMode` does **not** match `KafkaTransport.StartupConnectMode` / `RedisTransport.StartupConnectMode` because C# cannot declare two properties with the same name and different types; obsolete `StartupConnectMode` forwards get/set to `ConnectMode` (sharing validation and post-`Start` mutability checks). **2.0 plan:** rename `ConnectMode` to `StartupConnectMode` (of type `RabbitMqStartupConnectMode`) when the obsolete `StartupConnectMode` alias is removed in `2.0`. |
| `Aster.Messaging.Transport.RabbitMQ` | `RabbitMqTransport.MaxMessageSizeBytes` (`int`) | `RabbitMqTransport.MaxMessageBytes` (`int`) | Obsolete property forwards get/set to `MaxMessageBytes` (matching `KafkaTransport.MaxMessageBytes` and `RedisTransport.MaxMessageBytes`). |

> [!NOTE]
> **`AsterMessagingSchemaDbContext` intentionally retains its name:** `Aster.Messaging.Persistence.SqlServer`'s EF Core migrations and `AsterMessagingSchemaDbContextModelSnapshot` bind via `[DbContext(typeof(AsterMessagingSchemaDbContext))]`. Keeping `AsterMessagingSchemaDbContext` unchanged (while renaming the DI extension `AddAsterSqlServerMessagingSchema` and migrator `AsterSqlServerMessagingSchemaMigrator`) ensures EF Core migration discovery, `HasPendingModelChanges()`, and existing users' `[messaging].[__EFMigrationsHistory]` workflows continue working without breaking upgrades.

### RabbitMQ Publisher Confirm Pipelining & Memory Budget (`ADR-040`)

- **Single-channel confirm pipelining (`MaxInFlightPublishesPerChannel`):** `RabbitMqTransport.MaxInFlightPublishesPerChannel` defaults to **`128`** (valid range `1..4096`; immutable after `Start()`). Pooled publisher and dead-letter channels pipeline concurrent `BasicPublishAsync` confirmations without holding a lock across broker RTT. Set `MaxInFlightPublishesPerChannel = 1` to restore strict 1-in-flight-per-channel serialization.
- **Default prefetch & opt-in memory budget (`ConsumerPrefetchMemoryBudgetBytes`):** **No action required for durable queues; automatic durable prefetch is unchanged from `1.0.0-rc.3` (`Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)`), while temporary exclusive reply queues (`Temporary = true`) now default to `Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)`** (both modes preserve a floor of `ConcurrentMessageLimit`). `RabbitMqTransport.ConsumerPrefetchMemoryBudgetBytes` (`long?`) defaults to **`null`** (disabled, opt-in), keeping automatic prefetch count-bounded like the ASTER-managed part of Kafka and Redis (`librdkafka` has its own byte bound `queued.max.messages.kbytes`). When set, it caps automatic prefetch (`EndpointDefinition.PrefetchCount == null`) at `(int)Math.Clamp(budget / MaxMessageBytes, 1L, ushort.MaxValue)` while preserving the `ConcurrentMessageLimit` floor, logging `EventId 4024` (`ConsumerPrefetchCappedByMemoryBudget`, `Information`) once per endpoint per transport instance when capped and `EventId 4025` (`ConsumerEffectivePrefetch`, `Debug`) on each channel open. Explicit `PrefetchCount` (`1..65535`) is always honored verbatim.

> [!WARNING]
> **Client memory planning & crash-redelivery risk:** `RabbitMQ.Client` 7.x assembles and buffers whole message bodies in an unbounded dispatcher queue **before** ASTER checks `MaxMessageBytes`, so `MaxMessageBytes` alone does not bound client buffering; the real per-message ceiling is the broker's `max_message_size`. Worst-case client buffering per endpoint is approximately `effectivePrefetch × min(broker max_message_size, actual message size)` — at defaults, `1024 × broker max_message_size` (e.g., `16 MiB` on RabbitMQ 4.x ⇒ `16 GiB/endpoint`). `ConsumerPrefetchMemoryBudgetBytes` acts as a hard byte bound **only** when the broker's `max_message_size <= MaxMessageBytes` (and `ConcurrentMessageLimit` does not exceed the cap): configure broker `max_message_size` accordingly, and cap buffering via explicit `EndpointDefinition.PrefetchCount` or opt-in `ConsumerPrefetchMemoryBudgetBytes` (e.g., `256L * 1024 * 1024`). Additionally, an OOM-kill with many unacknowledged deliveries causes the broker to requeue the entire prefetch window (`+1` `x-delivery-count`); repeated crashes can trigger quorum-queue `delivery-limit` (default `20` on RabbitMQ 4.x) and dead-letter valid messages. Mitigate by enforcing broker/transport size limits, bounding prefetch via `ConsumerPrefetchMemoryBudgetBytes` or explicit `PrefetchCount`, and monitoring/requeueing via the endpoint DLX (`<endpoint>.dead-letter`).
- **Publish-outage & `connection.blocked` handling:** `RabbitMqTransport` monitors `ConnectionBlockedAsync` / `ConnectionUnblockedAsync` on the publish connection, reports `Degraded` (`"publish-connection-blocked"` / `"durable-consumer-paused"`), pauses durable consumers cleanly without pushing valid in-flight deliveries to the DLQ, and resumes automatically on recovery or unblock.

### Dapper Persistence Packages (`Aster.Messaging.Persistence.Dapper*`, ADR-039)

- Three new EF Core-free packages — `Aster.Messaging.Persistence.Dapper`, `Aster.Messaging.Persistence.Dapper.SqlServer`, and `Aster.Messaging.Persistence.Dapper.PostgreSql` — provide atomic outbox publishing (`IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher` with `SqlBulkCopy` / `COPY BINARY`), inbox deduplication (`IDapperConsumeSession`), saga persistence (`AddAsterDapperSagaStore`), cleanup, and an opt-in schema initializer (`IDapperMessagingSchemaInitializer.EnsureSchemaAsync`) compatible with existing EF Core `messaging` schemas. See [Dapper Persistence](persistence-dapper.md).

### Outbox Dispatcher Mark Retry, `mark_outcome_unknown`, and Permit Release (`Aster.Messaging.Persistence`, ADR-041)

- **Bounded `MarkPublished` / `MarkPublishedBatch` retry:** Transient database and timeout failures (`DbException.IsTransient`, SQL Server error numbers, PostgreSQL `SqlState`, MongoDB transient exceptions, `TimeoutException`, `SocketException`, `EndOfStreamException`, non-shutdown `OperationCanceledException`) are retried with exponential backoff (`100 ms..1 s ± 20%` jitter) within remaining lease budget using a fresh `5 s` `CompletionTimeout` per attempt, stopping immediately on host shutdown (`shutdown_cancelled`).
- **New `outcome = "mark_outcome_unknown"` telemetry tag (`EventId 3066`/`3067`) & `3068` warning:** When a `MarkPublished` or `MarkPublishedBatch` retry returns not-found after an earlier timed-out or interrupted attempt, `aster.messaging.outbox.dispatched` records `outcome = "mark_outcome_unknown"` (logged at `Information`, EventIds `3066`/`3067`) rather than `lease_lost` (`Warning`). Update dashboards or alert queries that previously filtered only for `"lease_lost"`, noting the documented trade-off that an actual lease loss immediately following a timed-out mark attempt is emitted as `"mark_outcome_unknown"` (`Information`). Additionally, native-batch deferred failure flushes (`Reschedule`/`MarkDeadLettered`) isolate exceptions per item with `Warning` `EventId 3068` (`DeferredFailureFlushFailed`), leaving failed items leased until expiry without decrementing `AttemptCount` (in `1.0.0-rc.4`, `3068` emitted `outcome = "lease_lost"`, which was changed to `outcome = "completion_failed"` after `rc.4`).
- **Pre-mark publish permit release:** `OutboxDispatcher` now releases `InFlightPermits` before running database completion I/O (`MarkPublishedBatch`, `Reschedule`, or `MarkDeadLettered`) so slow SQL completion retries on one transport or `PartitionKey` lane do not stall unrelated transports or lanes (while bounding concurrent mark operations by active worker count).

### SQL Server Monotonic Outbox ID Format (`SqlServerOutboxIdGenerator`)

- **ID layout change (SQL Server only):** `Aster.Messaging.Persistence.EFCore` and `Aster.Messaging.Persistence.SqlServer` switched from standard UUIDv7 (`Guid.CreateVersion7()`) to `SqlGuid`-monotonic RFC 9562 v8 primary keys for `OutboxMessages.Id` and `OutboxDeliveries.Id` (`48`-bit Unix ms in `bytes[10..15]`, RFC 9562 variant + `14`-bit atomic sub-counter in `bytes[8..9]`, version nibble `8` + `60` CSPRNG random bits in `bytes[0..7]`), eliminating SQL Server clustered-index page splits and cleanup deadlocks; the new `Aster.Messaging.Persistence.Dapper.SqlServer` package uses these SQL-ordered IDs from its first release. PostgreSQL (`.PostgreSql` and `.Dapper.PostgreSql`) and MongoDB stores continue using UUIDv7.
- **No schema migration required; existing and mixed rows unaffected:** Both formats remain standard 16-byte `uniqueidentifier` keys (`Id` is an opaque identifier, and claim ordering relies on `(NextAttemptAtUtc, CreatedAtUtc, Sequence, Id)`). Existing `OutboxMessages` and `OutboxDeliveries` rows from `1.0.0-rc.1`–`rc.3` are unaffected, and mixed old UUIDv7 and new SQL-Server-ordered IDs coexist cleanly in the same tables without backfills or downtime.

### SQL Server Cleanup Recheck Fix

- `SqlServerMessagingCleanupStore.DeletePublishedOlderThan` materializes candidate IDs and re-evaluates delivery eligibility on `DELETE` to prevent `READ COMMITTED` (`READ_COMMITTED_SNAPSHOT` OFF) index-spool phantom deletes; enabling `READ_COMMITTED_SNAPSHOT` remains recommended.

---

## Upgrading from `1.0.0-rc.2` to `1.0.0-rc.3`

### RabbitMQ Separate Publish & Consume Connections (`SeparateConsumerConnection = true`, ADR-038)

`RabbitMqTransport.SeparateConsumerConnection` (`bool`, default **`true`**) now isolates consumer channels and exclusive temporary reply endpoints onto a dedicated `<baseName>-consume` connection separate from the `<baseName>-publish` connection used by publisher slots, `IDeadLetterQueueAdmin`, delayed redelivery, and consumer dead-letter republishes (where `<baseName>` is `ClientProvidedName` or `aster-<transportName>`):

- **Broker connection count impact:** Each `RabbitMqTransport` instance opens **2** AMQP connections to the broker by default instead of **1**. If your environment enforces strict per-pod connection quotas, set `SeparateConsumerConnection = false` to preserve `1.0.0-rc.2` single-connection sharing.
- **Health, recovery & at-least-once DLQ semantics:** Both connections enable independent `AutomaticRecovery` / `TopologyRecovery` and report combined health via `ITransportHealthProbe.GetHealth()`. Consumer dead-lettering (`DeadLetterAndAckAsync`) still confirms the DLQ publish on `-publish` **before** acknowledging the source delivery on `-consume` (falling back to `basic.reject(requeue: false)` if the DLQ publish fails), preserving at-least-once delivery.

```csharp
messaging.AddTransport<RabbitMqTransport>("rabbit", t =>
{
    t.ConnectionString(rabbitUri);
    // Default is true in 1.0.0-rc.3; set false only to keep rc.2 single-connection sharing
    t.SeparateConsumerConnection = true;
});
```

### RabbitMQ Default Quorum-Queue Prefetch

When `EndpointDefinition.PrefetchCount` is `null`, `RabbitMqTransportConsumer` now defaults to:

```csharp
Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)
```

(`256` at `concurrency = 1`, `1024` at `concurrency = 16`, capped at `1024`; explicit `PrefetchCount` values `1..65535` remain unchanged. Note that `1.0.0-rc.4` adds opt-in `ConsumerPrefetchMemoryBudgetBytes`, defaulting to `null`, so `1.0.0-rc.3` automatic prefetch behavior is unchanged unless opted in.)

- **Measured justification:** Because RabbitMQ quorum queues incur Raft consensus latency per batch/ack, the `1.0.0-rc.2` default of `64` starved the consumer pipeline. On `rabbitmq.e2e` with `SeparateConsumerConnection = true`, `concurrency = 16`, `512 B` payloads, and batch size `100`, raising default prefetch from `64` to `1024` increased median throughput from **`10,684.9 msg/s`** (`9,139.9–11,328.7`, `p50` `4,481.02 ms`) to **`22,156.7 msg/s`** (`21,477.9–25,039.8`, `p50` `197.89 ms`, `p99` `495.10 ms`, broker peak RAM `185.1 MiB`, `0` missing, `0` duplicate).
- **Memory planning:** Specify `ep.PrefetchCount` explicitly on endpoints handling multi-megabyte payloads or running in memory-constrained containers.

### RabbitMQ `PublisherChannelCount` Ceiling (`1..128`)

`RabbitMqTransport.PublisherChannelCount` now accepts **`1..128`** (raised from `1..16`), while preserving the default **`Math.Clamp(Environment.ProcessorCount, 1, 16)`**:

- **Trade-off behind keeping default `<= 16`:** Raising the default on top of `SeparateConsumerConnection = true` would multiply open broker AMQP channels per instance by `2×`–`4×`, while single-hop `16`-producer workloads already saturate at `16`–`32` channels (`3,799.1` vs `4,055.9` msg/s, overlapping).
- **Measured two-hop justification:** When single-publish concurrency exceeds `16` (for example `16` producers + `16` step-1 consumers = `32` concurrent publishers), raising `PublisherChannelCount` from `16` to `32` increases throughput by **`+70.5%`–`+71.2%`** (`1,996.7 → 3,417.6 msg/s` at `prefetch = 64`; `2,018.0 → 3,440.6` at `1024`) and cuts median latency **`-86.8%`–`-92.0%`** (`1,759.23 → 232.70 ms`; `1,513.47 → 120.70 ms`), non-overlapping across all 7 metrics; raising to `64` further reduces `p50` to `71.55–76.16 ms` at the cost of `4×` publisher channels per instance on the broker.
- **Confirm pipelining in `1.0.0-rc.4`:** Intra-channel `BasicPublishAsync` confirm pipelining remained deferred in `1.0.0-rc.3` and shipped in `1.0.0-rc.4` via `MaxInFlightPublishesPerChannel` (see [RabbitMQ Transport](transports-rabbitmq.md)).

### `ChannelAckBatcher` Post-Recovery Recreation & Drift Fix (ADR-035)

- **Post-recovery ack batching:** In `1.0.0-rc.2`, auto-recovered `RabbitMQ.Client` channels remained permanently on individual acknowledgements after a connection drop. In `1.0.0-rc.3`, consumers proactively close the prior `IChannel` after connection recovery and attach a fresh `IChannel` + `ChannelAckBatcher` so cumulative `basic.ack(multiple: true)` batching resumes safely. Generation checks re-validated inside `_channelOpGate` prevent stale delivery tags from settling on the new channel; any unacked deliveries on the old channel are redelivered once by the broker.
- **Counter-drift reconciliation:** `ChannelAckBatcher.DrainAboveWatermarkReadyToAckLocked` resets `_aboveWatermarkReadyCount` and ready-tag bounds to `0`, and `FlushLoopAsync` clears pending flags when idle, preventing spin loops or shutdown hangs under counter drift.

### Transactional Outbox Batch Enqueue (`IOutboxBatchPublisher<TDbContext>` & `IMongoOutboxBatchPublisher`, ADR-036)

Shipped `IOutboxPublisher<TDbContext>` and `IMongoOutboxPublisher` interfaces remain untouched. To stage or write a bounded batch (`1..1000` messages; `<= 5000` total MongoDB deliveries across target transports) atomically with all-or-nothing pre-validation and monotonic RFC 9562 UUIDv7 intra-batch delivery ordering:

- **EF Core (`Aster.Messaging.Persistence.EFCore`):** Inject scoped `IOutboxBatchPublisher<TDbContext>` and call `EnqueueBatchAsync(...)` before `await db.SaveChangesAsync(ct)`.
- **MongoDB (`Aster.Messaging.Persistence.MongoDb`):** Inject scoped `IMongoOutboxBatchPublisher` and call `EnqueueBatchAsync(session, ...)` inside an active transaction (executed as a single ordered `BulkWriteAsync` preserving server `$$NOW` evaluation).

### `OutboxDelivery.Sequence` IDENTITY Migration & Large-Table Lock Notes (`AddOutboxDeliverySequence`)

`OutboxDelivery` adds `Sequence` (`long`) alongside `AddOutboxDeliverySequence` EF Core migrations in both `Aster.Messaging.Persistence.SqlServer` and `Aster.Messaging.Persistence.PostgreSql`, updating `IX_OutboxDeliveries_Claim` to `(NextAttemptAtUtc, CreatedAtUtc, Sequence)` so claims remain strictly deterministic FIFO even when back-to-back inserts share the same timestamp tick:

- **SQL Server:** `ALTER TABLE [messaging].[OutboxDeliveries] ADD [Sequence] bigint NOT NULL IDENTITY(1,1)` populates existing rows under a **`Sch-M`** schema-modification lock and rebuilds `IX_OutboxDeliveries_Claim`.
- **PostgreSQL:** `ALTER TABLE "messaging"."OutboxDeliveries" ADD COLUMN "Sequence" bigint GENERATED ALWAYS AS IDENTITY NOT NULL` acquires an **`ACCESS EXCLUSIVE`** lock while populating existing rows, and `CREATE INDEX` acquires a **`SHARE`** lock (blocking concurrent writes).
- **Large-table rollout recommendations:** Purge/archive old `Published` (`Status = 2`) rows beforehand, preview DDL with `dotnet ef migrations script` against production-sized staging data, apply during a maintenance window (or create the PostgreSQL index via `CREATE INDEX CONCURRENTLY` outside the transaction and synchronize migration history), and never supply `Sequence` explicitly in manual `INSERT`/`SqlBulkCopy` statements.
- **Applications mapping outbox entities in a custom `DbContext`:** If your application calls `modelBuilder.ConfigureAsterOutboxEntities(..., excludeFromMigrations: false)` inside its own `DbContext` instead of using `AsterMessagingSchemaMigrator` / `AsterPostgreSqlMessagingSchemaMigrator`, you **must generate and apply your own EF Core migration** (`dotnet ef migrations add ...`) to add the `Sequence` column and rebuild `IX_OutboxDeliveries_Claim`.

### Inbox `OUTPUT 1` / `RETURNING 1` & `HasChanges()` Optimization (ADR-037)

`InboxConsumeMiddleware<TDbContext>` replaces double-`SaveChangesAsync` / exception-driven duplicate handling on SQL Server and PostgreSQL with `ChangeTracker`-free parameterized conditional `INSERT` via `IRawSqlCommandBuilder` and `ExecuteScalarAsync`:

- **SQL Server (`INSERT ... OUTPUT 1 SELECT ... WHERE NOT EXISTS`):** Returns `1` on insert and `null` on duplicate even when `SET NOCOUNT ON` or table triggers alter `ExecuteNonQuery` row counts.
- **PostgreSQL (`INSERT ... ON CONFLICT DO NOTHING RETURNING 1`):** Suppresses normal duplicates without throwing `23505` or aborting the transaction (`25P02`). Under `REPEATABLE READ` or `SERIALIZABLE` isolation, concurrent serialization conflicts raise `40001` as a transient retryable error rather than a duplicate key violation.
- **No-change consumer `SaveChangesAsync` skip:** Post-`next()` `SaveChangesAsync` now runs only when `dbContext.ChangeTracker.HasChanges()` is `true`. If your application relies on `ISaveChangesInterceptor` hooks (`SavingChanges` / `SavedChanges`) firing even for read-only messages with zero tracked EF entities, invoke `await dbContext.SaveChangesAsync(ct)` explicitly inside the consumer.

### MongoDB TTL Mismatch Fail-Fast (`3609`) & Non-UUID Poison Warning (`3613`)

- **TTL mismatch fail-fast (`EventId 3609`):** Even with `CreateIndexes = true`, `MongoMessagingStartupValidator` now fails fast (`MessagingConfigurationException`, EventId **`3609`**) before running `collMod` if any TTL index (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed`) has a mismatched key or `partialFilterExpression`, preventing MongoDB's TTL monitor from deleting `Pending`, `Leased`, or `DeadLettered` records. Non-TTL secondary indexes (`ix_msg`, `ix_env_id`, `ix_dlq`) continue to log Warning `3607`. To remediate `3609`, drop the misdefined TTL index (e.g., `db.<prefix>outbox.dropIndex("ix_ttl_published")`) and restart or recreate it with the expected definition.
- **Non-UUID `_id` skip warning (`EventId 3613`):** Step 1 of `MongoOutboxStore.Claim` filters `_id: { $type: "binData" }` in MongoDB so non-binary `_id` poison documents (`ObjectId`, `string`, `int`, etc.) are excluded without blocking valid deliveries or logging `3613`. Non-UUID `binData` `_id` documents are skipped and emit rate-limited Warning `3613` (`30 s` cooldown, collection name and cumulative skip-event count only). Inspect out-of-band without reading `env.body` via `db.<prefix>outbox.find({ _id: { $not: { $type: "binData" } } }, { _id: 1, status: 1, transportName: 1, createdAtUtc: 1 })` (and check `binData` subtype/length if `3613` fires).

See [RabbitMQ Transport](transports-rabbitmq.md), [Outbox, Inbox & Scheduling](outbox-inbox.md), [PostgreSQL Persistence](persistence-postgresql.md), and [MongoDB Persistence](persistence-mongodb.md) for full details.

---

## Upgrading from `1.0.0-rc.1` to `1.0.0-rc.2`

### Provider-Neutral Outbox Dispatcher (`Aster.Messaging.Persistence`)

`OutboxDispatcher`, `OutboxDispatcherOptions`, and `AddAsterOutboxDispatcher` have been extracted from `Aster.Messaging.Persistence.EFCore` into the new provider-neutral package **`Aster.Messaging.Persistence`** (which has no EF Core dependency):

- **When to add `PackageReference` to `Aster.Messaging.Persistence`:** An explicit `<PackageReference Include="Aster.Messaging.Persistence" />` is **only required when you do not use `Aster.Messaging.Persistence.EFCore`** (for example with `Aster.Messaging.Persistence.MongoDb` or a custom `IOutboxStore`), because `Aster.Messaging.Persistence.EFCore` already pulls `Aster.Messaging.Persistence` transitively.
- **Removed EF Core extension method:** `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` was removed from `Aster.Messaging.Persistence.EFCore` and replaced by `AsterOutboxDispatcherServiceCollectionExtensions.AddAsterOutboxDispatcher` (still in namespace `Microsoft.Extensions.DependencyInjection`).
- **Source vs. binary compatibility:** `OutboxDispatcherOptions` remains in namespace `Aster.Messaging.Persistence.EntityFrameworkCore` and is type-forwarded from `Aster.Messaging.Persistence.EFCore` via `[TypeForwardedTo]`. Existing source code using `Aster.Messaging.Persistence.EFCore` compiles without `using` changes, whereas precompiled `1.0.0-rc.1` binaries calling `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` must be recompiled against `1.0.0-rc.2`.

#### Before (`1.0.0-rc.1`)

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.1" />
  <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-rc.1" />
  <PackageReference Include="Aster.Messaging.Persistence.SqlServer" Version="1.0.0-rc.1" />
</ItemGroup>
```

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;

builder.Services.AddAsterOutboxDispatcher(options =>
{
    options.BatchSize = 50;
});
```

#### After (`1.0.0-rc.2`)

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.2" />
  <!-- Optional when Aster.Messaging.Persistence.EFCore is referenced (pulled transitively); required when not using EFCore -->
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.2" />
  <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-rc.2" />
  <PackageReference Include="Aster.Messaging.Persistence.SqlServer" Version="1.0.0-rc.2" />
</ItemGroup>
```

```csharp
// AddAsterOutboxDispatcher now lives in Aster.Messaging.Persistence
// (same Microsoft.Extensions.DependencyInjection namespace; OutboxDispatcherOptions keeps Aster.Messaging.Persistence.EntityFrameworkCore).
using Aster.Messaging.Persistence.EntityFrameworkCore;

builder.Services.AddAsterOutboxDispatcher(options =>
{
    options.BatchSize = 50;
});
```

### Kafka Producer Tuning Properties & Consumer `PartitionQueueCapacity` (`Aster.Messaging.Transport.Kafka`)

- **Producer tuning deny-list (`ClientProperties`):** To ensure each tuning option has a single validated source of truth, `KafkaTransport.ClientProperties` now rejects `linger.ms`, `queue.buffering.max.ms`, `batch.size`, `compression.type`, and `compression.codec` at startup (`MessagingConfigurationException`). Use the typed properties on `KafkaTransport` instead (`ProducerLinger`, `ProducerBatchSizeBytes`, and `ProducerCompression`).
- **Consumer bounded FIFO prefetch (`PartitionQueueCapacity`):** `PartitionWorker` replaces the old 1+1 buffer with a bounded per-partition FIFO queue (`KafkaTransport.PartitionQueueCapacity`, default `256`, valid range `1..65536`) using high/low-water pause/resume hysteresis (no normal-path `Seek`, direct thread-safe `Pause`/`Resume` without waiting on `PollTimeout`), while preserving strict per-partition sequential ordering, contiguous `StoreOffset`, epoch guards, and at-least-once delivery (`ITransportCapabilities.Prefetch` remains `false`). Plan managed consumer memory as `assignedPartitions × (PartitionQueueCapacity + 1) × averageMessageBytes` (worst case `× MaxMessageBytes`) and lower `PartitionQueueCapacity` (e.g., `16`–`64`) in memory-constrained environments with large payloads.

#### Before (`1.0.0-rc.1`)

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("localhost:9092");
    t.ClientProperties["linger.ms"] = "5";
    t.ClientProperties["batch.size"] = "65536";
    t.ClientProperties["compression.type"] = "lz4";
});
```

#### After (`1.0.0-rc.2`)

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("localhost:9092");
    t.ProducerLinger = TimeSpan.FromMilliseconds(5);
    t.ProducerBatchSizeBytes = 65_536;
    t.ProducerCompression = KafkaCompression.Lz4;
    t.PartitionQueueCapacity = 256;
});
```

### MongoDB Outbox Claim Index Upgrade (`ix_claim` → `ix_claim_v2`)

`Aster.Messaging.Persistence.MongoDb` replaces the initial `ix_claim` index (`{ status: 1, nextAttemptAtUtc: 1, createdAtUtc: 1 }`) with **`ix_claim_v2`** (`{ nextAttemptAtUtc: 1, createdAtUtc: 1, transportName: 1, _id: 1 }`, `partialFilterExpression: { status: { $lt: 2 } }`) to eliminate per-batch in-memory `SORT` operations while preserving server `$$NOW` index bounds:

- **Pre-create `ix_claim_v2` on large collections before rollout:** Even when `CreateIndexes = true`, `MongoMessagingStartupValidator` awaits the index build synchronously inside `StartAsync` (which can cause container liveness/startup probes to restart pods); deployments with `CreateIndexes = false` fail fast at startup (`3603`) if `ix_claim_v2` is missing:

  ```js
  db.<prefix>outbox.createIndex({nextAttemptAtUtc:1,createdAtUtc:1,transportName:1,_id:1},{name:"ix_claim_v2",partialFilterExpression:{status:{$lt:2}}})
  ```

- **Rollback-safe `ix_claim` retention:** `MongoMessagingStartupValidator` does **not** drop an existing legacy `ix_claim` index automatically; it accepts `ix_claim` and logs Warning `3608`. Keep `ix_claim` until confident no rollback to `1.0.0-rc.1` (with `CreateIndexes = false`) is required, and only then drop it manually with `db.<prefix>outbox.dropIndex("ix_claim")`.

### Batch Publishing Endpoint (`IBatchPublishEndpoint`)

`AddAsterMessaging` registers `IBatchPublishEndpoint` backed directly by the default runtime publish endpoint (`RuntimePublishEndpoint`, sharing singleton lifetime with the default `IPublishEndpoint`). Any custom decorator or replacement registered in DI in place of `IPublishEndpoint` does **not** apply to `IBatchPublishEndpoint`; batch publishing continues to use the default runtime endpoint unless you explicitly decorate `IBatchPublishEndpoint` as well.

### New Packages & EF Core Dialect Additions in `1.0.0-rc.2`

- **Redis Streams Transport (`Aster.Messaging.Transport.Redis`):** Clean-room adapter on `StackExchange.Redis` `3.4.35` with pipelined `PublishBatch`, PEL heartbeat (`XCLAIM 0 JUSTID`), `XAUTOCLAIM`, `noeviction` probe, and `:dlq` streams (see [Redis Streams Transport](transports-redis.md)).
- **PostgreSQL Persistence (`Aster.Messaging.Persistence.PostgreSql` & `AsterStoreDialect`):** Adds `AsterStoreDialect` (`SqlServer = 0`, `PostgreSql = 1`) on `AsterMessagingModelBuilderExtensions` (`ConfigureAster*Entities`), app-generated 16-byte `bytea` concurrency tokens in `EfCoreSagaStore`, `FOR UPDATE SKIP LOCKED` claims, `unnest` batch marking, and `Include Error Detail=false` enforcement (see [PostgreSQL Persistence](persistence-postgresql.md)).
- **MongoDB Persistence (`Aster.Messaging.Persistence.MongoDb`):** EF-free multi-document transaction Outbox, Inbox (`InsertFirst` / `CheckFirst` with `ReadConcern.Majority`), Saga store, and TTL index retention for Replica Sets and Sharded Clusters (see [MongoDB Persistence](persistence-mongodb.md)).
- **Legacy `Newtonsoft.Json` Serialization (`Aster.Messaging.Serialization.NewtonsoftJson`):** Optional `IMessageSerializer` adapter (`UseNewtonsoftJson`) preserving `DefaultContractResolver` (PascalCase), `[JsonProperty]`, and custom `JsonConverter`s without adding `Newtonsoft.Json` to `Aster.Messaging` core; enforces deny-all `$type` by default with `AllowListSerializationBinder`, `MaxDepth = 64`, and strict UTF-8 / trailing-content rejection (see [Newtonsoft.Json Serialization](serialization-newtonsoft.md)).

---

## Upgrading from `0.1.0-preview.1` to `1.0.0-rc.1`

Review the following breaking and behavioral changes when updating preview code to `1.0.0-rc.1`:

### Transport & Envelope Contracts

- **`ITransportCapabilities` additions:** Three members were added to `ITransportCapabilities`: `DelayedRedelivery`, `TemporaryEndpoints`, and `MessagingSystem`. Custom transport implementations must implement these properties (`Kafka` sets `DelayedRedelivery = false` and `TemporaryEndpoints = false`).
- **`TransportMessage` and `ReplyTo` / `InReplyTo`:** A new `TransportMessage(envelope, transportName, endpointName, deliveryCount, redeliveryCount)` constructor overload is available. `ReplyTo` and `InReplyTo` are carried on transport metadata and stripped from `Envelope.Headers`.
- **`ConsumeContext` virtual members:** `Delivery` and `Respond` were added as virtual members on `ConsumeContext`. Custom test doubles that inherit `ConsumeContext` can override them as needed.
- **Reserved headers enforced:** Supplying `aster-*`, `traceparent`, or `tracestate` keys in user `MessageOptions.Headers` is rejected rather than silently overwritten.
- **Default retry behavior unchanged:** Unless configured explicitly on an endpoint, `MaxAttempts` remains `1` and delayed redelivery `Intervals` remain empty (`[]`).

### `Aster.Mapping` Behavioral Changes

- **ASCII-only case folding:** Case-insensitive matching in `Aster.Mapping` (including constructor parameter and property matching) uses ASCII-only case folding rather than locale-sensitive culture casing. Audit any non-ASCII member names that relied on culture-aware matching.
- **First-declared enum alias order:** When mapping enums, duplicate numeric values resolve aliases in first-declared metadata order.
- **Generated mapping fingerprint `v2`:** Generated mappings use fingerprint `v2`. Rebuild projects that consume `Aster.Mapping.SourceGenerator` so stale `v1` generated types are regenerated against the updated fingerprint.

### Persistence & Saga Store Note

- **`Aster.Messaging.Persistence.EFCore` & `SqlServer`:** When upgrading from `0.1.0-preview.1` to `1.0.0-rc.1` or newer (which includes the `AddSagaStates` migration and `AddAsterSagaStore<TDbContext>`), run `AsterMessagingSchemaMigrator.MigrateAsync` (or generate and apply your EF Core schema migration) before starting consumers that persist saga state.
- **Validation Warning `3005`:** If you enable both a retrying EF Core execution strategy and ASTER endpoint retries (`MaxAttempts > 1`), `AsterPersistenceValidationHostedService` logs Warning `3005`. Align retry responsibility to one layer.

---

## Migrating from MediatR to `Aster.Mediator`

ASTER's mediator is a clean-room implementation inspired by standard request/notification mediator ergonomics, with explicit startup checks and zero whole-AppDomain scanning.

### Concept Mapping

| Common Mediator Pattern | ASTER Equivalent | Notes |
| --- | --- | --- |
| Request with response | `IRequest<TResponse>` | Implemented by query/command types |
| Request without response | `IRequest` (returns `Unit`) | `Aster.Mediator.Unit` replaces void/empty return |
| Dispatch sender interface | `ISender` | Send requests (`SendAsync`) and streams (`CreateStream`) |
| Notification publisher interface | `IPublisher` | Publish notifications (`PublishAsync`) |
| Combined dispatcher | `IMediator` | Combines `ISender` and `IPublisher` |
| Pipeline middleware | `IPipelineBehavior<TRequest, TResponse>` | Ordered execution around the handler |
| Publish dispatch strategy | `NotificationPublishStrategy` | Configures sequential vs. parallel notification delivery |
| Mediator DI options | `AsterMediatorOptions` | Configures assembly registration, lifetime, and publish strategy |

### Key Behavioral Differences

1. **Explicit assembly registration:** ASTER never scans all loaded `AppDomain` assemblies automatically. Register handler assemblies explicitly via `AsterMediatorOptions` (see [Mediator](mediator.md)).
2. **Duplicate handler rejection at startup:** Registering two handlers for the same `IRequest<TResponse>` fails eagerly at startup validation rather than silently picking first/last at runtime.
3. **Scoped/transient enforcement:** `MediatorLifetime` cannot be configured as `Singleton` (`MediatorLifetime != Singleton`) to avoid accidental captive-dependency bugs with scoped services such as `DbContext`.
4. **Async `ExecutionContext` isolation:** Parallel notification publishing preserves per-dispatch `ExecutionContext` isolation cleanly across awaited handlers.
5. **Optional source generator:** Add `Aster.Mediator.SourceGenerator` for compile-time dispatch registration and lower startup reflection overhead (see [Source Generators](source-generators.md)).

---

## Migrating from AutoMapper to `Aster.Mapping`

`Aster.Mapping` favors explicit, deterministic, startup-validated mappings over convention magic.

### Concept Mapping

| Common Object-Mapper Pattern | ASTER Equivalent | Notes |
| --- | --- | --- |
| Mapping profile / config | `MappingConfiguration` | Explicit registration container |
| Type pair registration | `CreateMap<TSource, TDestination>()` | Declares a valid map; validates member coverage eagerly |
| Custom member mapping | `.ForMember(..., opt => opt.MapFrom(...))` | Explicit source projection |
| Ignoring unmapped destination | `.ForMember(..., opt => opt.Ignore())` | Explicit opt-out required for unmapped destination members |
| Bidirectional registration | `.ReverseMap()` | Registers the inverse mapping where valid |
| Custom converter | `ITypeConverter<TSource, TDestination>` | Full type conversion hook |
| Runtime entry point | `IMapper` | Built via `configuration.BuildMapper()` |

### Key Behavioral Differences

1. **No convention flattening:** `Order.CustomerName` does not automatically bind from `Order.Customer.Name` by convention. Map nested properties explicitly with `.ForMember(..., opt => opt.MapFrom(...))`.
2. **Lossless numeric conversions only:** Implicit narrowing or lossy numeric conversions (such as `long` to `int` or `double` to `int`) are rejected unless explicitly mapped via `MapFrom` or an `ITypeConverter<,>`.
3. **Exact-name enum mapping:** Enum-to-enum mapping matches member names cleanly with ASCII-only case rules and deterministic first-declared metadata ordering for aliases.
4. **Eager startup validation:** `BuildMapper()` compiles and validates all registered maps at startup rather than failing on the first runtime call.
5. **Bounded recursion:** `MappingConfiguration.MaxDepth` defaults to `64` (configurable `1..1024`) with a cycle/stack depth guard to prevent unbounded recursion.
6. **Compile-time source generation:** Annotate types or configurations with `[GenerateMappings]` (package `Aster.Mapping.SourceGenerator`) to generate strongly typed inline mapping code at build time (see [Mapping](mapping.md) and [Source Generators](source-generators.md)).
