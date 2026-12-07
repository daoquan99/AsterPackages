# Outbox, Inbox, Cleanup & Scheduling

`Aster.Messaging.Persistence.Abstractions`, `Aster.Messaging.Persistence.EFCore`, and `Aster.Messaging.Persistence.SqlServer` provide transactional outbox publishing, delayed outbox scheduling, transactional inbox deduplication, operational outbox administration, and background cleanup.

## Architecture: Single Shared `messaging` Schema

- Multiple module `DbContext` instances share one SQL Server database and one `messaging` schema (`OutboxMessages`, `OutboxDeliveries`, `InboxMessages`).
- Business `DbContext` models call `modelBuilder.ConfigureAsterOutboxEntities()` and `modelBuilder.ConfigureAsterInboxEntities()` (with `excludeFromMigrations: true` by default).
- Migrations for the `messaging` schema live exclusively in `AsterMessagingSchemaDbContext`, registered via `AddAsterSqlServerMessagingSchema(connectionString)` and executed explicitly via `AsterSqlServerMessagingSchemaMigrator.MigrateAsync(services)`. (On EF Core 8, run migrations from a single process at startup because EF 8 lacks a concurrent migration lock.)
- **Database target verification:** `SqlServerStoreSchemaValidator` normalizes local `DataSource` aliases (`tcp:`, `,1433`, `.`, `localhost`, `127.0.0.1`, `::1`, `(local)`) without network I/O, and if strings still differ probes both the module `DbContext` and store connections via `SERVERPROPERTY('ServerName')` and `DB_NAME()` (10 s timeout, fail-closed, never leaking server or database names in exceptions).

## Transactional Outbox & `NotBefore` Scheduling

```csharp
services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
services.AddAsterSqlServerOutboxStore(sqlConnectionString);
services.AddAsterOutboxDispatcher(o =>
{
    o.BatchSize = 50;
    o.LeaseDuration = TimeSpan.FromSeconds(30); // strictly > 2 * PublishTimeout
    o.PublishTimeout = TimeSpan.FromSeconds(10);
    o.MaxAttempts = 10;
    o.StatisticsInterval = TimeSpan.FromSeconds(30); // TimeSpan.Zero disables; >= 5s
});
```

Enqueue messages inside the same `DbContext` transaction as your business entities using `IOutboxPublisher<TDbContext>`:

```csharp
await outbox.EnqueueAsync(
    ordersDb,
    new OrderReminder(orderId),
    new OutboxPublishOptions
    {
        SendTo = "orders.reminders",
        NotBefore = timeProvider.GetUtcNow().AddHours(2), // up to 365 days in the future
    },
    ct);

await ordersDb.SaveChangesAsync(ct);
```

- **Scheduling (`NotBefore`):** Future timestamps are converted to UTC and written to `OutboxDelivery.NextAttemptAtUtc` using the application `TimeProvider`; values `<= now` enqueue for immediate claim using `SYSUTCDATETIME()`. Values further than 365 days in the future throw `ArgumentOutOfRangeException`. Clock skew between application nodes and SQL Server affects scheduled delivery timing.
- **Batch enqueue (`IOutboxBatchPublisher<TDbContext>`):** Registered by `AddAsterOutbox<TDbContext>` with the same `Scoped` instance as `IOutboxPublisher<TDbContext>`. `EnqueueBatchAsync` validates `1..1000` messages (all-or-nothing before staging any entity) and stages them via `AddRange` without calling `SaveChangesAsync()`. Intra-batch ordering is preserved only within a single claim on stores with deterministic tie-breaking.
- **Dispatcher invariants:** Requires `Capabilities.PublisherConfirms == true` on **every** transport in the topology (fails closed at startup). Multi-transport unavailability backoff (`1 s -> 30 s`) applies across the dispatcher instance. `StatisticsInterval` periodically refreshes an in-memory `OutboxStatistics` snapshot for telemetry gauges and health checks without blocking health probes on table scans.
- **Dispatcher diagnostics & concurrency (`EventId 3060`–`3068`):** Enabling `MaxPublishConcurrency > 1` logs Info `3060` (and requires `IOutboxBatchStore`, falling back with Warning `3063` otherwise). `MarkPublishedBatch` errors/lease losses log Warning `3061`/`3062`, result-count mismatches log Warning `3064`, `LogLevel.Debug` emits zero-payload pass timing diagnostics (`EventId 3065`), single/batch retries returning not-found after an earlier timed-out or interrupted attempt — or after any failed attempt on a multi-chunk (`> 500`-item) batch store call — log Info `3066`/`3067` (`mark_outcome_unknown`), and isolated deferred failure flush exceptions (`Reschedule` / `MarkDeadLettered` during native-batch or key-lane completion) log Warning `3068` (`completion_failed`); on sequential (`MaxPublishConcurrency = 1`) and pre-publish validation paths, `Reschedule`/`MarkDeadLettered` exceptions emit `outcome = "completion_failed"` with `error.type`, leave the failed delivery leased until expiry, release unstarted remainder, and propagate for `EventId 2007` backoff. For native-batch transports, `PublishTimeout` governs the full chunk (up to `min(BatchSize, 1000)` items), so configure `(BatchSize * averagePayloadBytes) / availableBandwidth < PublishTimeout`.
- **Per-store `IOutboxBatchStore.MarkPublishedBatch` chunk commits:** All four shipped batch stores (`SqlServerOutboxStore`, `PostgreSqlOutboxStore`, `DapperOutboxStore` for SQL Server/PostgreSQL, and `MongoOutboxStore`) accept up to `5,000` refs and commit in `500`-delivery chunks without a cross-chunk transaction (`MongoOutboxStore` additionally issues one non-transactional `UpdateManyAsync` per `(chunk, leaseToken)` group; `OutboxDispatcher` flushes every `100` confirmed items in normal passes). Consequently, a mid-call failure on a `> 500`-item call can leave earlier chunks permanently marked `Published`, so `OutboxDispatcher` treats any retry after a failed multi-chunk (`> 500`) call as potentially partially committed (`mark_outcome_unknown` / `EventId 3067`).

## Outbox Admin (`IOutboxAdmin`)

`AddAsterSqlServerOutboxStore` registers `IOutboxAdmin`:

- `GetStatistics(ct)`: single non-scanning index-seek query returning `(Pending, Leased, DeadLettered, OldestPendingAge)`.
- `GetDeadLettered(maxCount, ct)`: returns `1..1000` dead-lettered deliveries ordered oldest-first (`OutboxDeadLetteredDelivery`).
- `Replay(deliveryIds, ct)`: resets up to 1000 `DeadLettered` (`Status = 3`) deliveries back to `Pending` (`Status = 0`, `AttemptCount = 0`, `NextAttemptAtUtc = SYSUTCDATETIME()`), ignoring non-dead-lettered rows.
- `CancelScheduled(messageId, ct)`: deletes the `OutboxMessages` row (cascading deliveries) in a single atomic statement **only if all deliveries for that `MessageId` are still `Pending` (`Status = 0`)** using `UPDLOCK, HOLDLOCK`. Returns `false` if any delivery is already leased, published, or dead-lettered.
- `SqlServerOutboxStore` executes `Claim`, `Replay`, `CancelScheduled`, and cleanup deletes inside `ExecuteWithDeadlockRetry` (up to 3 retries on SQL error `1205` with `50/100/200 ms ± 50%` jitter).

## Transactional Inbox (`AddAsterInbox<TDbContext>`)

- Runs as an `Innermost` consume middleware wrapping the consumer inside a `DbContext` transaction that inserts into `InboxMessages` (`ProcessedAtUtc` stamped from `TimeProvider`).
- Calls `ChangeTracker.Clear()` on the scoped `DbContext` at the start of every execution-strategy attempt and on duplicate suppression—entities tracked by outer middleware sharing the same `DbContext` scope are detached.
- **Retrying EF execution strategy warning (EventId `3005`):** When `db.Database.CreateExecutionStrategy().RetriesOnFailure == true` and an endpoint also sets `MaxAttempts > 1`, `AsterPersistenceValidationHostedService` logs Warning `3005` noting that effective attempts equal `MaxAttempts × (1 + provider retries)`.

## Background Cleanup (`AddAsterMessagingCleanup`)

`AddAsterMessagingCleanup` registers `MessagingCleanupService`, which is **disabled by default (`Enabled = false`)**:

```csharp
services.AddAsterMessagingCleanup(o =>
{
    o.Enabled = true;
    o.Interval = TimeSpan.FromMinutes(5);                 // 10s..1d
    o.PublishedOutboxRetention = TimeSpan.FromDays(7);    // >= 1h
    o.ProcessedInboxRetention = TimeSpan.FromDays(7);     // >= 1h
    o.ReplayHorizon = TimeSpan.FromDays(3);               // >= 0
    o.CompletedSagaRetention = null;                      // null disables saga deletion
    o.BatchSize = 500;                                    // 1..5000
    o.MaxBatchesPerRun = 20;                              // 1..1000
});
```

- Deletes only expired `Published` outbox messages (`Status = 2` with no remaining unpublished deliveries) and old `InboxMessages`—**never** `Pending`, `Leased`, or `DeadLettered` rows.
- Emits Warning `3201` at startup if `ProcessedInboxRetention < max(2 × max_endpoint_redelivery_sum, ReplayHorizon)`.
- If SQL deadlock retries exhaust (`EventId 3202`), the sweep logs a warning and defers remaining work for that kind to the next interval.
- Emits metric `aster.messaging.cleanup.deleted` with `kind = outbox|inbox|saga`.
