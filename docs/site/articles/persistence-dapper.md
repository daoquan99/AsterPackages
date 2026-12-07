# Dapper Persistence (`Aster.Messaging.Persistence.Dapper*`)

The `Aster.Messaging.Persistence.Dapper*` packages (`Aster.Messaging.Persistence.Dapper`, `Aster.Messaging.Persistence.Dapper.SqlServer`, and `Aster.Messaging.Persistence.Dapper.PostgreSql`), paired with `Aster.Messaging.Persistence`, provide EF Core-free transactional outbox storage, batched publishing and completion marking, delayed scheduling (`NotBefore`), consumer inbox deduplication (`IDapperConsumeSession`), optimistic-concurrency saga storage (`ISagaStore`), retention cleanup, and opt-in schema initialization for SQL Server and PostgreSQL. Delivery guarantees remain **at-least-once**; ASTER does not support **exactly-once** delivery.

## Package Setup

Install only the provider package matching your database engine alongside `Aster.Messaging` and `Aster.Messaging.Persistence`:

```xml
<!-- SQL Server (zero EF Core, zero Npgsql) -->
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence.Dapper.SqlServer" Version="1.0.0-rc.4" />
</ItemGroup>

<!-- PostgreSQL (zero EF Core, zero SqlClient) -->
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Persistence.Dapper.PostgreSql" Version="1.0.0-rc.4" />
</ItemGroup>
```

- Targets `net8.0`, `net10.0` (recommended LTS), and `net11.0`, built on `Dapper` `2.1.100` (`Apache-2.0`).
- **No commercial Dapper Plus (`Z.Dapper.Plus`) dependency:** Batch enqueue uses native ADO.NET streaming (`SqlBulkCopy` on SQL Server and `NpgsqlBinaryImporter` `COPY ... (FORMAT BINARY)` on PostgreSQL) at or above `BulkInsertThreshold` (`32`), and chunked multi-row parameterized `INSERT` below that threshold or when `NotBefore` values are mixed.
- **Public API boundary:** Public interfaces expose only `System.Data.Common.DbConnection` and `System.Data.Common.DbTransaction` (no Dapper, `SqlClient`, or `Npgsql` types leak onto public contracts).

## Schema & EF Core Interoperability

Both Dapper providers share the exact same table schemas, column types, unique constraints, `OutboxDeliveries.Sequence` identity column, and filtered/partial indexes used by `Aster.Messaging.Persistence.SqlServer` and `Aster.Messaging.Persistence.PostgreSql`:

- **`OutboxMessages`**, **`OutboxDeliveries`**, **`InboxMessages`**, **`SagaStates`**.
- **Existing EF Core databases:** Databases migrated by EF Core migrations work directly with Dapper stores (no separate `__AsterDapperSchemaVersions` table is required by startup validation).
- **Opt-in Dapper DDL initializer:** When you do not use EF Core migrations, invoke `IDapperMessagingSchemaInitializer.EnsureSchemaAsync` explicitly from a deployment tool or migration step; startup never executes DDL automatically:

```csharp
using Aster.Messaging.Persistence.Dapper;

await using var sp = services.BuildServiceProvider();
await sp.GetRequiredService<IDapperMessagingSchemaInitializer>()
    .EnsureSchemaAsync(cancellationToken);
```

## Registration & Configuration

Register a single Dapper provider (`AddAsterDapperSqlServer` or `AddAsterDapperPostgreSql`), configure optional inbox/saga/cleanup features, and add `AddAsterOutboxDispatcher`:

```csharp
services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t => { /* ... */ });
    m.AddConsumer<OrderCreatedConsumer>();
    m.ConfigureEndpoint<OrderCreatedConsumer>(ep =>
    {
        ep.Name = "orders-processor";
        ep.Transport = "rabbit";
    });
});

// Or use AddAsterDapperPostgreSql(postgresConnectionString, ...)
services.AddAsterDapperSqlServer(connectionString, o =>
{
    o.Schema = "messaging";              // Default; validated per provider identifier rules
    o.DefaultTransport = "rabbit";
    o.BulkInsertThreshold = 32;          // SqlBulkCopy / COPY BINARY threshold for homogeneous batches
    o.CommandTimeout = TimeSpan.FromSeconds(30);
    o.ValidateSchemaOnStartup = true;
});

services.AddAsterDapperInbox(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst; // or CheckFirst
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});

services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
services.AddAsterDapperMessagingCleanup(o => o.Enabled = true);
services.AddAsterOutboxDispatcher(o =>
{
    o.BatchSize = 100;
    o.MaxPublishConcurrency = 16;
});
```

- **Custom connections (`ConnectionFactory`):** Instead of a static `ConnectionString`, you can configure `o.ConnectionFactory` (for example returning managed-identity Azure SQL or Npgsql data-source connections). For PostgreSQL store connections supplied by connection string, `Include Error Detail=false` and `Enlist=false` are enforced (Warning `3704` if not set explicitly).

## Atomic Outbox Enqueue & Inbox Session (`IDapperConsumeSession`)

All `IDapperOutboxPublisher.EnqueueAsync` and `IDapperOutboxBatchPublisher.EnqueueBatchAsync` calls require an active open `DbConnection` + `DbTransaction` matching the registered provider — either passed explicitly as `(connection, transaction)`, inferred from `(transaction)`, or resolved implicitly from an active scoped `IDapperConsumeSession` inside an inbox consumer:

```csharp
await using var conn = new SqlConnection(connectionString);
await conn.OpenAsync(ct);
await using var tx = await conn.BeginTransactionAsync(ct);

await conn.ExecuteAsync(
    "INSERT INTO [orders].[Orders] ([Id], [Total]) VALUES (@Id, @Total);",
    new { Id = orderId, Total = 99.50m },
    tx);

// Atomic with the business SQL insert above:
await outboxPublisher.EnqueueAsync(conn, tx, new OrderPlacedEvent(orderId), cancellationToken: ct);
await tx.CommitAsync(ct);
```

Inside a consumer protected by `AddAsterDapperInbox`:

- `DapperInboxConsumeMiddleware` checks `ExistsInboxAsync` non-transactionally when `DuplicateCheck == CheckFirst`, then opens a transaction, executes the conditional duplicate-safe inbox insert (`OUTPUT 1 ... WHERE NOT EXISTS` + `2627`/`2601` fallback on SQL Server; `ON CONFLICT DO NOTHING RETURNING 1` + `23505` fallback on PostgreSQL), sets `IDapperConsumeSession` (`IsActive == true`, `Connection`, `Transaction`), invokes the consumer at most once, and commits.
- Inject `IDapperConsumeSession` into handlers to enlist business SQL, `IDapperOutboxPublisher` / `IDapperOutboxBatchPublisher` calls (even without passing `(conn, tx)` manually), and `DapperSagaStore` updates in the exact same transaction.

## Provider Implementations & Intra-Batch Ordering

| Feature | SQL Server (`Aster.Messaging.Persistence.Dapper.SqlServer`) | PostgreSQL (`Aster.Messaging.Persistence.Dapper.PostgreSql`) |
|---|---|---|
| **Delivery Claim** | `WITH (INDEX(IX_OutboxDeliveries_Claim), UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK)` returning `(NextAttemptAtUtc, CreatedAtUtc, Sequence, Id)` order | `FOR UPDATE OF d SKIP LOCKED` with server `now()` lease expiration and `(NextAttemptAtUtc, CreatedAtUtc, Sequence, Id)` order |
| **Mark Published Batch** | Bucketed updates (`<= 500` IDs/tokens per auto-committed chunk; `> 500` opens a separate connection per 500-row chunk) | Chunked `unnest(@ids, @tokens)` (`<= 500` deliveries per auto-committed chunk; `> 500` opens a separate connection per 500-row chunk) |
| **Bulk Enqueue (`>= 32`)** | Streaming zero-`DataTable` `SqlBulkCopy` + `ColumnOrderHints("Id", Ascending)` | Dual `NpgsqlBinaryImporter` (`COPY ... (FORMAT BINARY)`) |
| **Batch ID Ordering** | `SqlGuid`-monotonic RFC 9562 v8 IDs (`bytes[10..15]` Unix ms, `bytes[8..9]` variant + `14`-bit atomic sub-counter, `60` random bits) matching SQL Server `uniqueidentifier` comparison order | Monotonic RFC 9562 UUIDv7 batch IDs (`bytes[6..8]` & `bytes[10..11]` sub-ordinal) |
| **Saga Concurrency** | SQL `rowversion` checked via `DATALENGTH(@expectedVersion) = 8` (`@@ROWCOUNT = 0`) | 16-byte generated `bytea` rotated atomically on `Insert`/`Update` |
| **Transient Retries** | SQL Server `1205` (deadlock), `50/100/200 ms ±50%` jitter | PostgreSQL `40P01` (deadlock) and `40001` (serialization), `50/100/200 ms ±50%` jitter |

## Diagnostics (`EventId 3701–3717`)

Connection strings, credentials, payloads, tenant identifiers, and raw database exceptions are never logged:

- **`3701` (Critical):** `StartupValidationFailed` — missing outbox/inbox/saga tables or missing `OutboxDeliveries.Sequence` column.
- **`3702` (Information):** `StartupValidationSucceeded`.
- **`3703` (Information):** `SchemaInitialized`.
- **`3704` (Warning):** `PostgreSqlErrorDetailForcedOff` — user connection string omitted explicit `Include Error Detail=false`.
- **`3705` (Information):** `InboxDuplicateSkipped`.
- **`3706` (Warning):** `TransientConflictRetried` (`1205` / `40P01` / `40001`).
- **`3707` (Error):** `TransientConflictExhausted`.
- **`3708` (Warning):** `BulkInsertFallback`.
- **`3709` (Debug):** `BulkInsertCompleted`.
- **`3710` (Information):** `CleanupStarted`.
- **`3711` (Debug):** `CleanupSweepCompleted`.
- **`3712` (Warning):** `CleanupDeferredDeadlock`.
- **`3713` (Error):** `CleanupFailed`.
- **`3714` (Information):** `CleanupDisabled`.
- **`3715` (Debug):** `StartupValidationSkipped`.
- **`3716` (Warning):** `InboxRetentionBelowHorizon` (`ProcessedInboxRetention < ReplayHorizon`).
- **`3717` (Warning):** `SagaStoreWithoutInbox`.
