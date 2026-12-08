# PostgreSQL Persistence (`Aster.Messaging.Persistence.PostgreSql`)

`Aster.Messaging.Persistence.PostgreSql`, paired with `Aster.Messaging.Persistence.EFCore` and `Aster.Messaging.Persistence`, provides PostgreSQL transactional outbox storage, batched publication marking, delayed scheduling (`NotBefore`), inbox deduplication, saga concurrency state, operational admin APIs (`IOutboxAdmin`), and background retention cleanup. Delivery guarantees remain **at-least-once**; ASTER does not claim exactly-once delivery.

## Package Setup

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence.PostgreSql" Version="1.0.0-rc.5" />
  <PackageReference Include="Npgsql.EntityFrameworkCore.PostgreSQL" Version="10.0.4" />
</ItemGroup>
```

Match `Npgsql.EntityFrameworkCore.PostgreSQL` to your target framework (`8.0.11` for `net8.0`, `10.0.4` for `net10.0`, `11.0.0` for `net11.0`).

## Configuring `DbContext` with `AsterStoreDialect.PostgreSql`

Business `DbContext` models must opt into the PostgreSQL dialect explicitly using `AsterStoreDialect.PostgreSql` (with `excludeFromMigrations: true` by default):

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql);
        modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql);
        modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql);
    }
}
```

### Schema & Dialect Details

- **Column mapping:** `uuid`, `varchar(n)` / `text`, `smallint` (with EF Core `OutboxDeliveryStatus` conversion), `integer`, `timestamptz` (SQL default `now()`), and partial indexes (`IX_OutboxDeliveries_Claim` with `"Status" < 2`, `IX_SagaStates_Completed` with `"CompletedAtUtc" IS NOT NULL`).
- **Saga optimistic concurrency:** PostgreSQL has no auto-incrementing `rowversion` type, so `SagaStates.Version` maps to `bytea` (`IsConcurrencyToken().ValueGeneratedNever()`). `EfCoreSagaStore` generates a fresh 16-byte token on every `Insert` and `Update` while keeping `OriginalValue` intact for EF Core concurrency checks.
- **Identifier limit:** Schema names must satisfy PostgreSQL's **63 UTF-8 byte** limit and match `\A[A-Za-z_][A-Za-z0-9_]{0,62}\z`; violations fail fast with `ArgumentException`.

## Migrations (`AsterPostgreSqlMessagingSchemaMigrator`)

Migrations live in `AsterPostgreSqlMessagingSchemaDbContext` (`Aster.Messaging.Persistence.PostgreSql`) and store history in `"<schema>"."__EFMigrationsHistory"`. ASTER never applies migrations automatically at startup:

```csharp
services.AddAsterPostgreSqlMessagingSchema(connectionString);
await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(serviceProvider, cancellationToken);
```

## Runtime Registration & Concurrency

```csharp
services.AddDbContext<OrdersDbContext>(o => o.UseNpgsql(postgresConnectionString));
services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
services.AddAsterInbox<OrdersDbContext>(o => o.Consumers.Add(typeof(OrderCreatedConsumer)));
services.AddAsterSagaStore<OrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
services.AddAsterPostgreSqlOutboxStore(postgresConnectionString);
services.AddAsterOutboxDispatcher();
```

- **Claim & batch mark:** `PostgreSqlOutboxStore.Claim` selects and leases due rows in a single round-trip via `FOR UPDATE OF d SKIP LOCKED` with per-row `gen_random_uuid()` lease tokens. `IOutboxBatchStore.MarkPublishedBatch` updates chunks of up to 500 deliveries using `unnest(@ids, @tokens)`, committing each chunk on its own connection without a cross-chunk transaction (so calls `> 500` deliveries may partially commit earlier chunks if a later chunk fails).
- **Cleanup & cancellation:** Cleanup stores delete published outbox messages, processed inbox entries, and completed sagas via `FOR UPDATE SKIP LOCKED` CTEs. `CancelScheduled` locks the parent message and child deliveries with `FOR UPDATE` so messages are deleted only when every delivery remains `Pending`.
- **Transient conflicts (`40P01` / `40001`):** Write and claim operations retry PostgreSQL deadlock (`40P01`) and serialization failure (`40001`) errors up to 3 times (`50/100/200 ms ± 50%` jitter), logging Warning `3503`, and fail with `MessagingException` when retries are exhausted.
- **Connection pool sizing:** Set Npgsql `Max Pool Size >= MaxPublishConcurrency + 4` alongside normal application query headroom.

## Security & Startup Diagnostics (`3501`–`3504`)

`AddAsterPostgreSqlOutboxStore` forces `Include Error Detail=false` and `Enlist=false` on the store connection string and never logs hostnames, credentials, connection strings, payloads, or `PostgresException.Detail`.

- **`3501` (Error):** Last migration of `AsterPostgreSqlMessagingSchemaDbContext` is not applied; host startup fails with `MessagingConfigurationException` prompting `AsterPostgreSqlMessagingSchemaMigrator`.
- **`3502` (Error):** Outbox `DbContext` provider or PostgreSQL target does not match the store connection (normalized check + 10-second live probe of `current_database()`, database OID, and `pg_postmaster_start_time()`, fail-closed).
- **`3503` (Warning):** Transient PostgreSQL conflict retry (`40P01` / `40001`) with SQLSTATE and attempt count.
- **`3504` (Warning):** Logged when the store input sets `Include Error Detail=true` or an Npgsql module `DbContext` does not explicitly specify `Include Error Detail=false`.
