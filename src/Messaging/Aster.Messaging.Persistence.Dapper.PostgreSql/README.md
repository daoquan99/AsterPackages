# Aster.Messaging.Persistence.Dapper.PostgreSql

PostgreSQL Dapper persistence store for ASTER Messaging (`IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, `ISagaStore`, `IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, inbox middleware, and opt-in `IDapperMessagingSchemaInitializer`), with zero Entity Framework Core, SQL Server driver, or commercial Dapper Plus dependencies. Enforces `Include Error Detail=false` and `Enlist=false` on store connection strings, uses `FOR UPDATE OF d SKIP LOCKED` claim ordering (`NextAttemptAtUtc, CreatedAtUtc, Sequence, Id`), chunked `unnest` completion marking, `NpgsqlBinaryImporter` (`COPY ... (FORMAT BINARY)`) batch enqueue at `>= BulkInsertThreshold` (`32`), `ON CONFLICT DO NOTHING RETURNING 1` inbox deduplication, 16-byte `bytea` saga optimistic concurrency, `40P01`/`40001` retries, and full schema interoperability with `Aster.Messaging.Persistence.PostgreSql`. Delivery guarantees are **at-least-once** (not **exactly-once**).

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Persistence
dotnet add package Aster.Messaging.Persistence.Dapper.PostgreSql
```

## Quick Start

```csharp
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.Dapper;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterDapperPostgreSql(postgresConnectionString, o =>
{
    o.DefaultTransport = "rabbit";
    o.BulkInsertThreshold = 32;
});
services.AddAsterDapperInbox(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst;
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});
services.AddAsterOutboxDispatcher(o => o.BatchSize = 100);

// Optional opt-in DDL initializer when not using EF Core migrations:
// await sp.GetRequiredService<IDapperMessagingSchemaInitializer>().EnsureSchemaAsync(ct);
```

## Documentation

- [Dapper Persistence Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/persistence-dapper.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
