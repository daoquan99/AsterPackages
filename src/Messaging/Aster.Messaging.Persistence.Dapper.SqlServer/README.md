# Aster.Messaging.Persistence.Dapper.SqlServer

SQL Server Dapper persistence store for ASTER Messaging (`IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, `ISagaStore`, `IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, inbox middleware, and opt-in `IDapperMessagingSchemaInitializer`), with zero Entity Framework Core, PostgreSQL driver, or commercial Dapper Plus dependencies. Uses lease-based `UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK` claim ordering (`NextAttemptAtUtc, CreatedAtUtc, Sequence, Id`), streaming `SqlBulkCopy` batching at `>= BulkInsertThreshold` (`32`), savepoint-guarded atomic enqueue, conditional `OUTPUT 1 WHERE NOT EXISTS` inbox deduplication, `rowversion` saga optimistic concurrency, deadlock `1205` retries, and full schema interoperability with `Aster.Messaging.Persistence.SqlServer`. Delivery guarantees are **at-least-once** (not **exactly-once**).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Persistence --prerelease
dotnet add package Aster.Messaging.Persistence.Dapper.SqlServer --prerelease
```

## Quick Start

```csharp
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.Dapper;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterDapperSqlServer(sqlConnectionString, o =>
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

- See the *Dapper Persistence Guide* article in the ASTER documentation (`docs/site/articles/persistence-dapper.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
