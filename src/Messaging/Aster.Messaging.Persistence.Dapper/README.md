# Aster.Messaging.Persistence.Dapper

Shared Dapper persistence primitives for ASTER Messaging (`IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, `IDapperMessagingSchemaInitializer`, `AddAsterDapperInbox`, `AddAsterDapperSagaStore`, and `AddAsterDapperMessagingCleanup`), built on `Dapper` (`2.1.100`, `Apache-2.0`) with zero Entity Framework Core or commercial Dapper Plus dependencies. Public contracts expose only `System.Data.Common.DbConnection` and `System.Data.Common.DbTransaction`. Delivery guarantees are **at-least-once** (not **exactly-once**).

## Installation

Install one database provider package (`Aster.Messaging.Persistence.Dapper.SqlServer` or `Aster.Messaging.Persistence.Dapper.PostgreSql`, which pull `Aster.Messaging.Persistence.Dapper` transitively) alongside `Aster.Messaging` and `Aster.Messaging.Persistence`:

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Persistence --prerelease
# Choose one database provider (pulls Aster.Messaging.Persistence.Dapper transitively):
dotnet add package Aster.Messaging.Persistence.Dapper.SqlServer --prerelease
# or: dotnet add package Aster.Messaging.Persistence.Dapper.PostgreSql --prerelease
```

## Quick Start

```csharp
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.Dapper;
using Microsoft.Extensions.DependencyInjection;

// Register a single Dapper provider (or AddAsterDapperPostgreSql(postgresConnectionString, ...)):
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
services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
services.AddAsterDapperMessagingCleanup(o => o.Enabled = true);
services.AddAsterOutboxDispatcher(o => o.BatchSize = 100);
```

## Documentation

- [Dapper Persistence Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/persistence-dapper.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)
