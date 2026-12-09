# Aster.Messaging.Persistence.SqlServer

SQL Server Entity Framework Core persistence provider for ASTER Messaging (`AddAsterSqlServerOutboxStore`, `AddAsterSqlServerMessagingSchema`, `AsterSqlServerMessagingSchemaMigrator`) offering atomic lease-based outbox claim, `IOutboxBatchStore` batched completion marking, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, SQL deadlock `1205` retries, and `messaging`-schema migrations. Delivery guarantees are at-least-once (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Persistence.EFCore
dotnet add package Aster.Messaging.Persistence.SqlServer
```

## Quick Start

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(sqlConnectionString));
services.AddAsterSqlServerMessagingSchema(sqlConnectionString);
services.AddAsterSqlServerOutboxStore(sqlConnectionString);
services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
services.AddAsterInbox<OrdersDbContext>(o => o.Consumers.Add(typeof(OrderCreatedConsumer)));
services.AddAsterOutboxDispatcher();

// Apply messaging schema migrations explicitly during deployment/startup:
await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(serviceProvider, cancellationToken);
```

## Documentation

- [Outbox, Inbox & Scheduling Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/outbox-inbox.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
