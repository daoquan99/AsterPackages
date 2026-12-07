# Aster.Messaging.Persistence.SqlServer

SQL Server Entity Framework Core persistence provider for ASTER Messaging (`AddAsterSqlServerOutboxStore`, `AddAsterSqlServerMessagingSchema`, `AsterSqlServerMessagingSchemaMigrator`) offering atomic lease-based outbox claim, `IOutboxBatchStore` batched completion marking, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, SQL deadlock `1205` retries, and `messaging`-schema migrations. Delivery guarantees are at-least-once (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Persistence.EFCore --prerelease
dotnet add package Aster.Messaging.Persistence.SqlServer --prerelease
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

- See the *Outbox, Inbox & Scheduling Guide* article in the ASTER documentation (`docs/site/articles/outbox-inbox.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
