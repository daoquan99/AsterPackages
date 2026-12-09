# Aster.Messaging.Persistence.PostgreSql

PostgreSQL Entity Framework Core persistence provider for ASTER Messaging (`AddAsterPostgreSqlOutboxStore`, `AddAsterPostgreSqlMessagingSchema`, `AsterPostgreSqlMessagingSchemaMigrator`) implementing `FOR UPDATE SKIP LOCKED` atomic claim, `unnest` batch completion marking (`IOutboxBatchStore`), `bytea` saga optimistic concurrency, `40P01`/`40001` conflict retries, `Include Error Detail=false` and `Enlist=false` enforcement, and `messaging`-schema migrations. Delivery guarantees are at-least-once (not exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Persistence.EFCore
dotnet add package Aster.Messaging.Persistence.PostgreSql
```

## Quick Start

Configure the PostgreSQL dialect on your `DbContext`:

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

Register the store, outbox/inbox, dispatcher, and apply migrations:

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

services.AddDbContext<OrdersDbContext>(o => o.UseNpgsql(postgresConnectionString));
services.AddAsterPostgreSqlMessagingSchema(postgresConnectionString);
services.AddAsterPostgreSqlOutboxStore(postgresConnectionString);
services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
services.AddAsterInbox<OrdersDbContext>(o => o.Consumers.Add(typeof(OrderCreatedConsumer)));
services.AddAsterOutboxDispatcher();

// Apply messaging schema migrations explicitly during deployment/startup:
await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(serviceProvider, cancellationToken);
```

## Documentation

- [PostgreSQL Persistence Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/persistence-postgresql.md)
- [Outbox, Inbox & Scheduling Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/outbox-inbox.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
