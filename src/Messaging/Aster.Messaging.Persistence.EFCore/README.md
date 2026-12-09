# Aster.Messaging.Persistence.EFCore

Entity Framework Core integration for ASTER Messaging providing transactional outbox publishing (`IOutboxPublisher<TDbContext>`, `IOutboxBatchPublisher<TDbContext>`), `NotBefore` delayed scheduling, transactional inbox deduplication (`AddAsterInbox<TDbContext>`), saga persistence (`AddAsterSagaStore<TDbContext>`), background cleanup (`AddAsterMessagingCleanup`), and shared entity mapping across multiple module `DbContext` instances (`AsterStoreDialect`). Delivery guarantees are at-least-once (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Persistence.EFCore
```

## Quick Start

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureAsterOutboxEntities();
        modelBuilder.ConfigureAsterInboxEntities();
    }
}

services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
services.AddAsterInbox<OrdersDbContext>(o => o.Consumers.Add(typeof(OrderCreatedConsumer)));
services.AddAsterOutboxDispatcher();
```

## Documentation

- [Outbox, Inbox & Scheduling Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/outbox-inbox.md)
- [PostgreSQL Persistence Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/persistence-postgresql.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
