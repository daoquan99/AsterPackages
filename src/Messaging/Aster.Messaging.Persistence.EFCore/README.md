# Aster.Messaging.Persistence.EFCore

Entity Framework Core integration for ASTER Messaging providing transactional outbox publishing (`IOutboxPublisher<TDbContext>`, `IOutboxBatchPublisher<TDbContext>`), `NotBefore` delayed scheduling, transactional inbox deduplication (`AddAsterInbox<TDbContext>`), saga persistence (`AddAsterSagaStore<TDbContext>`), background cleanup (`AddAsterMessagingCleanup`), and shared entity mapping across multiple module `DbContext` instances (`AsterStoreDialect`). Delivery guarantees are at-least-once (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Persistence.EFCore --prerelease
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

- See the *Outbox, Inbox & Scheduling Guide* article in the ASTER documentation (`docs/site/articles/outbox-inbox.md`).
- See the *PostgreSQL Persistence Guide* article in the ASTER documentation (`docs/site/articles/persistence-postgresql.md`).
