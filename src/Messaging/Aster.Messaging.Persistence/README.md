# Aster.Messaging.Persistence

Provider-neutral background outbox dispatcher (`OutboxDispatcher`, `OutboxDispatcherOptions`, `AddAsterOutboxDispatcher`) for ASTER Messaging with zero Entity Framework Core dependency. Supports lease-based batch claiming, native-batch transport chunking, sequential `PartitionKey` lane ordering, `PublishConfirms` fail-closed startup checks, and BCL telemetry/metrics across SQL Server, PostgreSQL, Dapper, MongoDB, or custom `IOutboxStore` implementations.

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Persistence --prerelease
```

## Quick Start

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterOutboxDispatcher(options =>
{
    options.BatchSize = 50;
    options.MaxPublishConcurrency = 16;
    options.LeaseDuration = TimeSpan.FromSeconds(30); // strictly > 2 * PublishTimeout
    options.PublishTimeout = TimeSpan.FromSeconds(10);
});
```

## Documentation

- [Outbox, Inbox & Scheduling Guide](../../../docs/site/articles/outbox-inbox.md)
- [Dapper Persistence Guide](../../../docs/site/articles/persistence-dapper.md)
- [MongoDB Persistence Guide](../../../docs/site/articles/persistence-mongodb.md)
