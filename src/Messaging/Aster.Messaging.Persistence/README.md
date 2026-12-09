# Aster.Messaging.Persistence

Provider-neutral background outbox dispatcher (configured via `OutboxDispatcherOptions`, `AddAsterOutboxDispatcher`) for ASTER Messaging with zero Entity Framework Core dependency. Supports lease-based batch claiming, native-batch transport chunking, sequential `PartitionKey` lane ordering, `PublishConfirms` fail-closed startup checks, and BCL telemetry/metrics across SQL Server, PostgreSQL, Dapper, MongoDB, or custom `IOutboxStore` implementations.

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Persistence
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

- [Outbox, Inbox & Scheduling Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/outbox-inbox.md)
- [Dapper Persistence Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/persistence-dapper.md)
- [MongoDB Persistence Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/persistence-mongodb.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
