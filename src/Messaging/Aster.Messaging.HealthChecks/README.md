# Aster.Messaging.HealthChecks

ASP.NET Core / `Microsoft.Extensions.Diagnostics.HealthChecks` readiness health checks (`AddAsterMessaging` and `AddAsterOutbox`) for ASTER Messaging transports (`ITransportHealthProbe` via `IMessageBusState`) and transactional outbox backlog/dead-letter monitoring (`IOutboxAdmin` or cached `OutboxDispatcher` snapshots).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.HealthChecks --prerelease
```

## Quick Start

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

services.AddHealthChecks()
    .AddAsterMessaging(
        name: "aster-messaging",
        failureStatus: HealthStatus.Unhealthy,
        tags: ["ready"])
    .AddAsterOutbox(
        options =>
        {
            options.DegradedPendingThreshold = 10_000;
            options.DegradedOldestPendingAge = TimeSpan.FromMinutes(5);
            options.UnhealthyDeadLetteredThreshold = long.MaxValue;
            options.QueryTimeout = TimeSpan.FromSeconds(5);
        },
        name: "aster-outbox",
        tags: ["ready"]);
```

## Documentation

- [Health Checks Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/health-checks.md)
- [Observability Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/observability.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)
