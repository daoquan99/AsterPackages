# Aster.Messaging.OpenTelemetry

OpenTelemetry instrumentation registration helpers (`AddAsterMessagingInstrumentation()`) for `TracerProviderBuilder` and `MeterProviderBuilder` that subscribe to ASTER Messaging's BCL `ActivitySource` and `Meter` (`AsterTelemetry.MessagingSourceName` and `AsterTelemetry.PersistenceSourceName`) with bounded metric cardinality and zero payload or credential logging.

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.OpenTelemetry --prerelease
```

## Quick Start

```csharp
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddAsterMessagingInstrumentation()
        .AddOtlpExporter())
    .WithMetrics(metrics => metrics
        .AddAsterMessagingInstrumentation()
        .AddOtlpExporter());
```

## Documentation

- [Observability Guide](../../../docs/site/articles/observability.md)
- [Security Guide](../../../docs/site/articles/security.md)
