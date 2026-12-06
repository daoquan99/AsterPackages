# Aster.Messaging.OpenTelemetry

OpenTelemetry instrumentation registration helpers (`AddAsterMessagingInstrumentation()`) for `TracerProviderBuilder` and `MeterProviderBuilder` that subscribe to ASTER Messaging's BCL `ActivitySource` and `Meter` (`AsterTelemetry.MessagingSourceName` and `AsterTelemetry.PersistenceSourceName`) with bounded metric cardinality and zero payload or credential logging.

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.OpenTelemetry --prerelease
# Aster.Messaging.OpenTelemetry depends only on OpenTelemetry.Api; install hosting & an exporter in your app:
dotnet add package OpenTelemetry.Extensions.Hosting
dotnet add package OpenTelemetry.Exporter.OpenTelemetryProtocol
```

`Aster.Messaging.OpenTelemetry` references only `OpenTelemetry.Api`, so applications wiring `AddOpenTelemetry()` and `.AddOtlpExporter()` should install `OpenTelemetry.Extensions.Hosting` and `OpenTelemetry.Exporter.OpenTelemetryProtocol` (or your chosen OpenTelemetry exporter).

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

- See the *Observability Guide* article in the ASTER documentation (`docs/site/articles/observability.md`).
- See the *Security Guide* article in the ASTER documentation (`docs/site/articles/security.md`).
