# Aster.Messaging.OpenTelemetry

OpenTelemetry instrumentation registration helpers (`AddAsterMessagingInstrumentation()`) for `TracerProviderBuilder` and `MeterProviderBuilder` that subscribe to ASTER Messaging's BCL `ActivitySource` and `Meter` (`AsterTelemetry.MessagingSourceName` and `AsterTelemetry.PersistenceSourceName`) with bounded metric cardinality and zero payload or credential logging.

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.OpenTelemetry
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

- [Observability Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/observability.md)
- [Security Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/security.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
