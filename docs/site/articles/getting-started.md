# Getting Started

ASTER consists of independent NuGet packages organized into three product areas: **Mediator**, **Mapping**, and **Messaging** (with optional transport, persistence, telemetry, health check, and Roslyn source generator packages).

## Package Selection

### In-Process Mediation & Mapping

| Scenario | Packages to Reference |
|---|---|
| In-process commands, queries, notifications | `Aster.Mediator` |
| Compile-time Mediator registration & dispatcher factories | `Aster.Mediator` + `Aster.Mediator.SourceGenerator` |
| Object-to-object mapping | `Aster.Mapping` |
| Compile-time partial mapping methods | `Aster.Mapping` + `Aster.Mapping.SourceGenerator` |

### Distributed Messaging

| Scenario | Packages to Reference |
|---|---|
| Core messaging runtime & abstractions | `Aster.Messaging` (brings `Aster.Messaging.Abstractions` and `Aster.Messaging.Transport.Abstractions`) |
| Deterministic local / test transport | `Aster.Messaging.Transport.InMemory` |
| RabbitMQ transport (`RabbitMQ.Client` 7) | `Aster.Messaging.Transport.RabbitMQ` |
| Apache Kafka transport (`Confluent.Kafka` 2.16.0) | `Aster.Messaging.Transport.Kafka` |
| Transactional EF Core outbox & inbox | `Aster.Messaging.Persistence.EFCore` + `Aster.Messaging.Persistence.SqlServer` |
| OpenTelemetry tracing & metrics registration | `Aster.Messaging.OpenTelemetry` |
| ASP.NET Core readiness health checks | `Aster.Messaging.HealthChecks` |

## Target Framework & SDK Requirements

- Runtime packages multi-target `net8.0`, `net10.0`, and `net11.0` (`.NET 10` LTS is the recommended baseline; `.NET 8` is compatibility-only).
- Source generator packages (`Aster.Mediator.SourceGenerator` and `Aster.Mapping.SourceGenerator`) target `netstandard2.0` as analyzer-only development dependencies and require **Roslyn 4.14** (`.NET SDK 9.0.300+` or Visual Studio 17.14+).

## Quick Setup Examples

### 1. Mediator

```csharp
using Aster.Mediator;
using Microsoft.Extensions.DependencyInjection;

public sealed record Ping(string Text) : IRequest<string>;

public sealed class PingHandler : IRequestHandler<Ping, string>
{
    public Task<string> Handle(Ping request, CancellationToken ct) =>
        Task.FromResult($"Pong: {request.Text}");
}

var services = new ServiceCollection();
services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<PingHandler>();
});
```

### 2. Mapping

```csharp
using Aster.Mapping;
using Microsoft.Extensions.DependencyInjection;

public sealed class Order { public int Id { get; set; } public string Name { get; set; } = ""; }
public sealed class OrderDto { public int Id { get; set; } public string Name { get; set; } = ""; }

var services = new ServiceCollection();
services.AddAsterMapping(cfg =>
{
    cfg.CreateMap<Order, OrderDto>();
});
```

### 3. Messaging (InMemory Quick Start)

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.Hosting;

[AsterMessage("orders.placed", Version = 1)]
public sealed record OrderPlaced(Guid OrderId);

public sealed class OrderPlacedConsumer : IConsumer<OrderPlaced>
{
    public Task Consume(ConsumeContext<OrderPlaced> context) => Task.CompletedTask;
}

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<InMemoryTransport>("in-memory");
    messaging.AddConsumer<OrderPlacedConsumer>();
});
```

## Next Steps

- Read [Mediator](mediator.md) and [Mapping](mapping.md) for validation rules and hot-path behavior.
- Read [Source Generators](source-generators.md) for compile-time Mediator registration and `[GenerateMappings]`.
- Read [Messaging Runtime](messaging.md) and [Delivery Semantics](delivery-semantics.md) before configuring production brokers.
