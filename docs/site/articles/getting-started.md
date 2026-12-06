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
| RabbitMQ transport (`RabbitMQ.Client` 7.3.0) | `Aster.Messaging.Transport.RabbitMQ` |
| Apache Kafka transport (`Confluent.Kafka` 2.16.0) | `Aster.Messaging.Transport.Kafka` |
| Redis Streams transport (`StackExchange.Redis` 3.4.35) | `Aster.Messaging.Transport.Redis` |
| Provider-neutral outbox dispatcher (required without EF Core) | `Aster.Messaging.Persistence` (brings `Aster.Messaging.Persistence.Abstractions`) |
| Transactional EF Core outbox, inbox & sagas (SQL Server) | `Aster.Messaging.Persistence.EFCore` + `Aster.Messaging.Persistence.SqlServer` |
| Transactional EF Core outbox, inbox & sagas (PostgreSQL) | `Aster.Messaging.Persistence.EFCore` + `Aster.Messaging.Persistence.PostgreSql` |
| EF Core-free Dapper persistence (SQL Server) | `Aster.Messaging.Persistence.Dapper.SqlServer` + `Aster.Messaging.Persistence` (brings `Aster.Messaging.Persistence.Dapper`) |
| EF Core-free Dapper persistence (PostgreSQL) | `Aster.Messaging.Persistence.Dapper.PostgreSql` + `Aster.Messaging.Persistence` (brings `Aster.Messaging.Persistence.Dapper`) |
| EF Core-free MongoDB persistence (Replica Set / `mongos`) | `Aster.Messaging.Persistence.MongoDb` + `Aster.Messaging.Persistence` |
| Legacy `Newtonsoft.Json` serializer adapter | `Aster.Messaging.Serialization.NewtonsoftJson` |
| OpenTelemetry tracing & metrics registration | `Aster.Messaging.OpenTelemetry` |
| ASP.NET Core readiness health checks | `Aster.Messaging.HealthChecks` |

## Choose Your Transport & Persistence

### Choosing a Transport

| Transport | Ordering / Partitioning | Delayed Redelivery | Request / Reply (`TemporaryEndpoints`) | Durability & Best Fit |
|---|---|---|---|---|
| **RabbitMQ** (`Aster.Messaging.Transport.RabbitMQ`) | No strict global ordering | Yes (`<endpoint>.retry.<ms>` TTL queues) | Yes (`aster.reply.<32hex>` queues) | Quorum queues (`delivery-limit = 20`); general-purpose work queues, RPC, and delayed retry topologies |
| **Kafka** (`Aster.Messaging.Transport.Kafka`) | Yes (strict per partition via `PartitionKey`) | No (`UnsupportedTransportCapabilityException`) | No (`UnsupportedTransportCapabilityException`) | Replicated committed log; high-throughput partitioned event streaming and replayable logs |
| **Redis Streams** (`Aster.Messaging.Transport.Redis`) | No strict global ordering | No (`UnsupportedTransportCapabilityException`) | No (`UnsupportedTransportCapabilityException`) | In-memory streams (`noeviction` + AOF recommended); ultra-fast lightweight pub/sub and consumer groups |
| **InMemory** (`Aster.Messaging.Transport.InMemory`) | Single-process FIFO per queue | Yes (`TimeProvider` timers) | Yes | Non-durable (lost on process stop); deterministic unit/integration tests and local development |

### Choosing a Persistence Provider

| Persistence Stack | Database Engine(s) | EF Core Dependency | Schema Management | Best Fit |
|---|---|---|---|---|
| **EF Core** (`Persistence.EFCore` + `SqlServer` / `PostgreSql`) | SQL Server, PostgreSQL | Yes | EF Core migrations (`AsterMessagingSchemaMigrator` / `AsterPostgreSqlMessagingSchemaMigrator`) | Apps already using EF Core module `DbContext`s that want `SaveChangesAsync` outbox atomicity |
| **Dapper** (`Persistence.Dapper.SqlServer` / `Dapper.PostgreSql`) | SQL Server, PostgreSQL | No (`Dapper` 2.1.100 only) | Interoperable with EF Core `messaging` schema or opt-in `IDapperMessagingSchemaInitializer` | Dapper / ADO.NET services, high-throughput `SqlBulkCopy` / `COPY BINARY` batch enqueue, or EF-free hosts |
| **MongoDB** (`Persistence.MongoDb`) | MongoDB (Replica Set / `mongos`) | No (`MongoDB.Driver` 3.14.1) | Automatic or validated indexes (`CreateIndexes`) + native TTL cleanup | Document-oriented services with multi-document transactions on Replica Sets or Sharded Clusters |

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
- Configure transports: [RabbitMQ](transports-rabbitmq.md), [Kafka](transports-kafka.md), or [Redis Streams](transports-redis.md).
- Configure persistence: [EF Core & SQL Server](outbox-inbox.md), [PostgreSQL](persistence-postgresql.md), [Dapper (SQL Server & PostgreSQL)](persistence-dapper.md), or [MongoDB](persistence-mongodb.md).
- Configure legacy serialization: [Newtonsoft.Json](serialization-newtonsoft.md).
