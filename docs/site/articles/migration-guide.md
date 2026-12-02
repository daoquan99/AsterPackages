# Migration Guide

This guide covers upgrading between ASTER versions and migrating cleanly from MediatR and AutoMapper patterns to ASTER's explicit, startup-validated design.

## Upgrading from `1.0.0-rc.1` to `1.0.0-rc.2`

### Provider-Neutral Outbox Dispatcher (`Aster.Messaging.Persistence`)

`OutboxDispatcher`, `OutboxDispatcherOptions`, and `AddAsterOutboxDispatcher` have been extracted from `Aster.Messaging.Persistence.EFCore` into the new provider-neutral package **`Aster.Messaging.Persistence`** (which has no EF Core dependency):

- **When to add `PackageReference` to `Aster.Messaging.Persistence`:** An explicit `<PackageReference Include="Aster.Messaging.Persistence" />` is **only required when you do not use `Aster.Messaging.Persistence.EFCore`** (for example with `Aster.Messaging.Persistence.MongoDb` or a custom `IOutboxStore`), because `Aster.Messaging.Persistence.EFCore` already pulls `Aster.Messaging.Persistence` transitively.
- **Removed EF Core extension method:** `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` was removed from `Aster.Messaging.Persistence.EFCore` and replaced by `AsterOutboxDispatcherServiceCollectionExtensions.AddAsterOutboxDispatcher` (still in namespace `Microsoft.Extensions.DependencyInjection`).
- **Source vs. binary compatibility:** `OutboxDispatcherOptions` remains in namespace `Aster.Messaging.Persistence.EntityFrameworkCore` and is type-forwarded from `Aster.Messaging.Persistence.EFCore` via `[TypeForwardedTo]`. Existing source code using `Aster.Messaging.Persistence.EFCore` compiles without `using` changes, whereas precompiled `1.0.0-rc.1` binaries calling `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` must be recompiled against `1.0.0-rc.2`.

#### Before (`1.0.0-rc.1`)

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.1" />
  <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-rc.1" />
  <PackageReference Include="Aster.Messaging.Persistence.SqlServer" Version="1.0.0-rc.1" />
</ItemGroup>
```

```csharp
using Aster.Messaging.Persistence.EntityFrameworkCore;

builder.Services.AddAsterOutboxDispatcher(options =>
{
    options.BatchSize = 50;
});
```

#### After (`1.0.0-rc.2`)

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.2" />
  <!-- Optional when Aster.Messaging.Persistence.EFCore is referenced (pulled transitively); required when not using EFCore -->
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.2" />
  <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-rc.2" />
  <PackageReference Include="Aster.Messaging.Persistence.SqlServer" Version="1.0.0-rc.2" />
</ItemGroup>
```

```csharp
// AddAsterOutboxDispatcher now lives in Aster.Messaging.Persistence
// (same Microsoft.Extensions.DependencyInjection namespace; OutboxDispatcherOptions keeps Aster.Messaging.Persistence.EntityFrameworkCore).
using Aster.Messaging.Persistence.EntityFrameworkCore;

builder.Services.AddAsterOutboxDispatcher(options =>
{
    options.BatchSize = 50;
});
```

### Kafka Producer Tuning Properties (`Aster.Messaging.Transport.Kafka`)

To ensure each tuning option has a single validated source of truth, `KafkaTransport.ClientProperties` now rejects `linger.ms`, `queue.buffering.max.ms`, `batch.size`, `compression.type`, and `compression.codec` at startup (`MessagingConfigurationException`). Use the typed properties on `KafkaTransport` instead (`ProducerLinger`, `ProducerBatchSizeBytes`, and `ProducerCompression`):

#### Before (`1.0.0-rc.1`)

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("localhost:9092");
    t.ClientProperties["linger.ms"] = "5";
    t.ClientProperties["batch.size"] = "65536";
    t.ClientProperties["compression.type"] = "lz4";
});
```

#### After (`1.0.0-rc.2`)

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("localhost:9092");
    t.ProducerLinger = TimeSpan.FromMilliseconds(5);
    t.ProducerBatchSizeBytes = 65_536;
    t.ProducerCompression = KafkaCompression.Lz4;
});
```

### Batch Publishing Endpoint (`IBatchPublishEndpoint`)

`AddAsterMessaging` registers `IBatchPublishEndpoint` backed directly by the default runtime publish endpoint (`RuntimePublishEndpoint`, sharing singleton lifetime with the default `IPublishEndpoint`). Any custom decorator or replacement registered in DI in place of `IPublishEndpoint` does **not** apply to `IBatchPublishEndpoint`; batch publishing continues to use the default runtime endpoint unless you explicitly decorate `IBatchPublishEndpoint` as well.

---

## Upgrading from `0.1.0-preview.1` to `1.0.0-rc.1`

Review the following breaking and behavioral changes when updating preview code to `1.0.0-rc.1`:

### Transport & Envelope Contracts

- **`ITransportCapabilities` additions:** Three members were added to `ITransportCapabilities`: `DelayedRedelivery`, `TemporaryEndpoints`, and `MessagingSystem`. Custom transport implementations must implement these properties (`Kafka` sets `DelayedRedelivery = false` and `TemporaryEndpoints = false`).
- **`TransportMessage` and `ReplyTo` / `InReplyTo`:** A new `TransportMessage(envelope, transportName, endpointName, deliveryCount, redeliveryCount)` constructor overload is available. `ReplyTo` and `InReplyTo` are carried on transport metadata and stripped from `Envelope.Headers`.
- **`ConsumeContext` virtual members:** `Delivery` and `Respond` were added as virtual members on `ConsumeContext`. Custom test doubles that inherit `ConsumeContext` can override them as needed.
- **Reserved headers enforced:** Supplying `aster-*`, `traceparent`, or `tracestate` keys in user `MessageOptions.Headers` is rejected rather than silently overwritten.
- **Default retry behavior unchanged:** Unless configured explicitly on an endpoint, `MaxAttempts` remains `1` and delayed redelivery `Intervals` remain empty (`[]`).

### `Aster.Mapping` Behavioral Changes

- **ASCII-only case folding:** Case-insensitive matching in `Aster.Mapping` (including constructor parameter and property matching) uses ASCII-only case folding rather than locale-sensitive culture casing. Audit any non-ASCII member names that relied on culture-aware matching.
- **First-declared enum alias order:** When mapping enums, duplicate numeric values resolve aliases in first-declared metadata order.
- **Generated mapping fingerprint `v2`:** Generated mappings use fingerprint `v2`. Rebuild projects that consume `Aster.Mapping.SourceGenerator` so stale `v1` generated types are regenerated against the updated fingerprint.

### Persistence & Saga Store Note

- **`Aster.Messaging.Persistence.EFCore` & `SqlServer`:** On branches prior to the `w3-saga-store` merge, `AddAsterSagaStore<TDbContext>` and `ConfigureAsterSagaEntities` remain unimplemented stubs (`NotImplementedException`). Once saga persistence (`AddSagaStates` migration) is included in your target release, run `AsterMessagingSchemaMigrator.MigrateAsync` (or generate and apply your EF Core schema migration) before starting consumers that persist saga state.
- **Validation Warning `3005`:** If you enable both a retrying EF Core execution strategy and ASTER endpoint retries (`MaxAttempts > 1`), `AsterPersistenceValidationHostedService` logs Warning `3005`. Align retry responsibility to one layer.

---

## Migrating from MediatR to `Aster.Mediator`

ASTER's mediator is a clean-room implementation inspired by standard request/notification mediator ergonomics, with explicit startup checks and zero whole-AppDomain scanning.

### Concept Mapping

| Common Mediator Pattern | ASTER Equivalent | Notes |
| --- | --- | --- |
| Request with response | `IRequest<TResponse>` | Implemented by query/command types |
| Request without response | `IRequest` (returns `Unit`) | `Aster.Mediator.Unit` replaces void/empty return |
| Dispatch sender interface | `ISender` | Send requests (`SendAsync`) and streams (`CreateStream`) |
| Notification publisher interface | `IPublisher` | Publish notifications (`PublishAsync`) |
| Combined dispatcher | `IMediator` | Combines `ISender` and `IPublisher` |
| Pipeline middleware | `IPipelineBehavior<TRequest, TResponse>` | Ordered execution around the handler |
| Publish dispatch strategy | `NotificationPublishStrategy` | Configures sequential vs. parallel notification delivery |
| Mediator DI options | `AsterMediatorOptions` | Configures assembly registration, lifetime, and publish strategy |

### Key Behavioral Differences

1. **Explicit assembly registration:** ASTER never scans all loaded `AppDomain` assemblies automatically. Register handler assemblies explicitly via `AsterMediatorOptions` (see [Mediator](mediator.md)).
2. **Duplicate handler rejection at startup:** Registering two handlers for the same `IRequest<TResponse>` fails eagerly at startup validation rather than silently picking first/last at runtime.
3. **Scoped/transient enforcement:** `MediatorLifetime` cannot be configured as `Singleton` (`MediatorLifetime != Singleton`) to avoid accidental captive-dependency bugs with scoped services such as `DbContext`.
4. **Async `ExecutionContext` isolation:** Parallel notification publishing preserves per-dispatch `ExecutionContext` isolation cleanly across awaited handlers.
5. **Optional source generator:** Add `Aster.Mediator.SourceGenerator` for compile-time dispatch registration and lower startup reflection overhead (see [Source Generators](source-generators.md)).

---

## Migrating from AutoMapper to `Aster.Mapping`

`Aster.Mapping` favors explicit, deterministic, startup-validated mappings over convention magic.

### Concept Mapping

| Common Object-Mapper Pattern | ASTER Equivalent | Notes |
| --- | --- | --- |
| Mapping profile / config | `MappingConfiguration` | Explicit registration container |
| Type pair registration | `CreateMap<TSource, TDestination>()` | Declares a valid map; validates member coverage eagerly |
| Custom member mapping | `.ForMember(..., opt => opt.MapFrom(...))` | Explicit source projection |
| Ignoring unmapped destination | `.ForMember(..., opt => opt.Ignore())` | Explicit opt-out required for unmapped destination members |
| Bidirectional registration | `.ReverseMap()` | Registers the inverse mapping where valid |
| Custom converter | `ITypeConverter<TSource, TDestination>` | Full type conversion hook |
| Runtime entry point | `IMapper` | Built via `configuration.BuildMapper()` |

### Key Behavioral Differences

1. **No convention flattening:** `Order.CustomerName` does not automatically bind from `Order.Customer.Name` by convention. Map nested properties explicitly with `.ForMember(..., opt => opt.MapFrom(...))`.
2. **Lossless numeric conversions only:** Implicit narrowing or lossy numeric conversions (such as `long` to `int` or `double` to `int`) are rejected unless explicitly mapped via `MapFrom` or an `ITypeConverter<,>`.
3. **Exact-name enum mapping:** Enum-to-enum mapping matches member names cleanly with ASCII-only case rules and deterministic first-declared metadata ordering for aliases.
4. **Eager startup validation:** `BuildMapper()` compiles and validates all registered maps at startup rather than failing on the first runtime call.
5. **Bounded recursion:** `MappingConfiguration.MaxDepth` defaults to `64` (configurable `1..1024`) with a cycle/stack depth guard to prevent unbounded recursion.
6. **Compile-time source generation:** Annotate types or configurations with `[GenerateMappings]` (package `Aster.Mapping.SourceGenerator`) to generate strongly typed inline mapping code at build time (see [Mapping](mapping.md) and [Source Generators](source-generators.md)).
