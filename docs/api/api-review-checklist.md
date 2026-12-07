# ASTER Public API Review Checklist

Apply this checklist before finalizing any public type or member in `src/**/*.csproj` (see `docs/specs/aster/tech-design-p6-p9.md` §6.1, §R1.14 NIT17, and ADR-023).

## 1. Naming and Namespaces

- [ ] Core library types live under product-scoped namespaces (`Aster.Mediator`, `Aster.Mapping`, `Aster.Messaging`, `Aster.Messaging.Sagas`, `Aster.Messaging.Transport`, `Aster.Messaging.Persistence`, `Aster.Messaging.Persistence.EntityFrameworkCore`, `Aster.Messaging.Persistence.SqlServer`, `Aster.Messaging.Persistence.PostgreSql`, `Aster.Messaging.Persistence.MongoDb`, `Aster.Messaging.Persistence.Dapper`, `Aster.Messaging.Transport.InMemory`, `Aster.Messaging.Transport.RabbitMQ`, `Aster.Messaging.Transport.Kafka`, `Aster.Messaging.Transport.Redis`, `Aster.Messaging.Serialization.NewtonsoftJson`, `Aster.Messaging.OpenTelemetry`, `Aster.Messaging.HealthChecks`).
- [ ] **DI extension namespaces & documented exceptions:** Standard DI registration extensions (`AddAster*`) live in `Microsoft.Extensions.DependencyInjection` and follow `Aster<Area>ServiceCollectionExtensions` / `Aster<Area>BuilderExtensions`. Documented exceptions retained for shipped compatibility:
  - OpenTelemetry registration extensions (`AddAsterMessagingInstrumentation`) live in `OpenTelemetry.Trace` and `OpenTelemetry.Metrics`.
  - EF Core `ModelBuilder` extensions (`AsterMessagingModelBuilderExtensions`) live in `Aster.Messaging.Persistence.EntityFrameworkCore`.
  - EF Core SQL Server and PostgreSQL DI registration extensions (`AsterSqlServerMessagingServiceCollectionExtensions`: `AddAsterSqlServerOutboxStore`, `AddAsterSqlServerMessagingSchema`, obsolete `AddAsterMessagingSchema`; `AsterPostgreSqlMessagingServiceCollectionExtensions`: `AddAsterPostgreSqlOutboxStore`, `AddAsterPostgreSqlMessagingSchema`) live in `Aster.Messaging.Persistence.SqlServer` and `Aster.Messaging.Persistence.PostgreSql` rather than `Microsoft.Extensions.DependencyInjection` (Dapper and MongoDB follow the standard `Microsoft.Extensions.DependencyInjection` namespace).
  - `AsterMessagingBuilder` serialization extensions (`AsterMessagingBuilderNewtonsoftJsonExtensions.UseNewtonsoftJson`) live in `Aster.Messaging.Serialization.NewtonsoftJson`.
- [ ] **Options prefix rule (`Aster*` vs unprefixed):**
  - Top-level DI / provider / module configuration options use the `Aster*` prefix: `AsterMediatorOptions`, `AsterOutboxOptions`, `AsterInboxOptions`, `AsterSagaStoreOptions`, `AsterMongoMessagingOptions`, `AsterMongoInboxOptions`, `AsterMongoSagaStoreOptions`, `AsterDapperMessagingOptions`, `AsterDapperInboxOptions`, `AsterDapperSagaStoreOptions`, `AsterDapperCleanupOptions`, `AsterOutboxHealthCheckOptions`.
  - Per-operation, nested policy, and runtime component options are unprefixed: `MessageOptions`, `PublishOptions`, `SendOptions`, `RequestOptions`, `RequestClientOptions`, `RetryPolicyOptions`, `RedeliveryPolicyOptions`, `DeadLetterOptions`, `MessagingTelemetryOptions`, `InMemorySagaStoreOptions`, `MessagingCleanupOptions`, `OutboxDispatcherOptions`, `OutboxPublishOptions`, `DapperOutboxPublishOptions`, `MongoOutboxPublishOptions`.
  - Transport-specific security options use the `<Broker>` prefix (see security configuration naming below).
- [ ] **Transport security configuration naming:**
  - RabbitMQ exposes `RabbitMqTransport.ConfigureTls(Action<RabbitMqTlsOptions>)` because authentication credentials and virtual host reside in the `amqps://` URI passed to `ConnectionString(...)`, so the callback configures only TLS parameters (`ServerName`, `SslProtocols`, client certificate).
  - Kafka and Redis expose `ConfigureSecurity(Action<KafkaSecurityOptions>)` and `ConfigureSecurity(Action<RedisSecurityOptions>)` because those transports configure both TLS and SASL/ACL credentials inside the security callback rather than in bootstrap/endpoint strings.
- [ ] **RabbitMQ `ConnectMode` vs Kafka/Redis `StartupConnectMode` (`1.0.0-rc.4` exception & `2.0` plan):** `KafkaTransport.StartupConnectMode` (`KafkaStartupConnectMode`) and `RedisTransport.StartupConnectMode` (`RedisStartupConnectMode`) use the property name `StartupConnectMode`, whereas `RabbitMqTransport.ConnectMode` (`RabbitMqStartupConnectMode`) intentionally does **not** match that property name because `RabbitMqTransport.StartupConnectMode` (returning the obsolete `StartupConnectMode` enum) already shipped in `1.0.0-rc.1`–`rc.3` and C# cannot declare two properties with the same name and different types. In `2.0`, when the obsolete `StartupConnectMode` enum and `RabbitMqTransport.StartupConnectMode` property alias are removed, `RabbitMqTransport.ConnectMode` is planned to be renamed to `StartupConnectMode` (of type `RabbitMqStartupConnectMode`) for full parity with Kafka and Redis.
- [ ] No banned third-party brand names or copied symbol patterns appear (clean-room rule, ADR-003).
- [ ] Public classes are `sealed` by default unless explicitly designed for inheritance (such as `ConsumeContext`, `SagaContext<TData, TMessage>`, `MessageOptions`).

## 2. Async Signatures, Cancellation, Return Types, and `Async` Suffix

- [ ] **Method `Async` suffix split (frozen v1 convention):**
  - Core Mediator, Messaging, Saga, Store, and Transport contracts do **not** use the `Async` suffix (with the standard `IAsyncDisposable.DisposeAsync` exception): e.g., `ISender.Send`, `IPublisher.Publish`, `IRequestHandler.Handle`, `INotificationHandler.Handle`, `IPublishEndpoint.Publish`, `ISendEndpoint.Send`, `IBatchPublishEndpoint.PublishBatch`, `IRequestClient.GetResponse`, `ISendEndpointProvider.GetSendEndpoint`, `IConsumer.Consume`, `IConsumeMiddleware.Invoke`, `IMessageBusState.WhenStarted`, `IOutboxStore.*`, `IOutboxBatchStore.MarkPublishedBatch`, `IOutboxAdmin.*`, `IMessagingCleanupStore.*`, `ISagaCleanupStore.*`, `ISagaStore.*`, `IMessageTransport.Start`/`Stop`, `ITransportPublisher.Publish`/`Send`, `ITransportBatchPublisher.PublishBatch`, `ITransportConsumer.Start`/`Stop`, `IEndpointProvisioner.Provision`, `ITransportRedeliveryScheduler.ScheduleRedelivery`, `IDeadLetterQueueAdmin.Inspect`/`Requeue`.
  - Persistence publishers, schema migrators, and schema initializers **do** use the `Async` suffix: `IOutboxPublisher<TDbContext>.EnqueueAsync`, `IOutboxBatchPublisher<TDbContext>.EnqueueBatchAsync`, `IMongoOutboxPublisher.EnqueueAsync`, `IMongoOutboxBatchPublisher.EnqueueBatchAsync`, `IDapperOutboxPublisher.EnqueueAsync`, `IDapperOutboxBatchPublisher.EnqueueBatchAsync`, `AsterSqlServerMessagingSchemaMigrator.MigrateAsync` (and obsolete `AsterMessagingSchemaMigrator.MigrateAsync`), `AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync`, `IDapperMessagingSchemaInitializer.EnsureSchemaAsync`.
  - New public async APIs must match the owning area's convention (no `Async` suffix on core messaging/transport/store contracts; `Async` suffix on persistence publishers and schema migrators/initializers).

- [ ] Every public asynchronous method accepts `CancellationToken cancellationToken = default` (or `ct = default` where frozen in `Aster.Mediator`) as its **last** parameter.
- [ ] All library `await` calls use `.ConfigureAwait(false)`.
- [ ] `Task` / `Task<T>` vs `ValueTask` / `ValueTask<T>` is deliberate:
  - `ISender.Send` and `IPublisher.Publish` remain `Task`-returning `async` methods so `ExecutionContext`, `AsyncLocal<T>`, and `Activity.Current` mutations inside synchronous behaviors/handlers never leak back to callers.
  - `ISendEndpointProvider.GetSendEndpoint` and `IAsyncDisposable.DisposeAsync` use `ValueTask` / `ValueTask<T>` where synchronous completion is common.

## 3. Nullable Reference Types and PublicAPI Tracking

- [ ] `#nullable enable` is active on all projects (`Nullable=enable` in `Directory.Build.props`).
- [ ] `PublicAPI.Unshipped.txt` (pre-1.0) or `PublicAPI.Shipped.txt` (1.0+) matches the compiled public surface across `net8.0`, `net10.0`, and `net11.0` with zero `RS0016`/`RS0017` warnings.
- [ ] In release baseline builds (`-p:AsterReleaseBuild=true`), `PublicAPI.Unshipped.txt` contains only `#nullable enable` when `Version` has no `-preview` suffix.
- [ ] **Post-1.0 interface evolution (NIT17):** Adding members to extensible interfaces (`ITransportCapabilities`, `IMessageBusState`, `ITransportHealthProbe`, etc.) after `1.0.0` must use a **default interface member (DIM)** or introduce a new interface—never a breaking addition without a major version bump and ADR.

## 4. Dependency and Third-Party Type Isolation

- [ ] `Aster.Architecture.Tests` passes (`PackageBoundaryTests`, `ProjectDependencyTests`, `Phase6To9BoundaryTests`).
- [ ] Public signatures (`GetExportedTypes()`) of core libraries never expose third-party types (`RabbitMQ.Client`, `Confluent.Kafka`, `Microsoft.EntityFrameworkCore`, `Microsoft.Data.SqlClient`, `Microsoft.CodeAnalysis`).
- [ ] Adapter-only allowances are respected:
  - `Aster.Messaging.Transport.RabbitMQ` references `RabbitMQ.Client` internally and exposes **zero** `RabbitMQ.*` types.
  - `Aster.Messaging.Transport.Kafka` references `Confluent.Kafka` internally and exposes **zero** `Confluent.*` types.
  - `Aster.Messaging.OpenTelemetry` exposes only `TracerProviderBuilder` and `MeterProviderBuilder` parameters on `AddAsterMessagingInstrumentation`.
  - `Aster.Messaging.HealthChecks` exposes only `IHealthChecksBuilder` and `HealthStatus?` on `AddAsterMessaging` / `AddAsterOutbox`.
  - `Aster.Mediator.SourceGenerator` and `Aster.Mapping.SourceGenerator` target `netstandard2.0` (`IsRoslynComponent=true`), keep all types `internal`, and pack solely into `analyzers/dotnet/cs`.

## 5. Documentation, Options, Validation, and Diagnostics

- [ ] Every public type, member, constructor, property, and parameter has XML documentation (`<summary>`, `<param>`, `<returns>`, `<exception>`), compiled with `TreatWarningsAsErrors=true`.
- [ ] XML doc comments and Markdown documentation never make unsupported `exactly-once` delivery claims (verified by `DocLintTests`).
- [ ] Generated-code support types and members (`AsterGeneratedMediatorModuleAttribute`, `IAsterGeneratedMediatorModule`, `AsterGeneratedMediatorRegistrar`, `GeneratedMappingSupport`, `MappingConfiguration.AddGeneratedMap`) carry `[EditorBrowsable(EditorBrowsableState.Never)]` and clear XML docs stating they are intended for generated code.
- [ ] Options classes expose sensible safe defaults, validate bounds eagerly at startup or build time, and aggregate configuration errors into `MessagingConfigurationException` or `MappingConfigurationException` without exposing secrets, connection strings, or payloads.
- [ ] Source generator diagnostic IDs stay within assigned ranges (`ASTER1xxx` for Mediator, `ASTER2xxx` for Mapping) and emit no sensitive user strings.
