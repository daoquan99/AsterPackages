# Changelog

All notable changes follow [Keep a Changelog](https://keepachangelog.com/) and Semantic Versioning (`0.x` = pre-release API).

## [Unreleased] — Phase 10 (`1.0.0-rc.2`)

### Added
- **`Aster.Messaging.Transport.Redis`:** New Redis Streams transport implementing `IMessageTransport`, pipelined `ITransportBatchPublisher`, `ITransportHealthProbe`, and `IDeadLetterQueueAdmin` on `StackExchange.Redis` (`3.4.35`), including short-lived startup `noeviction` probe, PEL lease heartbeat (`XCLAIM 0 JUSTID`), `XAUTOCLAIM` recovery with `MaxDeliveryCount`, `XADD`-before-`XACK` dead-lettering, safe `XTRIM MINID ~`, and atomic Lua idle consumer cleanup.
- **`Aster.Messaging.Persistence.MongoDb`:** New MongoDB persistence adapter (`MongoDB.Driver` `3.14.1`, zero EF Core dependency) providing `IMongoOutboxPublisher`, `IOutboxStore`/`IOutboxBatchStore`/`IOutboxAdmin` (server `$$NOW` `$expr` lease claim backed by `ix_claim_v2`, batch lease token, R10-12 batch mark), transactional `MongoInboxConsumeMiddleware` (`InsertFirst`/`CheckFirst` with `ReadConcern.Majority`, `IMongoConsumeSession`, `UnknownTransactionCommitResult` commit retries), `MongoSagaStore` (atomic `version` increment, 1 MiB limit, tenant check), TTL index retention (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed` with `collMod`), and fail-fast replica-set startup validation (EventIds `3201`, `3601`–`3608`, `3610`–`3612`).
- **`Aster.Messaging.Persistence`:** New provider-neutral outbox dispatcher package containing `OutboxDispatcher`, `OutboxDispatcherOptions` (kept in namespace `Aster.Messaging.Persistence.EntityFrameworkCore`), dispatcher telemetry/logging, and `AsterOutboxDispatcherServiceCollectionExtensions.AddAsterOutboxDispatcher` (namespace `Microsoft.Extensions.DependencyInjection`), with zero EF Core dependency.
- **`Aster.Messaging.Persistence.EFCore` & `Aster.Messaging.Persistence.PostgreSql`:**
  - Added `AsterStoreDialect` (`SqlServer = 0`, `PostgreSql = 1`) and dialect-aware overloads on `AsterMessagingModelBuilderExtensions` (`ConfigureAsterOutboxEntities`, `ConfigureAsterInboxEntities`, `ConfigureAsterSagaEntities`), enforcing PostgreSQL's 63-byte identifier limit and annotating models with `"Aster:StoreDialect"` while keeping legacy overloads identical to SQL Server.
  - Updated `EfCoreSagaStore` to generate/rotate 16-byte `bytea` concurrency tokens on every `Insert` and `Update` under `AsterStoreDialect.PostgreSql`.
  - Implemented `Aster.Messaging.Persistence.PostgreSql`: `AddAsterPostgreSqlOutboxStore`, `AddAsterPostgreSqlMessagingSchema`, `AsterPostgreSqlMessagingSchemaDbContext` (`InitialPostgreSqlMessagingSchema` migration), `AsterPostgreSqlMessagingSchemaMigrator`, `PostgreSqlOutboxStore` (`FOR UPDATE SKIP LOCKED` claim, `unnest` batch mark, `IOutboxAdmin`, `40P01`/`40001` conflict retry), `PostgreSqlMessagingCleanupStore` (`IMessagingCleanupStore`, `ISagaCleanupStore`), `PostgreSqlUniqueViolationClassifier` (`23505` by constraint name), `PostgreSqlStoreSchemaValidator` (EventIds `3501`–`3504`), enforcing `Include Error Detail=false` and `Enlist=false`.
- **Conformance & Load Harness (`Aster.Messaging.Persistence.ConformanceTests`, `Aster.LoadHarness`):** Added abstract provider conformance tests wired for SQL Server (`SqlServerConformanceTests`), PostgreSQL (`PostgreSqlConformanceTests`), and MongoDB (`MongoConformanceTests`), plus PostgreSQL (`outbox.postgresql.enqueue`, `outbox.postgresql.rabbitmq`) and MongoDB (`outbox.mongodb.enqueue`, `outbox.mongodb.rabbitmq`) load scenarios.
- **`Aster.Messaging.Serialization.NewtonsoftJson`:** Added optional legacy `Newtonsoft.Json` (`13.0.4`) `IMessageSerializer` adapter (`NewtonsoftJsonMessageSerializer`, `AllowListSerializationBinder`, and `AsterMessagingBuilderNewtonsoftJsonExtensions.UseNewtonsoftJson`) preserving PascalCase/`DefaultContractResolver`, `[JsonProperty]`, and custom `JsonConverter`s without adding any `Newtonsoft.Json` dependency to `Aster.Messaging` core; enforces `MaxDepth` (default `64`), requires a non-default `ISerializationBinder` when `TypeNameHandling != None`, rejects trailing content, and throws fixed non-leaking `MessageRejectedException` messages.

### Changed
- **`Aster.Messaging.Persistence.EFCore` (outbox dispatcher extraction):**
  - Removed `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` from `Aster.Messaging.Persistence.EFCore` (replaced by `AsterOutboxDispatcherServiceCollectionExtensions.AddAsterOutboxDispatcher` in `Aster.Messaging.Persistence`).
  - Moved `OutboxDispatcherOptions` to `Aster.Messaging.Persistence` (retaining namespace `Aster.Messaging.Persistence.EntityFrameworkCore`) with `[TypeForwardedTo]` in `Aster.Messaging.Persistence.EFCore`.
  - Source callers referencing `Aster.Messaging.Persistence.EFCore` continue to compile because `Aster.Messaging.Persistence.EFCore` already brings in `Aster.Messaging.Persistence` transitively; an explicit `<PackageReference Include="Aster.Messaging.Persistence" />` is only required when not using `Aster.Messaging.Persistence.EFCore` (for example with `Aster.Messaging.Persistence.MongoDb` or a custom `IOutboxStore`). Precompiled `1.0.0-rc.1` binaries calling the removed `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` method must recompile against `1.0.0-rc.2`.
- **`Aster.Messaging.Transport.Kafka` (producer tuning deny-list & consumer prefetch):**
  - `KafkaTransport.ClientProperties` now rejects `linger.ms`, `queue.buffering.max.ms`, `batch.size`, `compression.type`, and `compression.codec` (`MessagingConfigurationException` at startup). Configure the strongly typed properties `KafkaTransport.ProducerLinger`, `KafkaTransport.ProducerBatchSizeBytes`, and `KafkaTransport.ProducerCompression` instead.
  - Replaced the 1+1 per-partition consumer buffer in `PartitionWorker` with a bounded FIFO queue (`KafkaTransport.PartitionQueueCapacity`, default `256`, range `1..65536`) using high/low-water pause/resume hysteresis (no normal-path `Seek`), removed per-message concurrency pause/resume thrashing, and invoked thread-safe `Pause`/`Resume` directly without waiting on `PollTimeout` (ADR-032), while preserving strict per-partition ordering, contiguous `StoreOffset`, epoch guards, and at-least-once delivery.
- **`Aster.Messaging.Persistence.MongoDb` (outbox claim index `ix_claim_v2` & upgrade note):**
  - Replaced `ix_claim` (`{ status: 1, nextAttemptAtUtc: 1, createdAtUtc: 1 }`) with `ix_claim_v2` (`{ nextAttemptAtUtc: 1, createdAtUtc: 1, transportName: 1, _id: 1 }`, partial `status < 2`), eliminating per-batch in-memory `SORT` and full-backlog scans while preserving server `$$NOW` index upper bounds (ADR-033).
  - **Upgrade note:** `MongoMessagingStartupValidator` creates/validates `ix_claim_v2` and does **not** automatically drop an existing legacy `ix_claim` index on user databases; instead it accepts `ix_claim` and logs Warning `3608`. For large collections, pre-create `ix_claim_v2` off-peak before rolling out `1.0.0-rc.2` (even when `CreateIndexes = true`, because `StartAsync` awaits the index build synchronously and container liveness/startup probes may restart slow pods):
    `db.<prefix>outbox.createIndex({nextAttemptAtUtc:1,createdAtUtc:1,transportName:1,_id:1},{name:"ix_claim_v2",partialFilterExpression:{status:{$lt:2}}})`.
    Deployments with `CreateIndexes = false` must provision `ix_claim_v2` before startup (`3603`). Keep `ix_claim` until confident no rollback to `1.0.0-rc.1` (with `CreateIndexes = false`) is needed; only then run `db.<prefix>outbox.dropIndex("ix_claim")`.
- **`Aster.Messaging.Transport.RabbitMQ` (consumer cumulative ack batching & prefetch defaults):**
  - Added `ChannelAckBatcher` to decouple handler completion from wire `basic.ack` serialization, issuing cumulative `BasicAckAsync(multiple: true)` frames strictly across contiguous completed delivery tags without ever acking past in-flight, nacked/requeued, dead-lettered, or left-unacked tags, flushing on `ConsumerAckBatchSize`, `ConsumerAckFlushInterval`, and `Stop()`/`DisposeAsync()`, and preserving broker redelivery on mid-batch channel shutdown (ADR-035).
  - Added `RabbitMqTransport.ConsumerAckBatchSize` (default `32`, range `1..4096`; effective per-consumer threshold capped at `Math.Max(1, prefetch / 2)`) and `RabbitMqTransport.ConsumerAckFlushInterval` (default `5 ms`, range `(0, 30 s]`).
  - Raised default per-consumer prefetch (when `EndpointDefinition.PrefetchCount` is `null`) from `Math.Max(16, concurrency)` to `Math.Clamp(Math.Max(64, concurrency * 4), 1, 65535)` while preserving explicit `PrefetchCount` and `ConsumerDispatchConcurrency = ConcurrentMessageLimit ?? 1`, and eliminated per-delivery empty `Dictionary`/header-parsing allocations in `RabbitMqEnvelopeMapper`.

## [Unreleased] — Phases 6–9 (`1.0.0-rc.1` API baseline)

### Added
- **Reliability & DLQ administration (`Aster.Messaging.Abstractions`, `Aster.Messaging.Transport.Abstractions`, `Aster.Messaging`):**
  - `IRetryPolicy`, `IRedeliveryPolicy`, `IErrorClassifier`, `ExponentialBackoffRetryPolicy`, `IntervalRedeliveryPolicy`, `DefaultErrorClassifier`, `RetryPolicyOptions`, `RedeliveryPolicyOptions`, `DeadLetterOptions`, `DeadLetterReason`, `DeadLetterContext`, `IDeadLetterObserver`, `DeliveryInfo`, and `AsterMessagingBuilder.MaxRetryBudget` (default 15 minutes, bounded 1–25 minutes, enforced both statically and at runtime).
  - `IDeadLetterAdmin` runtime facade (`Inspect`/`Requeue` constrained to configured non-temporary topology endpoints with per-endpoint synchronization) and transport contracts `IDeadLetterQueueAdmin`, `DeadLetterMessageInfo`, and `ITransportRedeliveryScheduler`.
  - RabbitMQ delayed redelivery topology (`aster.redelivery` exchange and `<endpoint>.retry.<ms>` quorum TTL queues without altering main queue arguments) and InMemory timer-based redelivery (`InMemoryTransport.TimeProvider`).
  - `AsterHeaders` constants (`aster-reply-to`, `aster-in-reply-to`, `aster-redelivery-count`, `aster-dead-letter-reason`, `aster-exception-type`, `aster-original-endpoint`, `aster-dlq-body-dropped`).
- **Observability & Health Checks (`Aster.Messaging`, `Aster.Messaging.Persistence.EFCore`, `Aster.Messaging.OpenTelemetry`, `Aster.Messaging.HealthChecks`):**
  - BCL-only `ActivitySource` and `Meter` instrumentation (`AsterTelemetry.MessagingSourceName = "Aster.Messaging"`, `AsterTelemetry.PersistenceSourceName = "Aster.Messaging.Persistence"`), `MessagingTelemetryOptions`, bounded metric tags (`aster.reply`, `_unknown`, `_other`, `_OTHER`), `tracestate` 512-char limit, zero W3C baggage, and source-generated `LoggerMessage` event IDs across all packages.
  - `Aster.Messaging.OpenTelemetry`: `AddAsterMessagingInstrumentation` extensions on `TracerProviderBuilder` and `MeterProviderBuilder`.
  - `Aster.Messaging.HealthChecks`: `AddAsterMessaging` (`ITransportHealthProbe`, `TransportHealth`, `IMessageBusState.GetTransportHealth`) and `AddAsterOutbox` (`AsterOutboxHealthCheckOptions`, cached dispatcher snapshot or bounded SQL seek query).
- **Apache Kafka transport (`Aster.Messaging.Transport.Kafka`):**
  - `KafkaTransport`, `KafkaSecurityOptions`, `KafkaStartupConnectMode`, `KafkaSecurityProtocol`, `KafkaSaslMechanism` built on `Confluent.Kafka` 2.16.0 (`acks=all`, `enable.idempotence=true`, `read_committed`, `cooperative-sticky` rebalance drain, epoch-guarded `StoreOffset`).
  - Deterministic topic mapping (`aster.<name>.v<N>`, `<endpoint>`, `<endpoint>.dead-letter`), partition-key ordering with configurable `ConcurrentMessageLimit`, TLS/SASL password provider security, `ITransportHealthProbe`, and `IDeadLetterQueueAdmin`.
- **Advanced Messaging — Request/Reply, Outbox Scheduling, and Sagas:**
  - Request/reply: `IRequestClient<TRequest, TResponse>`, `RequestOptions`, `RequestClientOptions`, `RequestTimeoutException`, `ConsumeContext.Respond` (buffered and flushed only after pipeline/inbox commit succeeds), temporary `aster.reply.<32hex>` endpoints (InMemory and RabbitMQ with connection/channel recovery redeclaration), and `TransportMessage.ReplyTo`/`InReplyTo`.
  - Outbox scheduling & operations (`Aster.Messaging.Persistence.Abstractions`, `.EFCore`, `.SqlServer`): `OutboxPublishOptions.NotBefore` (up to 365 days), `IOutboxAdmin` (`GetStatistics`, `GetDeadLettered`, `Replay`, `CancelScheduled`), `OutboxDispatcherOptions.StatisticsInterval`, `ISagaCleanupStore`, `MessagingCleanupService` (`AddAsterMessagingCleanup`, disabled by default, `ReplayHorizon` Warning `3201`), and SQL Server 1205 deadlock retry helper (`ExecuteWithDeadlockRetry`).
  - Sagas (`Aster.Messaging.Sagas`): `AddSaga<TSaga, TData>`, `SagaConfigurator<TData>`, `SagaEventConfigurator<TData, TMessage>` (`StartsSaga`, `InStates`, `OnUnexpected`), `ISagaHandler<TData, TMessage>`, `SagaContext<TData, TMessage>`, `SagaStates`, `ISagaStore`, `InMemorySagaStore` (`AddAsterInMemorySagaStore`), `TenantId` metadata consistency check (Warning `3403`), `SagaDataTooLargeException` (1 MiB UTF-8 limit), `SagaConcurrencyException` (saga endpoints default to at least 5 retry attempts unless explicitly overridden). *(Note: `AddAsterSagaStore<TDbContext>` and `ConfigureAsterSagaEntities` in `Aster.Messaging.Persistence.EFCore` remain stubbed with `NotImplementedException("Planned: w3-saga-store")` on this branch.)*
- **Performance & Roslyn Source Generators:**
  - `Aster.Mediator` hot-path optimization: `PipelineInvocation<TRequest, TResponse>` (`1 + N` allocations for `N <= 16` behaviors), direct dictionary lookup after first build in `MediatorDispatchCache`, synchronous fast-path for sequential notifications, while keeping `Send`/`Publish` `async` for `ExecutionContext` isolation.
  - `Aster.Mapping` optimization: Tarjan strongly connected component (SCC) detection to inline non-recursive nested maps within node/depth budgets (`InlineNodeBudget = 2000`, `MaxInlineDepth = 8`).
  - `Aster.Mediator.SourceGenerator` (`ASTER1001`–`ASTER1004`, SHA-256 module naming, `AsterGeneratedMediatorModuleAttribute`, `AsterMediatorOptions.UseGeneratedRegistrations`).
  - `Aster.Mapping.SourceGenerator` (`ASTER2001`–`ASTER2010`, `[GenerateMappings]`, `[MapMember]`, `[IgnoreMember]`, `GeneratedMappingSupport`, structural fingerprint `v2`).
- **Documentation & Governance:**
  - DocFX site (`docs/site/docfx.json`, `index.md`, `toc.yml`, and 18 articles covering architecture, transports, reliability, request/reply, sagas, observability, health checks, security, delivery semantics, migration, support policy, and known limitations).
  - `SECURITY.md`, `docs/api/api-review-checklist.md`, `docs/security/security-review-checklist.md`, `docs/release/release-process.md`, `docs/release/signing.md`, and tightened `DocLintTests` (immediate negation check before `exactly-once`) + `DocPresenceTests`.

### Changed
- **Delivery semantics & known duplicate scenarios:**
  - Delivery across all transports is strictly **at-least-once** (ASTER never claims exactly-once delivery; consumers must remain idempotent).
  - **RabbitMQ DLQ `Inspect` / `Requeue`:** `Inspect` rotates entries (`basic.get` + confirmed republish to `<endpoint>.dead-letter` tail + ack), altering DLQ order and potentially duplicating an entry if ack fails after the confirmed copy is written. When `Requeue` to the main queue fails (unroutable/nack/timeout), the transport rotates a confirmed copy back to the DLQ tail and acks the original; if that rotation also fails, closing the channel leaves the broker to requeue the original, incrementing RabbitMQ 4.x quorum `x-delivery-count` (default `delivery-limit` is **20**).
  - **`IDeadLetterObserver` idempotency:** Observers may be invoked more than once for the same `MessageId` (for example, when invoked before stop-token cancellation abandons the message back to the broker, or on crash before dead-letter ACK). Observers must be idempotent keyed by `(MessageId, RedeliveryCount, Reason)`.
- **Mapping (Phase 2 behavioral clarifications & v2 fingerprint):**
  - Case-insensitive member matching (`MappingPlanner` and `Aster.Mapping.SourceGenerator`) now folds **ASCII letters only** (`A–Z`/`a–z`); constructor parameters or properties differing only by non-ASCII casing no longer bind case-insensitively and fall back to default values if defined (or fail configuration validation if unmatched).
  - Enum alias resolution (multiple enum members sharing the same underlying value) deterministically selects the **first declared member in metadata order** (`FieldInfo.MetadataToken`) across both runtime and source generator.
  - Generated mapping structural fingerprint upgraded to **`v2`**, hashing reachable enum member names and underlying values; previously generated maps throw `MappingConfigurationException` ("stale; rebuild") until the declaring project is rebuilt.
- **RabbitMQ:**
  - **Endpoint naming rule (`x.dead-letter`):** Provisioning an endpoint named `<x>.dead-letter` is rejected (`MessagingConfigurationException`) when endpoint `<x>` is already registered because `<x>` reserves `<x>.dead-letter` for its DLQ.
  - **DLQ property allow-list:** Dead-lettering and DLQ `Inspect`/`Requeue`/rotation copy only allow-listed AMQP properties (`MessageId`, `CorrelationId`, `ContentType`, `Type`, `DeliveryMode`, `Timestamp`, and headers) and do not preserve `user_id`, `expiration`, `app-id`, `priority`, or `reply-to`.
- **Kafka:**
  - Added `KafkaContractSkipWhitelist` (`R3-K1`: `Provision_Idempotent_SameSet_NoDuplicateBindings` replaced by `Kafka_Provision_Idempotent_SameSet_NoDuplicateBindings`).
  - Delayed redelivery and broker request/reply are unsupported in v1 (`DelayedRedelivery = false`, `TemporaryEndpoints = false`).
  - Reduced DLQ copies produced on allow-listed size/corrupt errors drop the body (`aster-dlq-body-dropped=true`), preserve only allow-listed headers truncated to 256 characters, and are skipped by `IDeadLetterQueueAdmin.Requeue`.
- **Request/Reply:**
  - `IRequestClient<TRequest, TResponse>.GetResponse` ignores `RequestOptions.MessageId` and always generates a fresh `MessageId` for correlation.
  - `ConsumeContext.Respond` validates `TransportMessage.ReplyTo` against `^aster\.reply\.[0-9a-f]{32}$` and rejects transports without `TemporaryEndpoints`.
- **Persistence diagnostics:**
  - `AsterPersistenceValidationHostedService` logs Warning `3005` when an `AddAsterInbox<TDbContext>` consumer uses a retrying EF Core execution strategy alongside endpoint `MaxAttempts > 1`.

### Fixed
- **RabbitMQ channel-level refusals (old known limitation #1):** Channel-level `403 ACCESS_REFUSED`, `404 NOT_FOUND`, and `406 PRECONDITION_FAILED` on an open connection (`IsChannelLevelRefusal`) now throw `MessagingException` after one channel reset instead of `TransportUnavailableException`, allowing outbox deliveries to dead-letter after `MaxAttempts`.
- **SQL Server database target check (old known limitation #6):** `SqlServerStoreSchemaValidator` now normalizes local `DataSource` aliases (`tcp:`, `,1433`, `.`, `localhost`, `127.0.0.1`, `::1`) and falls back to an asynchronous live probe (`SERVERPROPERTY('ServerName')` and `DB_NAME()`, 10 s timeout, fail-closed, without exposing server or database names).

### Known Limitations
- All items in [docs/site/articles/known-limitations.md](docs/site/articles/known-limitations.md), including:
  - `Aster.Messaging.Persistence.EFCore` (`RuntimeConfigurationInspector`) reads runtime configuration via reflection, which fails open when trimmed with `TrimMode=full`.
  - `Aster.Messaging` is not NativeAOT-compatible in v1 (`MakeGenericType` in runtime startup and request client registration).
  - `Aster.Mediator.SourceGenerator` and `Aster.Mapping.SourceGenerator` require Roslyn 4.14 (`.NET SDK 9.0.300+`).
  - `Aster.Mapping.SourceGenerator` v1 does not emit a dedicated diagnostic when a destination `required` member is satisfied solely by a constructor missing `[SetsRequiredMembers]` (the C# compiler reports `CS9035`).
  - No payload-logging opt-in exists in v1; broker and SQL throughput benchmarks from blueprint §12 are deferred in v1.
  - `AddAsterSagaStore<TDbContext>` and `ConfigureAsterSagaEntities` remain stubbed (`Planned: w3-saga-store`) on this branch.

### Benchmarks
- Comparison and hot-path benchmark harness added (`tests/Benchmarks/Aster.Benchmarks.Comparison`); see [docs/benchmarks/report-p6.md](docs/benchmarks/report-p6.md) (final idle-machine `DefaultJob` numbers to be filled in by Coordinator).

## [0.1.0-preview.1] — Phases 0–5 Foundation

### Added
- Repository foundation: central package management, analyzers (warnings are errors), deterministic builds, multi-target `net8.0`/`net10.0`/`net11.0`, PublicAPI tracking, architecture tests (assembly, csproj, evaluated and transitive dependency graph), CI matrix.
- `Aster.Mediator`: request/response and no-response requests, notifications (sequential / parallel), ordered pipeline behaviors (open and closed), explicit assembly scanning, native `Microsoft.Extensions.DependencyInjection` integration, cached dispatch (no per-call reflection).
- `Aster.Mapping`: convention + explicit mapping (`ForMember`/`MapFrom`/`Ignore`/`ReverseMap`), nested and collection mapping, lossless numeric conversions only, exact-name enum conversions, custom converters, startup validation that reports every error at once, compiled delegates, `MaxDepth` (1..1024) with stack guard.
- `Aster.Messaging.Abstractions`, `Aster.Messaging.Transport.Abstractions`, `Aster.Messaging`: envelope, versioned contract ids, allow-list contract registry, consumers, publish/send, named transports, capability model, static and start-time validation, per-message DI scope, deterministic lifecycle (start barrier, two-phase stop/dispose).
- `Aster.Messaging.Transport.InMemory`: deterministic non-durable transport and the shared transport contract suite.
- Runtime extension points: `ITransportEnvelopePublisher`, `IMessageEnvelopeFactory`, `IConsumeMiddleware`, `AddAsterConsumeMiddleware<T>`, `IMessageBusState` (incl. `GetTransportCapabilities`), `TransportUnavailableException`.
- `Aster.Messaging.Transport.RabbitMQ` (`RabbitMQ.Client` 7): publisher confirms, mandatory routing for send, quorum queues with dead-letter arguments, explicit dead-lettering with reason headers, connection/channel/consumer recovery, `StartupConnectMode`, TLS (TLS 1.2+).
- `Aster.Messaging.Persistence.Abstractions`, `.EFCore`, `.SqlServer`: transactional outbox (`IOutboxPublisher<TDbContext>`) shared by multiple module DbContexts, per-destination deliveries, lease-based atomic claim, dispatcher with backoff, circuit and poison handling, transactional inbox middleware, cleanup store, messaging-schema migrations.
- `samples/Mediator.Sample`, `samples/Mapping.Sample`, `samples/ModularMonolith.Sample` (two modules, outbox → broker → inbox).
- Phases 6–9 scaffolding (Wave 0): projects `Aster.Messaging.Transport.Kafka`, `Aster.Messaging.OpenTelemetry`, `Aster.Messaging.HealthChecks`, `Aster.Mediator.SourceGenerator`, `Aster.Mapping.SourceGenerator` with their test projects; local tools pinned in `.config/dotnet-tools.json` (`microsoft.sbom.dotnettool` `4.1.13`, `docfx` `2.81.0`).

### Changed (behavior)
- `ITransportCapabilities` gains `DelayedRedelivery`, `TemporaryEndpoints` and `MessagingSystem` (source-breaking for external implementers; no API has shipped yet).
- Reserved headers: `aster-*` (case-insensitive), `traceparent` and `tracestate` are rejected in `MessageOptions.Headers` on every transport (`ArgumentException`); `tracestate` is propagated from `Activity.Current`.
- On transport stop, messages that were queued but not yet started are not processed (in-memory: discarded; durable brokers: returned to the broker).
- `MessagingRuntime` disposal never throws: cleanup failures are logged (EventId 2003, exception type only); `StopAsync` still reports cleanup failures as `AggregateException`.
- Outbox dispatcher refuses to start when a transport in the topology has publisher confirms disabled.
