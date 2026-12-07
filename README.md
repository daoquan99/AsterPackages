# ASTER

ASTER is a modular .NET ecosystem made of independent NuGet packages. It is free to use under Apache-2.0 and needs no license key.

## Packages

| Package | Target Frameworks | What it does |
|---|---|---|
| `Aster.Mediator` | `net8.0;net10.0;net11.0` | In-process request/response, sequential/parallel notifications, ordered pipeline behaviors, low-allocation dispatch |
| `Aster.Mediator.SourceGenerator` | `netstandard2.0` (analyzer) | Compile-time Roslyn handler registration module and reflection-free dispatcher factory (`ASTER1001`–`ASTER1004`) |
| `Aster.Mapping` | `net8.0;net10.0;net11.0` | Convention and explicit object mapping, startup validation, compiled delegates, inline nested maps, `MaxDepth` cycle guard |
| `Aster.Mapping.SourceGenerator` | `netstandard2.0` (analyzer) | Compile-time Roslyn partial mapping generator with structural fingerprint `v2` (`ASTER2001`–`ASTER2010`) |
| `Aster.Messaging.Abstractions` | `net8.0;net10.0;net11.0` | Message envelope, contracts, consumer, publish/send, batch publish, retry/redelivery/DLQ, and request/reply abstractions |
| `Aster.Messaging.Transport.Abstractions` | `net8.0;net10.0;net11.0` | Transport provider contracts, capabilities, native batch publishing, redelivery scheduler, health probe, and DLQ admin contracts |
| `Aster.Messaging` | `net8.0;net10.0;net11.0` | Runtime: named transports, topology, allow-list registry, batch publish, retry/redelivery pipeline, DLQ admin facade, request/reply, sagas, BCL telemetry |
| `Aster.Messaging.Transport.InMemory` | `net8.0;net10.0;net11.0` | Deterministic, non-durable transport with native batch, `FakeTimeProvider`-friendly timers, DLQ admin, temporary endpoints, and shared contract suite |
| `Aster.Messaging.Transport.RabbitMQ` | `net8.0;net10.0;net11.0` | RabbitMQ transport (`RabbitMQ.Client` 7.3.0): separate publish/consume connections, confirm pipelining, ack batching, quorum queues, TTL retry queues, DLQ admin, TLS 1.2+ |
| `Aster.Messaging.Transport.Kafka` | `net8.0;net10.0;net11.0` | Apache Kafka transport (`Confluent.Kafka` 2.16.0): per-partition ordering, bounded partition prefetch, batch publish, explicit DLQ topic, health probe, TLS/SASL |
| `Aster.Messaging.Transport.Redis` | `net8.0;net10.0;net11.0` | Redis Streams transport (`StackExchange.Redis` 3.4.35): consumer groups, PEL claim/heartbeat, `PublishBatch` pipeline, `noeviction` probe, safe `MINID` trim, explicit DLQ |
| `Aster.Messaging.Persistence.Abstractions` | `net8.0;net10.0;net11.0` | Outbox/inbox store, `IOutboxBatchStore`, `IOutboxAdmin`, `InboxDuplicateCheck`, `IMessagingCleanupStore`, and `ISagaCleanupStore` contracts |
| `Aster.Messaging.Persistence` | `net8.0;net10.0;net11.0` | Provider-neutral background outbox dispatcher (configured via `OutboxDispatcherOptions`, `AddAsterOutboxDispatcher`) with zero EF Core dependency |
| `Aster.Messaging.Persistence.EFCore` | `net8.0;net10.0;net11.0` | Transactional outbox/inbox/saga store for EF Core module DbContexts (`AsterStoreDialect`), batch enqueue, `NotBefore` scheduling, and background cleanup service |
| `Aster.Messaging.Persistence.SqlServer` | `net8.0;net10.0;net11.0` | SQL Server EF Core outbox/inbox/saga store, lease claim, `IOutboxAdmin`, deadlock 1205 retry, cleanup, and `messaging`-schema migrations |
| `Aster.Messaging.Persistence.PostgreSql` | `net8.0;net10.0;net11.0` | PostgreSQL EF Core outbox/inbox/saga store (`FOR UPDATE SKIP LOCKED`, `unnest` batch mark, `bytea` saga concurrency, `40P01`/`40001` retry, migrations) |
| `Aster.Messaging.Persistence.Dapper` | `net8.0;net10.0;net11.0` | EF Core-free Dapper persistence core (`Dapper` 2.1.100): `IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, saga store, cleanup, and schema initializer contracts |
| `Aster.Messaging.Persistence.Dapper.SqlServer` | `net8.0;net10.0;net11.0` | SQL Server Dapper outbox/inbox/saga store (`SqlBulkCopy`, `UPDLOCK/READPAST` claim, `OUTPUT 1` inbox, `rowversion` saga, opt-in DDL initializer, EF schema parity) |
| `Aster.Messaging.Persistence.Dapper.PostgreSql` | `net8.0;net10.0;net11.0` | PostgreSQL Dapper outbox/inbox/saga store (`COPY BINARY`, `FOR UPDATE SKIP LOCKED` claim, `unnest` mark, `ON CONFLICT RETURNING 1` inbox, `bytea` saga, opt-in DDL initializer, EF schema parity) |
| `Aster.Messaging.Persistence.MongoDb` | `net8.0;net10.0;net11.0` | MongoDB persistence (`MongoDB.Driver` 3.14.1, zero EF Core): replica-set transactions, `ix_claim_v2`, `IMongoConsumeSession`, `MongoSagaStore`, and TTL retention |
| `Aster.Messaging.Serialization.NewtonsoftJson` | `net8.0;net10.0;net11.0` | Optional `Newtonsoft.Json` (`13.0.4`) `IMessageSerializer` adapter (`UseNewtonsoftJson`, `AllowListSerializationBinder`, `MaxDepth = 64`) |
| `Aster.Messaging.OpenTelemetry` | `net8.0;net10.0;net11.0` | `TracerProviderBuilder` and `MeterProviderBuilder` helpers wiring `Aster.Messaging` and `Aster.Messaging.Persistence` |
| `Aster.Messaging.HealthChecks` | `net8.0;net10.0;net11.0` | ASP.NET Core readiness health checks (`AddAsterMessaging` and `AddAsterOutbox`) |

Installing a package only pulls in what it needs. For example, `Aster.Mediator` does not bring in RabbitMQ, Kafka, Redis, EF Core, Dapper, MongoDB, OpenTelemetry, or Mapping. Architecture tests enforce this dependency graph. Source generator packages are analyzer-only development dependencies (`analyzers/dotnet/cs`) with no `lib/` output.

> **Status: `1.0.0-rc.4` (pre-GA release candidate).** All core features for `1.0.0-rc.4` are merged and public APIs are locked in `PublicAPI.Shipped.txt` across all 21 runtime libraries (`PublicAPI.Unshipped.txt` header-only): `Aster.Mediator` and `Aster.Mapping` (with Roslyn source generators), `Aster.Messaging` runtime (batch publish, retries, delayed redelivery, DLQ admin, request/reply, sagas), four transports (`InMemory`, `RabbitMQ` with separate publish/consume connections, publisher confirm pipelining `MaxInFlightPublishesPerChannel`, ack batching, `ConsumerPrefetchMemoryBudgetBytes`, and connection-block consumer pausing; `Kafka` with bounded `PartitionQueueCapacity`; and `Redis` Streams), provider-neutral `Aster.Messaging.Persistence` (background outbox dispatcher configured via `OutboxDispatcherOptions`, SQL Server-ordered outbox IDs, and bounded mark-published retry), EF Core persistence (`SqlServer` & `PostgreSql` with `OutboxDelivery.Sequence`, `OUTPUT 1`/`RETURNING 1` inbox, and `READ COMMITTED` SQL cleanup fix), EF Core-free Dapper persistence (`Dapper`, `Dapper.SqlServer`, `Dapper.PostgreSql`), EF Core-free MongoDB persistence (`ix_claim_v2`, TTL mismatch validation, `IMongoConsumeSession`), optional `Newtonsoft.Json` serializer, OpenTelemetry, HealthChecks, and SBOM/license/package-smoke/perf-regression scripts and workflows. Pending before `1.0.0` GA: Phase 12 benchmark/soak verification report (`docs/benchmarks/report-p12.md`), repository URLs and `PackageValidationBaselineVersion` activation after initial feed publish, NuGet package ID/trademark clearance, and signed release publishing.

## Target frameworks

- Runtime packages target `net8.0`, `net10.0`, and `net11.0`:
  - **.NET 10 (LTS) is the recommended baseline.**
  - **.NET 11 (STS)** is supported.
  - **`net8.0` is compatibility-only.** Microsoft support for .NET 8 ended on 2026-11-10, and ASTER cannot provide runtime security servicing for it.
- EF Core and `Microsoft.Extensions.*` packages resolve per target framework (`net8.0` uses EF Core `8.0.34`; `net10.0` uses `10.0.15`; `net11.0` uses `11.0.0`).
- Source generator packages (`Aster.Mediator.SourceGenerator` and `Aster.Mapping.SourceGenerator`) target `netstandard2.0` and require **Roslyn 4.14** (`.NET SDK 9.0.300+` or Visual Studio 17.14+).

## Honest semantics

- **At-least-once delivery:** Messaging is **at-least-once** across every transport. ASTER never claims exactly-once delivery, so consumers must be idempotent. The transactional inbox suppresses duplicates for committed message processing.
- **Single-DbContext outbox transactions:** The outbox commits business data and outbox rows in **one** module `DbContext` transaction. Two `DbContext` instances do not share a transaction, even when targeting the same database.
- **Non-durable InMemory transport:** When `InMemoryTransport` stops, queued messages, pending redelivery timers, and in-flight work are lost.
- **`TenantId` is metadata, not authorization:** `MessageEnvelope.TenantId` and `SagaInstance.TenantId` / `SagaContext.TenantId` provide informational metadata and saga consistency checking; applications must enforce authentication and authorization independently.
- **Privacy and allow-list deserialization:** Message payloads, user headers, secrets, and consumer/SQL/Kafka exception messages are never logged or traced. Deserialization only resolves contracts explicitly registered via `[AsterMessage]` / `IMessageContractRegistry`.

## Known limitations

- **RabbitMQ:**
  - If the broker hangs on shutdown, `basic.cancel` times out after 2 s. Channel closing continues in the background after `Stop` returns.
  - Oversized messages (`> MaxMessageBytes`) are rejected without requeue so the broker dead-letter exchange routes the original payload intact; the rejection reason appears only in `x-death`.
  - Quorum queues in RabbitMQ 4.x apply a default `delivery-limit` of 20. Repeated shutdown abandons or failed DLQ rotation fallbacks increment broker delivery attempts toward that limit.
  - Registering an endpoint named `<x>.dead-letter` is rejected when endpoint `<x>` is already registered (because `<x>` reserves `<x>.dead-letter`).
  - `IDeadLetterQueueAdmin.Inspect` rotates messages (`basic.get` + confirmed republish to the DLQ tail + ack), which changes DLQ order and can duplicate an entry if a crash occurs between publish and ack. DLQ copies retain only allow-listed AMQP properties (`MessageId`, `CorrelationId`, `ContentType`, `Type`, `DeliveryMode`, `Timestamp`, and headers), omitting `UserId`, `Expiration`, `AppId`, `Priority`, and `ReplyTo`.
  - Delayed redelivery uses deterministic per-queue TTLs with **no** broker-side jitter (jitter applies only to immediate in-process retries).
- **Kafka:**
  - Delayed redelivery (`DelayedRedelivery = false`) and broker request/reply (`TemporaryEndpoints = false`) are not supported in v1; configuring either fails startup with `UnsupportedTransportCapabilityException`.
  - Consumer `DeliveryCount` is always `1` (except in-process `Seek` redeliveries) because Kafka does not maintain a broker delivery counter; after a crash, redelivered records report `DeliveryCount = 1`.
  - When producing to `<endpoint>.dead-letter` fails with an allow-listed payload/corrupt error (`MsgSizeTooLarge`, `RecordListTooLarge`, `InvalidRecord`, `InvalidMsg`), Kafka transport emits a reduced copy with an empty body (`aster-dlq-body-dropped=true`) and allow-listed headers truncated to 256 characters; `IDeadLetterQueueAdmin.Requeue` skips reduced copies.
- **Request/reply:**
  - `RequestOptions.MessageId` is ignored by `IRequestClient<,>.GetResponse`; the runtime always generates a fresh `MessageId` for correlation.
  - `ConsumeContext.Respond` only sends to validated `aster.reply.<32hex>` temporary reply endpoints and is rejected on transports with `TemporaryEndpoints = false`.
- **Persistence & Sagas:**
  - The outbox dispatcher requires `PublisherConfirms == true` on **every** transport in the topology (fails closed).
  - Messaging-schema migrations support only the `messaging` schema. On EF Core 8, concurrent `MigrateAsync` calls across replicas are not serialized by a migration lock—run migrations once from a single process.
  - `Aster.Messaging.Persistence.EFCore` inspects runtime retry and telemetry configuration via reflection (`RuntimeConfigurationInspector`), which fails open under `TrimMode=full` trimming.
- **InMemory:**
  - `InMemoryTransportConsumer.DisposeAsync` waits at most 30 s for handlers that ignore cancellation.
- **AOT, Trimming, and Source Generators:**
  - `Aster.Messaging` uses `MakeGenericType` at startup/request-client registration and is not NativeAOT-compatible in v1.
  - Source generators require Roslyn 4.14 (`.NET SDK 9.0.300+`).
  - `Aster.Mapping.SourceGenerator` v1 does not emit a dedicated generator diagnostic when a destination `required` member is satisfied solely by a constructor lacking `[SetsRequiredMembers]` (the C# compiler reports `CS9035`).
- **Observability & Benchmarks:**
  - There is no opt-in payload logging in v1.
  - Distributed multi-node cluster throughput benchmarks remain out of scope in v1; see [docs/benchmarks/README.md](docs/benchmarks/README.md) for single-workstation microbenchmark and Docker load harness methodology and results.

## Benchmarks

- **Phase 11 (`1.0.0-rc.3`):** [docs/benchmarks/report-p11.md](docs/benchmarks/report-p11.md) — Load Harness with P-core affinity (`rabbitmq.e2e` prefetch sweep `64..1024`, `outbox.*.enqueue-batch`, `inbox.sqlserver`, `kafka.e2e`), Messaging BDN (5 runs), `Newtonsoft.Json` `A4`, C1/C2 RabbitMQ comparisons (`MassTransit` / `Wolverine`), and Cold Start / Mediator micro-optimizations.
- **Phase 10 (`1.0.0-rc.2`):** [docs/benchmarks/report-p10.md](docs/benchmarks/report-p10.md) — Load Harness (`RabbitMQ`, `Kafka`, `Redis`, `SQL Server`, `PostgreSQL`, `MongoDB`), Messaging BDN (`A1`–`A4`, `B1`–`B2`, 5 runs), Mediator (`ResolveOnce`, `ScopePerRequest`, `Foundatio`, `Wolverine`), Mapping (7 scenarios), and Cold Start (index at [docs/benchmarks/README.md](docs/benchmarks/README.md)).
- **Phase 6–9 (`1.0.0-rc.1`):** [docs/benchmarks/report-p6.md](docs/benchmarks/report-p6.md) (baseline captured at [docs/benchmarks/baseline-bbf02f4](docs/benchmarks/baseline-bbf02f4/README.md); Mediator comparison section is superseded by `report-p10.md` per ADR-024).

## Documentation

- **Vietnamese User Guide (Hướng dẫn tiếng Việt):** [docs/guide/README.md](docs/guide/README.md) — step-by-step local build, project integration, usage examples, packaging, and benchmarks.
- **Docs site (DocFX):** [docs/site/index.md](docs/site/index.md) — build locally with `dotnet tool run docfx docs/site/docfx.json --warningsAsErrors`.
- **Support policy:** [docs/site/articles/support-policy.md](docs/site/articles/support-policy.md)
- **Migration guide:** [docs/site/articles/migration-guide.md](docs/site/articles/migration-guide.md)
- **Security policy & checklist:** [SECURITY.md](SECURITY.md), [docs/security/security-review-checklist.md](docs/security/security-review-checklist.md)
- **API review & release docs:** [docs/api/api-review-checklist.md](docs/api/api-review-checklist.md), [docs/release/release-process.md](docs/release/release-process.md), [docs/release/signing.md](docs/release/signing.md)
- **Changelog:** [CHANGELOG.md](CHANGELOG.md)

## Samples

```bash
dotnet run --project samples/Mediator.Sample
dotnet run --project samples/Mapping.Sample
dotnet run --project samples/ModularMonolith.Sample -- --help   # see samples/ModularMonolith.Sample/README.md
```

## Build and test

```bash
dotnet build Aster.slnx -c Release                                # warnings are errors
dotnet test  Aster.slnx -c Release                                # net8.0, net10.0, net11.0; integration tests need Docker
dotnet pack  Aster.slnx -c Release -o artifacts
dotnet tool run docfx docs/site/docfx.json --warningsAsErrors
```

## License

[Apache-2.0](LICENSE). ASTER is an original clean-room implementation (see [NOTICE](NOTICE) and ADR-003).
"ASTER" is a provisional working name and has not been cleared as a trademark or NuGet package ID.
