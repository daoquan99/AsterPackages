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

> **Status: `1.0.0` (GA / stable).** All core features for `1.0.0` are merged, public APIs are locked in `PublicAPI.Shipped.txt` across all 21 runtime libraries (`PublicAPI.Unshipped.txt` header-only), and the ecosystem follows Semantic Versioning 2.0.0 from `1.0.0` onward (breaking changes only in `2.0`): `Aster.Mediator` and `Aster.Mapping` (with Roslyn source generators), `Aster.Messaging` runtime (batch publish, retries, delayed redelivery, DLQ admin, request/reply, sagas), four transports (`InMemory`, `RabbitMQ` with separate publish/consume connections, publisher confirm pipelining `MaxInFlightPublishesPerChannel`, ack batching, `ConsumerPrefetchMemoryBudgetBytes`, and connection-block consumer pausing; `Kafka` with bounded `PartitionQueueCapacity`; and `Redis` Streams), provider-neutral `Aster.Messaging.Persistence` (background outbox dispatcher configured via `OutboxDispatcherOptions`, SQL Server-ordered outbox IDs, and bounded mark-published retry), EF Core persistence (`SqlServer` & `PostgreSql` with `OutboxDelivery.Sequence`, `OUTPUT 1`/`RETURNING 1` inbox, and `READ COMMITTED` SQL cleanup fix), EF Core-free Dapper persistence (`Dapper`, `Dapper.SqlServer`, `Dapper.PostgreSql`), EF Core-free MongoDB persistence (`ix_claim_v2`, TTL mismatch validation, `IMongoConsumeSession`), optional `Newtonsoft.Json` serializer, OpenTelemetry, HealthChecks, and SBOM/license/package-smoke/perf-regression scripts and workflows. Verification for `1.0.0` is complete:
- Phase 12 benchmark and soak report: [`docs/benchmarks/report-p12.md`](docs/benchmarks/report-p12.md).
- 1-hour SQL Server outbox soak with 0 lost / 0 duplicate messages and no memory growth: appendix of the same report.
- Phase 13 Dapper raw ADO.NET hot-path optimization and allocation reduction ([`report-p13.md`](docs/benchmarks/report-p13.md)), plus observability and reliability refinements with no public API changes (see the [CHANGELOG](CHANGELOG.md)).
- Integration tests pass on all three target frameworks.
- NuGet package metadata (repository and project URLs, SourceLink commit metadata, package icon, family tags, and per-package NuGet README links) is configured.
- Packages are published to `nuget.org` under the **`AsterPackages`** organization only through [`.github/workflows/release.yml`](.github/workflows/release.yml) using OIDC Trusted Publishing after maintainer approval (`1.0.0` is ready for publishing via the release workflow and is not yet published to `nuget.org`).
- Post-publish follow-ups (after `1.0.0` is live on `nuget.org`): enable per-project `PackageValidationBaselineVersion` (`1.0.0`) on runtime libraries, and optionally enable author code signing in [`.github/workflows/sign.yml`](.github/workflows/sign.yml) once a signing certificate is provisioned (`nuget.org` applies repository signing automatically).

## Target frameworks

- Runtime packages target `net8.0`, `net10.0`, and `net11.0`:
  - **.NET 10 (LTS) is the recommended baseline.**
  - **.NET 11 (STS)** is supported.
  - **`net8.0` is compatibility-only.** Microsoft support for .NET 8 ended on 2026-11-10, and ASTER cannot provide runtime security servicing for it.
- NuGet automatically selects the closest compatible build for each application, so these three builds also cover newer runtimes:

  | Application runs on | ASTER build used | Status |
  |---|---|---|
  | .NET 8 | `net8.0` | Supported (compatibility-only) |
  | .NET 9 | `net8.0` | Works. .NET 9 itself reached end of support on 2026-11-10 |
  | .NET 10 | `net10.0` | **Recommended** |
  | .NET 11 | `net11.0` | Supported |
  | .NET 12 and later | `net11.0` | Works without changes. A dedicated `net12.0` build is planned for a 1.x minor release after .NET 12 GA |
  | .NET 7 and earlier | — | Not supported (out of Microsoft support) |

- Framework-aligned dependencies are pinned per target framework:

  | Dependency | `net8.0` | `net10.0` | `net11.0` |
  |---|---|---|---|
  | EF Core | `8.0.34` | `10.0.15` | `11.0.0` |
  | `Npgsql` / Npgsql EF | `8.0.x` | `10.0.4` | `11.0.0` |
  | `Microsoft.Data.SqlClient` | `5.1.9` | `6.1.7` | `7.1.1` |
  | `Microsoft.Extensions.*` | `10.0.15` | `10.0.15` | `11.0.0` |

  Independent client libraries (`RabbitMQ.Client`, `Confluent.Kafka`, `MongoDB.Driver`, `StackExchange.Redis`, `Dapper`, `OpenTelemetry`, `Newtonsoft.Json`) use one minimum version across all frameworks. Applications may upgrade them to newer minor or patch versions without waiting for an ASTER release.

  Whether a third-party type appears in an ASTER public API determines what a breaking major release of that library means for you:

  | Package group | Third-party types in public API | Effect of a breaking major of the library |
  |---|---|---|
  | RabbitMQ, Kafka and Redis transports; SQL Server and PostgreSQL drivers; Dapper | None | Absorbed inside the adapter package. ASTER can ship it as a minor release |
  | `Aster.Messaging.Persistence.MongoDb` | `MongoDB.Driver.IClientSessionHandle` | May require a new major of that package |
  | `Aster.Messaging.Serialization.NewtonsoftJson` | `Newtonsoft.Json.JsonSerializerSettings` | May require a new major of that package |
  | `Aster.Messaging.OpenTelemetry` | OpenTelemetry provider builders | May require a new major of that package |
- If a .NET 9 or .NET 12 application uses a newer EF Core major (9 or 12) than the ASTER build it consumes, the EF Core persistence packages run against that newer EF Core. This combination is not tested.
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

All numbers come from a single workstation (i7-13700H, pinned P-cores). They describe relative standing only; they are not production capacity claims. A result is claimed only when min–max ranges do not overlap within the same measurement session. The full cross-library and version summary is in [report-p13.md §7](docs/benchmarks/report-p13.md).

| Area | ASTER | Compared with |
|---|---|---|
| Mediator `Publish`, 2 handlers | **33.6 ns / 48 B** | MediatR 94.5 ns / 440 B; Mediator (martinothamar) 57.8 ns / 88 B; MassTransit 3.09 µs |
| Mediator `Send`, no behavior | **32.0 ns** / 168 B | MediatR 51.8 ns; Mediator 37.6 ns |
| Mediator `Send`, 2 behaviors | 86.4 ns / 392 B | Mediator **71.2 ns**; MediatR 122 ns |
| Mapping (source-generated) | Same tier as Mapperly / Mapster.Tool | 2–8× faster than AutoMapper |
| RabbitMQ C2: two hops + mediator | **3,928 msg/s**, p50 59 ms, 0 duplicates | MassTransit 2,999 msg/s (p50 2.1 s); Wolverine 3,495 msg/s (48 duplicates) |
| RabbitMQ end-to-end, default settings | **28,654 msg/s** | 6× rc.3 |
| Outbox drain, PostgreSQL | Dapper **6,121 msg/s** | EF Core 2,772 msg/s (2.2×) |
| Dapper single enqueue (client side) | **677 ns / 2.2 KB** | rc.4 1,784 ns / 8.3 KB; EF Core 7.7 µs |

Reports by phase:

- **Phase 13 (`1.0.0`):** [docs/benchmarks/report-p13.md](docs/benchmarks/report-p13.md) — Dapper hot paths on raw ADO.NET, A/B against `1.0.0-rc.4` (BenchmarkDotNet and real SQL Server/PostgreSQL), root cause and fix of a SQL Server claim allocation regression, and a cross-library summary.
- **Phase 12 (`1.0.0-rc.4`):** [docs/benchmarks/report-p12.md](docs/benchmarks/report-p12.md) — RabbitMQ default prefetch, publisher pipelining C1/C2 against MassTransit and Wolverine, Dapper vs EF Core on real databases, outbox ID A/B, and the 1-hour SQL Server soak.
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

The package version comes from `<Version>` in [`Directory.Build.props`](Directory.Build.props), currently `1.0.0`. Packages left in `artifacts/` from an earlier pack keep their old version until you pack again.

To produce a package with another version without editing the source, pass the version explicitly:

```bash
dotnet pack Aster.slnx -c Release -p:AsterReleaseBuild=true -p:Version=1.0.0 -o artifacts/1.0.0-local
```

`release.yml` uses the same mechanism through its `version` input. Never push such a local build to a public feed; see [release-process.md](docs/release/release-process.md).

## License

[Apache-2.0](LICENSE). ASTER is an original clean-room implementation (see [NOTICE](NOTICE) and ADR-003).

What Apache-2.0 means in practice:
- Free for commercial and closed-source use. No license key, no fees.
- You may modify and redistribute ASTER, provided you keep the `LICENSE` and `NOTICE` files and mark the files you changed.
- The license includes an express patent grant from contributors. That grant ends if you sue over patents in ASTER.
- It does not grant rights to the ASTER name or trademarks.
- The software is provided "as is", without warranty.

Third-party dependencies keep their own licenses.
ASTER is the project name for the `Aster.*` NuGet packages published under the `AsterPackages` NuGet organization.


## Disclaimer and Limitation of Liability

ASTER is open-source software distributed under the Apache License, Version 2.0.

### No Warranty

ASTER is provided on an **"AS IS" and "AS AVAILABLE"** basis, without warranties or conditions of any kind, express or implied, to the maximum extent permitted by applicable law.

The ASTER contributors make no guarantees regarding:

- Software reliability, availability, or uninterrupted operation.
- Accuracy, correctness, or suitability for any particular purpose.
- Compatibility with every .NET application, runtime, database, or infrastructure environment.
- Freedom from bugs, defects, vulnerabilities, or security issues.
- Prevention of data loss, message loss, service interruption, or system failures.

### Limitation of Liability

To the maximum extent permitted by applicable law, the ASTER contributors shall not be liable for any claims, damages, or other liability arising from, out of, or in connection with the software or its use, modification, or distribution.

This includes, without limitation, direct, indirect, incidental, special, or consequential damages, loss of data, loss of profits, business interruption, or system failures.

### User Responsibilities

Users are solely responsible for:

- Evaluating the suitability of ASTER for their intended use.
- Testing and validating the software before deploying it to production.
- Implementing appropriate security, monitoring, backup, and disaster recovery measures.
- Reviewing third-party dependencies and their applicable licenses.
- Ensuring that their use of ASTER complies with applicable laws and regulations.

### No Professional or Operational Guarantee

ASTER is an infrastructure library, not a managed service or a substitute for professional security, compliance, or architectural review.

Unless expressly agreed in a separate written agreement, no service-level agreement (SLA), guaranteed support response time, or production availability commitment is provided.

### Applicable License

This disclaimer does not replace or modify the Apache License, Version 2.0.

Nothing in this notice excludes or limits any liability or rights that cannot be excluded or limited under applicable law.

See [LICENSE](LICENSE) for the complete Apache License, Version 2.0.