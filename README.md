# ASTER

ASTER is a modular .NET ecosystem made of independent NuGet packages. It is free to use and needs no license key.

| Package | What it does |
|---|---|
| `Aster.Mediator` | In-process request/response, notifications and pipeline behaviors |
| `Aster.Mapping` | Convention-based and explicit object mapping with startup validation and compiled delegates |
| `Aster.Messaging.Abstractions` | Message envelope, contracts, consumer and publish/send abstractions |
| `Aster.Messaging.Transport.Abstractions` | Transport provider contracts and capability model |
| `Aster.Messaging` | Runtime: named transports, endpoint topology, consumer activation |
| `Aster.Messaging.Transport.InMemory` | Deterministic, non-durable transport for tests and local development |
| `Aster.Messaging.Transport.RabbitMQ` | RabbitMQ transport (RabbitMQ.Client 7) |
| `Aster.Messaging.Persistence.Abstractions` | Outbox/inbox store contracts |
| `Aster.Messaging.Persistence.EFCore` | Transactional outbox/inbox for EF Core module DbContexts, dispatcher |
| `Aster.Messaging.Persistence.SqlServer` | SQL Server store, atomic lease-based claim, messaging-schema migrations |

Installing a package only pulls in what it needs. For example, `Aster.Mediator` does not bring in RabbitMQ, EF Core or
Mapping. Architecture tests enforce this.

> **Status: `0.1.0-preview.1`. This is pre-release and the API may change.** It covers Phases 0–5 of the
> [technical blueprint](ASTER-Technical-Blueprint-v1.md). Phases 6–9 are not implemented yet. These are retry/redelivery
> policies, OpenTelemetry, health checks, a hosted cleanup service, a second transport, sagas and the 1.0 hardening work.
> The blueprint's 1.0 criteria are not complete, so do not treat this release as production-ready.

## Target frameworks

The packages target `net8.0`, `net10.0` and `net11.0`.

- **.NET 10 (LTS) is the recommended baseline.**
- `net8.0` is **compatibility-only**. Microsoft support for .NET 8 ended on 2026-11-10, and ASTER cannot provide runtime
  security servicing for it.
- EF Core packages are resolved per target framework: net8.0 uses 8.0.34, net10.0 uses 10.0.15, net11.0 uses 11.0.0.

## Honest semantics

- Messaging is **at-least-once**. ASTER never claims exactly-once delivery, so consumers must be idempotent. The inbox
  removes duplicates for committed processing.
- The outbox commits business data and outbox rows in **one** module DbContext transaction. Two DbContexts do not share
  a transaction, even when they use the same connection string.
- InMemory is **not durable**. When it stops, queued and in-flight messages are lost. A confirmed publish on InMemory
  only means the message was accepted, not that it was processed.
- `TenantId` in the envelope is **metadata, not authorization**.
- Payloads are never logged. Deserialization only targets explicitly registered contracts (allow-list).

## Known limitations (preview)

- RabbitMQ: if the broker hangs, `basic.cancel` gives up after 2 s. Oversized messages are dead-lettered by the broker,
  so the reason only appears in `x-death`. Channel close continues in the background after `Stop` returns. A
  channel-level `AlreadyClosedException` (for example, a user with configure but no write permission) is treated as
  "transport unavailable". The message is retried without losing data, but it never moves to the dead-letter queue.
- Quorum queues in RabbitMQ 4.x have a default delivery limit of 20.
- The outbox dispatcher requires publisher confirms on **every** transport in the topology, so it fails closed. The
  check that the store and the module DbContext point at the same database compares DataSource and InitialCatalog as
  strings: `localhost` and `.` count as different.
- `InMemoryTransportConsumer.DisposeAsync` waits at most 30 s for handlers that ignore cancellation.
- Messaging-schema migrations support only the `messaging` schema. On EF 8, concurrent `MigrateAsync` from several
  replicas is not locked, so run migrations once from a single process.

## Samples

```bash
dotnet run --project samples/Mediator.Sample
dotnet run --project samples/Mapping.Sample
dotnet run --project samples/ModularMonolith.Sample -- --help   # see samples/ModularMonolith.Sample/README.md
```

## Build and test

```bash
dotnet build Aster.slnx -c Release   # warnings are errors
dotnet test  Aster.slnx -c Release   # net8.0, net10.0, net11.0; integration tests need Docker
dotnet pack  Aster.slnx -c Release -o artifacts
```

## License

[Apache-2.0](LICENSE). ASTER is an original clean-room implementation (see [NOTICE](NOTICE) and ADR-003).
"ASTER" is a provisional working name and has not been cleared as a trademark or NuGet package ID.
