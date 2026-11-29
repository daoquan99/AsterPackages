# ASTER

ASTER is a modular .NET ecosystem made of independent NuGet packages. It is free to use and needs no license key.

| Package | What it does |
|---|---|
| `Aster.Mediator` | In-process request/response, notifications and pipeline behaviors |
| `Aster.Mapping` | Convention-based and explicit object mapping with startup validation and compiled delegates |
| `Aster.Messaging.Abstractions` | Message envelope, contracts, consumer and publish/send abstractions |
| `Aster.Messaging.Transport.Abstractions` | Transport provider contracts and capability model |
| `Aster.Messaging` | Runtime: named transports, endpoint topology, consumer activation |
| `Aster.Messaging.Transport.InMemory` | Deterministic in-memory transport for tests and local development |

> **Status: `0.1.0-preview.1`. This is pre-release and the API may change.** The release covers Phases 0–3 of the
> [technical blueprint](ASTER-Technical-Blueprint-v1.md). The RabbitMQ transport, EF Core/SQL Server Outbox/Inbox,
> retries and OpenTelemetry are planned but **not implemented yet**. Do not use ASTER in production yet.

## Target frameworks

The packages target `net8.0`, `net10.0` and `net11.0`.

- **.NET 10 (LTS) is the recommended baseline.**
- `net8.0` builds are **compatibility-only**. Microsoft support for .NET 8 ended on 2026-11-10, and ASTER cannot provide runtime security servicing.

## Honest semantics

- Messaging is **at-least-once**. ASTER never claims exactly-once delivery. Consumers must be idempotent.
- The InMemory transport is **not durable**. Messages that are still queued or in flight are lost when it stops. It is not a production replacement for a broker.
- `TenantId` in the message envelope is **metadata, not authorization**. Consumers must validate tenant access themselves.
- Payloads are never logged. Deserialization only targets contracts that are registered explicitly in the allow-list.

## Quick start

See `samples/Mediator.Sample` and `samples/Mapping.Sample`, and the API docs in `docs/specs/aster/tech-design.md`.

## Build

```bash
dotnet build Aster.slnx -c Release   # warnings are errors
dotnet test  Aster.slnx -c Release   # net8.0, net10.0, net11.0
dotnet pack  Aster.slnx -c Release -o artifacts
```

## License

[Apache-2.0](LICENSE). ASTER is an original clean-room implementation (see [NOTICE](NOTICE) and ADR-003).
"ASTER" is a provisional working name and has not been cleared as a trademark or NuGet package ID.
