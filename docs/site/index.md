# ASTER Documentation

ASTER is a standalone, clean-room modular .NET library ecosystem distributed as independent NuGet packages under the Apache-2.0 license.

## Ecosystem Overview

- **In-Process Mediation (`Aster.Mediator`, `Aster.Mediator.SourceGenerator`):** Request/response dispatch, sequential or parallel polymorphic notifications, ordered pipeline behaviors, low-allocation hot path, and optional compile-time Roslyn handler discovery.
- **Object Mapping (`Aster.Mapping`, `Aster.Mapping.SourceGenerator`):** Convention and explicit member mapping with eager startup validation, lossless numeric rules, safe enum mapping, `MaxDepth` cycle protection, inline nested maps, and optional compile-time partial mapping methods.
- **Distributed Messaging (`Aster.Messaging.*`):** Allow-list contract registry, named transports (`InMemory`, `RabbitMQ`, `Kafka`), immediate retries and delayed redelivery, dead-letter observers and admin tooling, transactional EF Core / SQL Server outbox and inbox with `NotBefore` scheduling, broker request/reply, stateful sagas, BCL `ActivitySource`/`Meter` instrumentation, OpenTelemetry integration, and readiness health checks.

## Target Frameworks and Status

- Runtime packages target `net8.0`, `net10.0` (recommended LTS baseline), and `net11.0` (STS). `.NET 8` is **compatibility-only** because Microsoft support for .NET 8 ended on 2026-11-10.
- Source generator packages target `netstandard2.0` (`IsRoslynComponent=true`) and require Roslyn 4.14 (`.NET SDK 9.0.300+`).
- Delivery semantics are **at-least-once** across every transport; ASTER never claims exactly-once delivery.

## Start Here

- [Getting Started](articles/getting-started.md) — install packages and wire Mediator, Mapping, or Messaging.
- [Mediator](articles/mediator.md) and [Mapping](articles/mapping.md) — in-process building blocks and [Source Generators](articles/source-generators.md).
- [Messaging Runtime](articles/messaging.md) — contracts, consumers, endpoints, middleware, and lifecycle.
- [Delivery Semantics](articles/delivery-semantics.md) and [Known Limitations](articles/known-limitations.md) — explicit guarantees and boundaries.
- [Support Policy](articles/support-policy.md) and [Migration Guide](articles/migration-guide.md) — version lifecycle and upgrades.
