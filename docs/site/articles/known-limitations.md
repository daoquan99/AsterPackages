# Known Limitations

This page summarizes verified architectural boundaries, transport constraints, and v1 limitations across ASTER packages so teams can evaluate fit before production rollout.

## Delivery & Runtime Core

- **At-least-once only:** ASTER does **not** provide exactly-once delivery on any transport. Consumers and `IDeadLetterObserver` implementations must be idempotent (see [Delivery Semantics](delivery-semantics.md)).
- **`IDeadLetterObserver` duplicate invocations:** `IDeadLetterObserver` may be invoked more than once for the same `MessageId` (including before shutdown cancellation abandons a message); key deduplication by `(MessageId, RedeliveryCount, Reason)`.
- **No NativeAOT for `Aster.Messaging`:** `Aster.Messaging` relies on `Type.MakeGenericType` for dynamic handler/envelope dispatch and is **not** NativeAOT-compatible in v1. (`Aster.Mediator` and `Aster.Mapping` offer source-generator packages to minimize runtime reflection, subject to the Mapping SG caveat below.)
- **`RequestOptions.MessageId` ignored:** Outbound `MessageId` values supplied on `RequestOptions` are currently ignored; `RequestReplyCoordinator` generates request IDs internally.
- **`Respond` temporary reply endpoints only:** `ConsumeContext.Respond` requires transports where `ITransportCapabilities.TemporaryEndpoints` is `true` (`InMemory` and `RabbitMQ`).
- **No dedicated fault response channel:** `RequestTimeoutException` stops caller waiting without cancelling remote handler work, and there is no out-of-band fault response transport channel in v1.

## Transports

### `Aster.Messaging.Transport.InMemory`

- **Non-durable:** All queued messages, delayed redelivery timers, and in-flight work are lost when the process stops.
- **Shutdown wait limit:** `DisposeAsync` waits at most `30` seconds for active work before tearing down.

### `Aster.Messaging.Transport.RabbitMQ`

- **Consumer cancel timeout:** Shutdown sends `basic.cancel` with a `2` second timeout before closing broker channels; channel closes may continue in the background.
- **Quorum `delivery-limit` & DLQ rules:** Quorum queues enforce a default `delivery-limit` of `20`. Queue/exchange naming rejects collisions with `.dead-letter` (`x.dead-letter`), and `Requeue` rotates to tail rather than calling `BasicNack(requeue: true)` on quorum DLQs (if tail rotation fails, delivery count increases by `1`).
- **Oversized reject-to-DLX behavior:** Oversized messages rejected to DLX trigger RabbitMQ `x-death` metadata semantics.
- **DLQ `Inspect` rotation & allow-list properties:** Inspecting DLQ messages via rotation can reorder messages and risk duplicate delivery on ack failure. Returned/inspected properties use an allow-list and omit `UserId`, `Expiration`, `AppId`, `Priority`, and `ReplyTo`.
- **No broker jitter on retry TTL queues:** RabbitMQ retry queues use fixed TTL expiration without broker-side random jitter.

### `Aster.Messaging.Transport.Kafka`

- **No delayed redelivery (`DelayedRedelivery = false`):** Kafka transport supports immediate in-process retries only in v1; scheduled retry tiers are rejected at validation.
- **No request/reply (`TemporaryEndpoints = false`):** Request/reply is not supported over Kafka in v1.
- **`DeliveryCount` across restarts:** `DeliveryCount` reflects in-process `Seek` retries while running; after a rebalance or process restart, `DeliveryCount` resets to `1`.
- **Reduced DLQ representation:** Kafka DLQ messages drop the original payload body and carry only allow-listed headers truncated to `256` characters. Consequently, `Requeue` skips reduced Kafka DLQ entries.
- **Fixed `auto.offset.reset=earliest`:** New consumer groups start from `earliest`; configuring custom offset reset policies via ASTER options is not exposed in v1.
- **Contract test exclusions (R3-K1):** Kafka shares the transport contract suite with an explicit whitelist of features inapplicable to Kafka's log/offset model (delayed redelivery, temporary request/reply endpoints, arbitrary `Requeue`, full-body DLQ inspect).

## Persistence (`EFCore` & `SqlServer`)

- **Single `messaging` schema & EF Core 8 migration lock:** Persistence entities target a single `messaging` schema and require coordinated schema migration; EF Core 8 migration locking assumes single-process or externally serialized DDL execution.
- **`PublisherConfirms` fail-closed:** Requiring confirms without broker confirmation fails dispatch rather than assuming success.
- **Trimming caveat (`TrimMode=full`):** `RuntimeConfigurationInspector` in `Aster.Messaging.Persistence.EFCore` uses reflection to inspect retry execution strategies; publishing with `TrimMode=full` can fail open and suppress **Warning `3005`**.
- **Saga store persistence stubbed on base branch:** Until `w3-saga-store` merges, `AddAsterSagaStore<TDbContext>` and `ConfigureAsterSagaEntities` throw `NotImplementedException`; only `InMemorySagaStore` is functional on the current branch.
- **`NotBefore` clock skew:** Delayed outbox visibility relies on synchronized host/database clocks via `TimeProvider`.

## Source Generators & Mapping

- **Roslyn `4.14` minimum:** `Aster.Mediator.SourceGenerator` and `Aster.Mapping.SourceGenerator` require Roslyn `4.14+` (`.NET SDK 9.0.300+` / VS `17.14+`).
- **`Aster.Mapping.SourceGenerator` `required` + constructor caveat:** In v1, the generator does not emit a dedicated diagnostic when a destination `required` member is bound through a constructor that lacks `[SetsRequiredMembers]`; compilation fails directly with C# compiler error **`CS9035`**.
- **`Aster.Mapping` behavioral rules:** Case-insensitive matching is ASCII-only, enum alias precedence follows first-declared metadata order, and generated mappings require `v2` fingerprint rebuilds after upgrading from `0.1.0-preview.1`.

## Observability & Benchmarks

- **No payload-logging opt-in:** Payload body logging is intentionally disabled in v1 to protect PII and secrets; telemetry records identifiers and diagnostic tags only.
- **Throughput benchmark scope:** `docs/benchmarks/report-p6.md` covers in-process `Aster.Mediator` and `Aster.Mapping` benchmarks (`DefaultJob` run pending Coordinator execution); full multi-node broker (`RabbitMQ`/`Kafka`) and SQL Server throughput benchmarks are deferred from the v1 benchmark report.
