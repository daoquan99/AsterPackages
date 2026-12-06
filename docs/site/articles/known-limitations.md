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

- **Separate publish/consume connections (`SeparateConsumerConnection = true`):** By default, each `RabbitMqTransport` instance opens **2** broker connections (`-publish` and `-consume`), doubling broker `max-connections` usage (`2 × instances`) compared to `1.0.0-rc.2`; set `SeparateConsumerConnection = false` to share a single connection. Durable consumers pause automatically when publish is down, `connection.blocked` (with `1 s`–`8 s` flap hysteresis), or publish-confirm times out (preventing infrastructure DLQs) and resume on recovery/unblock in both connection modes (`Degraded` `"durable-consumer-paused"` while paused with open connections), while temporary reply consumers stay attached.
- **Post-recovery channel & batcher recreation (ADR-035 N1):** Consumer connections disable client consumer topology recovery (`TopologyRecoveryFilter { ConsumerFilter = _ => false }`), and transport recovery replaces each consumer's prior `IChannel` and `ChannelAckBatcher` to regain cumulative `basic.ack(multiple: true)` batching; unacknowledged deliveries on the prior channel are redelivered once (`+1` `x-delivery-count`).
- **Default prefetch & client memory budget (`R11-01` & `ConsumerPrefetchMemoryBudgetBytes`):** When `PrefetchCount` is `null`, durable quorum queues target `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` and temporary exclusive reply queues target `Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)`; when `ConsumerPrefetchMemoryBudgetBytes` (`256 MiB` default; `null` disables cap) is set, the target is capped at `(int)Math.Clamp(budget / MaxMessageSizeBytes, 1L, ushort.MaxValue)`, and both budgeted and uncapped modes enforce a `concurrency` floor (`Math.Clamp(Math.Max(..., concurrency), 1, ushort.MaxValue)`), keeping worst-case budgeted client buffer at `max(budget, concurrency * MaxMessageSizeBytes)`. Configure `MaxMessageSizeBytes`, `ConsumerPrefetchMemoryBudgetBytes`, or explicit `PrefetchCount` (`1..65535`) to tune per-endpoint buffering.
- **`PublisherChannelCount` & `channel_max` (`R11-03`):** Each publisher slot serializes `BasicPublishAsync` confirms (`1` in-flight publish per channel). `PublisherChannelCount` supports **`1..128`** (default preserved at `Math.Clamp(Environment.ProcessorCount, 1, 16)` to limit broker AMQP channel growth); ensure broker `channel_max` exceeds `PublisherChannelCount + 2` (DLQ slots) `+ 1` (provisioning/admin)—`Start` logs Warning `4020` if `PublisherChannelCount + 2 > ChannelMax`. Multi-hop or high-concurrency single-publish workloads (`> 16` concurrent callers) should tune `PublisherChannelCount` (e.g., `32` or `64`). Single-channel `BasicPublishAsync` pipelining is deferred to **`1.0.0-rc.4`** and requires passing all 5 mandatory safety/verification gates: (1) RED test first, (2) channel reset handling when multiple publishes are pending (all pending publishes fail cleanly, never recording false confirms), (3) preserving `_declaredExchanges` cache correctness (Phase 10 P1 bug), (4) an integration test killing the channel mid-publish, and (5) independent concurrency review.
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
- **Unclean leader election replay:** When a broker unclean leader election truncates a partition log below an active rewind target, `PartitionWorker` clears the stale target once the seek is confirmed (`seekConfirmed`) and resumes from the new leader's offset, which can replay up to the entire retained partition (at-least-once).
- **Contract test exclusions (R3-K1):** Kafka shares the transport contract suite with an explicit whitelist of features inapplicable to Kafka's log/offset model (delayed redelivery, temporary request/reply endpoints, arbitrary `Requeue`, full-body DLQ inspect).

## Persistence (`EFCore`, `SqlServer`, `PostgreSQL`, and `MongoDB`)

- **Single `messaging` schema & EF Core 8 migration lock:** Persistence entities target a single `messaging` schema and require coordinated schema migration; EF Core 8 migration locking assumes single-process or externally serialized DDL execution.
- **`AddOutboxDeliverySequence` schema migration locks:** Upgrading from `1.0.0-rc.2` adds an IDENTITY `Sequence` column and rebuilds `IX_OutboxDeliveries_Claim`, acquiring `Sch-M` on SQL Server and `ACCESS EXCLUSIVE` + `SHARE` locks on PostgreSQL (`OutboxDeliveries`); purge old `Published` rows and apply during a maintenance window on large tables.
- **ADR-037 Inbox `SaveChangesAsync` skip for read-only consumers:** `InboxConsumeMiddleware<TDbContext>` skips post-`next()` `SaveChangesAsync()` when `ChangeTracker.HasChanges()` is `false`, so `ISaveChangesInterceptor` hooks do not fire for no-change messages unless the consumer calls `SaveChangesAsync()` explicitly.
- **`PublisherConfirms` fail-closed:** Requiring confirms without broker confirmation fails dispatch rather than assuming success.
- **Trimming caveat (`TrimMode=full`):** `RuntimeConfigurationInspector` in `Aster.Messaging.Persistence.EFCore` uses reflection to inspect retry execution strategies; publishing with `TrimMode=full` can fail open and suppress **Warning `3005`**.
- **MongoDB Replica Set, TTL validation (`3609`), and non-UUID `_id` poison docs (`3613`):** MongoDB persistence requires a Replica Set or `mongos` (`3601`), fails fast if an existing TTL index definition mismatches (`3609`), excludes non-`binData` `_id` outbox documents directly in Step 1 (`_id: { $type: "binData" }`) and skips non-UUID `binData` `_id` documents with a rate-limited Warning (`3613`, counting skip events per 30 s cooldown), and applies `DuplicateCheck` globally across `AddAsterMongoInbox` consumers.
- **`NotBefore` clock skew (EF Core):** Delayed outbox visibility on SQL Server/PostgreSQL relies on synchronized host/database clocks via `TimeProvider` (MongoDB evaluates `$$NOW` server-side).
- **SQL Server cleanup under `READ_COMMITTED_SNAPSHOT` OFF:** `SqlServerMessagingCleanupStore.DeletePublishedOlderThan` materializes up to `batchSize` candidate IDs and re-evaluates delivery eligibility on `DELETE` (relying on atomic message+delivery insertion and terminal `Published` state); if a concurrent row is filtered out during recheck, the returned count can be below `batchSize` (deferring any remaining batches to the next sweep interval), and enabling `READ_COMMITTED_SNAPSHOT` remains recommended to avoid reader/writer lock blocking and `READ COMMITTED` index-scan anomalies.

## Source Generators & Mapping

- **Roslyn `4.14` minimum:** `Aster.Mediator.SourceGenerator` and `Aster.Mapping.SourceGenerator` require Roslyn `4.14+` (`.NET SDK 9.0.300+` / VS `17.14+`).
- **`Aster.Mapping.SourceGenerator` `required` + constructor caveat:** In v1, the generator does not emit a dedicated diagnostic when a destination `required` member is bound through a constructor that lacks `[SetsRequiredMembers]`; compilation fails directly with C# compiler error **`CS9035`**.
- **`Aster.Mapping` behavioral rules:** Case-insensitive matching is ASCII-only, enum alias precedence follows first-declared metadata order, and generated mappings require `v2` fingerprint rebuilds after upgrading from `0.1.0-preview.1`.

## Observability & Benchmarks

- **No payload-logging opt-in:** Payload body logging is intentionally disabled in v1 to protect PII and secrets; telemetry records identifiers and diagnostic tags only.
- **Throughput benchmark scope:** `docs/benchmarks/report-p6.md`, `report-p10.md`, and `report-p11.md` cover single-machine microbenchmarks and single-workstation Docker load measurements; distributed multi-node cluster capacity testing remains out of scope for v1.
