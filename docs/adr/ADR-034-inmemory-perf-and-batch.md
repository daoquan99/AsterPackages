# ADR-034: InMemory Transport Hot-Path & Native Batch Optimization

**Status:** Accepted (2026-12-03, Phase 10 W5)

## Context

Benchmarking `Aster.Benchmarks.Messaging` (ADR-030) revealed two performance gaps on the `InMemoryTransport` + `MessagingRuntime` path:

1. **Single-message publish→consume latency & allocations (A1/B1):** Baseline `DefaultJob` measured ~49.2 µs and ~2.2 KB/op (vs. ~14.5 µs for Wolverine `BufferedInMemory` CLR pass-through), even though STJ serialization + deserialization accounted for only ~1.2 µs (A4). Profiling traced the overhead to:
   - Unconditional async state machines on synchronous channel writes (`PublishCore`/`SendCore`), `MessagingRuntime.PublishAsync`/`SendAsync`, `InMemoryTransportConsumer.ProcessMessageAsync`, and the no-telemetry consume path (`HandleIncomingAsync` → `ProcessDeliveryAsync` → `InvokeAttemptAsync`).
   - Redundant per-message heap allocations: empty `Dictionary<string, string>` instances in both `BuildOutgoingEnvelope` and `InMemoryTransport.CloneAndExtractReplyHeaders`, `DeliveryState`, eager `ContextualPublishEndpoint` / `ContextualSendEndpointProvider`, `TransportPublishResult`, and per-layer middleware closure delegates.
   - Repeated locks and validation work: `lock (_gate)` in `GetTransportForPublish`, three contract lookups per consume (`Registry.TryGetByName`, `AllowedContracts.Contains`, `Invokers.TryGetValue`), two lookups per publish, re-validating constant serializer `ContentType` MIME tokens and runtime-generated `MessageId`/`MessageType` strings, and scalar control-character loops.
2. **InMemory `PublishBatch` slower than single `Publish` loop (A2):** `InMemoryTransport.InMemoryTransportPublisher` did not implement `ITransportBatchPublisher`, so `PublishBatchAsync` allocated intermediate arrays/`HashSet` and fell back to 100 sequential `Publish` calls (each re-acquiring `_gate`, re-looking up bindings, and allocating `TransportPublishResult`/`TransportBatchResult`).

## Decision

1. **Native `ITransportBatchPublisher` on `InMemoryTransport`:**
   - `InMemoryTransportPublisher` implements `ITransportBatchPublisher`, acquiring `_gate` once per batch, caching resolved contract/destination targets across consecutive homogeneous items, renting `ArrayPool<ResolvedBatchTarget>` buffers, caching immutable `TransportBatchResult` instances for `(Confirmed: true, Routed: true/false)`, and using `Channel.Writer.TryWrite` on the fast path with async `PublishBatchSlowAsync` fallback for backpressure or shutdown.
   - `MessagingRuntime.PublishBatchAsync` adds a fixed-transport overload for `RuntimePublishEndpoint`, builds `TransportBatchItem[]` directly when telemetry is disabled, lazily allocates `seenMessageIds` only when caller-supplied `MessageId` values are present, and reuses valid `TransportBatchResult[]` returned by native batch publishers without copying.
2. **Zero-state-machine synchronous fast paths (preserving `AllowSynchronousContinuations = false`):**
   - `InMemoryTransport.PublishCore`/`SendCore` and `ProcessMessageAsync` complete synchronously via `TryWrite` and `Task.IsCompletedSuccessfully` without allocating async state machines when not suspended.
   - `AllowSynchronousContinuations` on `EndpointQueue.Channel` remains `false` so `Publish`/`Send`/`PublishBatch` never execute consumer handlers inline on the publisher stack and fan-out/concurrency semantics remain unchanged.
   - `MessagingRuntime` adds lock-free `Volatile` started-state fast-path checks in `GetTransportForPublish`, synchronous fast paths for `PublishAsync`/`SendAsync`/`HandleIncomingAsync`/`ProcessDeliveryNoTelemetryAsync`/`InvokeAttemptAsync` (disposing `AsyncServiceScope` via `DisposeAsync()` and awaiting only when incomplete), and a single `MiddlewareRunner` replacing recursive per-layer closures.
3. **Allocation and validation trimming without relaxing invariants:**
   - Reuse `FrozenDictionary<string, string>.Empty` (`EmptyHeaders`) when no headers are present; lazily allocate `ContextualPublishEndpoint`/`ContextualSendEndpointProvider` in `DefaultConsumeContext<TMessage>`; avoid `DeliveryState` allocation when telemetry is disabled.
   - Replace `EndpointBinding` 3-way contract checks with a single `TryResolveContract` (`SingleContract` field comparison when bound to 1 contract, `FrozenDictionary` otherwise); use `Registry.TryGetByType` first on publish; cache validated serializer `ContentType` reference; use vectorized `SearchValues<char>` in `EnvelopeValidation`.
   - Keep `Body.ToArray()` isolation on `InMemoryTransport` delivery, per-message DI scope creation, retry/redelivery/DLQ semantics, and all-or-nothing batch validation before transport emission.

## Consequences

- `ITransportEnvelopeBatchPublisher.SupportsNativeBatch("inmemory")` now returns `true`.
- Local `--job short` reference measurements show substantial reductions in both allocation (~2.16 KB → ~1.59 KB on A1/B1; ~1.80 KB → ~1.17 KB/msg on A2) and latency (~49–50% drop on A2 `PublishBatch_100`). Note that `IBatchPublishEndpoint.PublishBatch` must validate all batch items before publishing item 0, so in single-consumer A2 `PublishBatch_100` cannot overlap envelope serialization with message 0 consumption the way `SinglePublish_100` does; official idle-machine `DefaultJob` numbers will be measured by the Coordinator.
- No public API signatures were changed (`PublicAPI.Unshipped.txt` unchanged).
