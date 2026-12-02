# Messaging Benchmarks (`Aster.Benchmarks.Messaging`)

Micro-benchmarks for ASTER Messaging (`A1`–`A4`) and separate-process in-memory comparison benchmarks (`B1`–`B2`) against `MassTransit` 8.5.12 and `WolverineFx` 6.67.0 (`+ WolverineFx.RuntimeCompilation` 6.67.0). See [ADR-030](../../../docs/adr/ADR-030-messaging-benchmarks.md).

> **Scope & interpretation rules (`ADR-030` §R1, §2.6):**
> - **Separate process per framework:** Every `B1*` and `B2*` framework class builds and hosts only one framework in `[GlobalSetup]` so BenchmarkDotNet executes each framework in its own process.
> - **Whole-process allocation (`B/op`) + noise floor:** BenchmarkDotNet `[MemoryDiagnoser]` reports process-wide allocations for the iteration (`[GcServer(false)]`, `[GcConcurrent(false)]`, explicit `[InvocationCount(..., unrollFactor: 1)]`). Every class includes a `NoiseFloor` benchmark.
> - **Single-op in-process latency vs broker throughput:** `B1`/`B2` measure single-message in-process latency and must **not** be compared to `C1`/`C2` RabbitMQ load throughput.
> - **A3 `EnvelopeBuild`:** Measures pure ASTER CPU/allocation for `IMessageEnvelopeFactory` + no-op `IOutboxStore`. It is **not** comparable to other frameworks and is **not** real database outbox cost (see `outbox.sqlserver.*`, `outbox.postgresql.*`, `outbox.mongodb.*` in `Aster.LoadHarness`).
> - **A4 `NewtonsoftJsonMessageSerializer`:** Wave 1 covers `System.Text.Json` reflection vs `System.Text.Json` source generation (with counting `IJsonTypeInfoResolver` + negative control). The `Newtonsoft.Json` case is added in Wave 2 (`w4c-load-compare`) after `w4c-newtonsoft` merges.

## Benchmark Suites

| Suite | Class | What is measured | Notes |
|---|---|---|---|
| **A1** | `A1AsterInMemoryBenchmarks` | ASTER `InMemoryTransport` publish -> consume 1 message | Uses library `InMemoryTransport` (`aster_inmemory`), per-op `TaskCompletionSource(RunContinuationsAsynchronously)` |
| **A2** | `A2AsterBatchBenchmarks` | `IBatchPublishEndpoint.PublishBatch` (100) vs 100 x `IPublishEndpoint.Publish` | `OperationsPerInvoke = 100` (reports ns/msg and B/msg) |
| **A3** | `A3AsterEnvelopeBuildBenchmarks` | `IMessageEnvelopeFactory.Create` + no-op `IOutboxStore.MarkPublished` | Pure ASTER CPU/alloc only; not comparable to competitors or real outbox |
| **A4** | `A4AsterSerializerBenchmarks` | `SystemTextJsonMessageSerializer` reflection vs `A4JsonSerializerContext` source-gen (~200 B & ~2 KB) | Counting `IJsonTypeInfoResolver` + unregistered type negative control; byte-for-byte parity |
| **B1** | `B1AsterInProcessBenchmarks`, `B1MassTransitInProcessBenchmarks`, `B1WolverineInProcessBenchmarks` | In-process publish -> consume 1 message (`Default` & `ForceSerialize`) | Wolverine `ForceSerialize` is **N/A** (local queues pass CLR objects directly) |
| **B2** | `B2AsterMediatorWorkflowBenchmarks`, `B2MassTransitMediatorWorkflowBenchmarks`, `B2WolverineMediatorWorkflowBenchmarks` | 3-step workflow: consume `OrderPlaced` -> mediator `ReserveStock` -> publish `StockReserved` -> final handler | MassTransit B2 uses **2 stack MassTransit** (InMemory bus + `IScopedMediator`) |

## Semantic Differences (`ADR-030` R30-7, §2.4)

| Dimension | ASTER (`InMemoryTransport` + `Aster.Mediator`) | MassTransit 8.5.12 (`UsingInMemory` + `IScopedMediator`) | WolverineFx 6.67.0 (`LocalQueue` `BufferedInMemory`) |
|---|---|---|---|
| **In-memory serialization (Default)** | **Yes** — always serializes JSON envelope (`application/json`) via `SystemTextJsonMessageSerializer` and deserializes on consume | **Yes** — `UsingInMemory` always serializes envelope (`application/vnd.masstransit+json`) via `SystemTextJsonMessageSerializer` and deserializes on consume (Note: B2 step 2 `AddMediator` passes CLR objects in-memory) | **No** — `LocalQueue` (`BufferedInMemory`) passes CLR object instances in memory (`Envelope.Data` length = 0); no JSON serialization on local queue path |
| **In-memory serialization (`ForceSerialize` variant)** | **Yes** — explicit `SystemTextJsonMessageSerializer` registration (identical JSON wire format) | **Yes** — explicit `ConfigureJsonSerializerOptions(...)` on `UsingInMemory` (identical STJ envelope format) | **N/A** — Wolverine `LocalQueue` has no built-in configuration to force envelope serialization on in-process local queues |
| **Default serializer** | `System.Text.Json` (`JsonSerializerDefaults.Web`, camelCase, allow-listed contracts via `[AsterMessage]`) | `System.Text.Json` (`application/vnd.masstransit+json` MassTransit envelope wrapper) | `System.Text.Json` (when transport serialization applies; bypassed on `LocalQueue`) |
| **DI scope per message** | **Yes** — consumer resolved inside an isolated `IServiceScope` per message; B2 `Aster.Mediator.IMediator` is `Scoped` with `Transient` request handler | **Yes** — receive endpoint creates a consume DI scope and `ConsumeContext` per message; B2 uses `IScopedMediator` bound to the consume scope (**2 stack MassTransit**) | **Yes** — Wolverine runtime creates an internal `MessageContext` and scoped handler execution per message via generated handler chain |
| **Dispatch & codegen mechanism** | Channel-backed `InMemoryTransport` + `MessagingRuntime` consumer invoker; B2 step 2 uses `Aster.Mediator.SourceGenerator` compile-time registration (`GeneratedModuleUseCount == 1`, `ReflectionScanCount == 0`) | Compiled MassTransit receive-endpoint green pipes (`UsingInMemory`) + `IScopedMediator` request client (`CreateRequestClient`) in B2 | Runtime Roslyn codegen (`TypeLoadMode.Dynamic` + `WolverineFx.RuntimeCompilation`) warmed up in `[GlobalSetup]` before measurement; `DisableConventionalDiscovery()` + explicit `IncludeType<...>()` + `[WolverineIgnore]` on ASTER/MassTransit handlers |
| **Explicit concurrency (`= 1`)** | `e.ConcurrentMessageLimit = 1` on every endpoint | `cfg.ConcurrentMessageLimit = 1` and `e.ConcurrentMessageLimit = 1` on every receive endpoint | `MaximumParallelMessages(1)` on every `BufferedInMemory` local queue and `AllLocalQueues(...)` |
| **Default retry / redelivery (and benchmark setting)** | Default: `ExponentialBackoffRetryPolicy` (disabled in benchmarks: `DefaultRetry.MaxAttempts = 1`, `DefaultRedelivery.Intervals.Clear()`) | Default: no message retry on `UsingInMemory` unless `UseMessageRetry` is configured (none configured in benchmarks) | Default: built-in error policies/retries possible (disabled in benchmarks via `opts.Policies.OnAnyException().Discard()`) |
| **Topology & routing** | Explicit consumer + endpoint registration (`AddConsumer`, `ConfigureEndpoint`); no auto-discovery of external types | Explicit consumer + `ReceiveEndpoint` configuration (`UsingInMemory` in-memory exchanges/queues; `UsingInMemory` is not a production broker transport) | `DisableConventionalDiscovery()` + `DisableConventionalLocalRouting()`, explicit `LocalQueue(...)` and `PublishMessage<T>().ToLocalQueue(...)` |
| **Persistence, telemetry, health checks** | No persistence registered; `Telemetry.Enabled = false`; `NullLoggerFactory`; no health check hosted services | No outbox/saga; no OTel listener; `RemoveHealthCheckRegistrations`; `NullLoggerFactory` | `DisableAllWolverineMessagePersistence()` (`NullMessageStore`, zero `IMessageStore`); `DurabilityAgentEnabled = false`; `Heartbeat.Enabled = false`; `TelemetryEnabled(false)`; `LogLevel.None` policies + `NullLoggerFactory` |
| **B2 3-step mediator stack** | `IConsumer<OrderPlaced>` -> `Aster.Mediator.IMediator.Send<StockReservation>` -> `context.PublishEndpoint.Publish(StockReserved)` | **2 stack MassTransit:** InMemory `IConsumer<OrderPlaced>` -> `IScopedMediator.CreateRequestClient<ReserveStock>()` -> `context.Publish(StockReserved)` | `HandleAsync(OrderPlaced)` -> `IMessageBus.InvokeAsync<StockReservation>` -> `bus.PublishAsync(StockReserved)` |

## Verification & Smoke Commands

```powershell
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Messaging -- --verify-parity
dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Messaging -- --job dry --filter *
pwsh eng/scripts/bench.ps1 -Project Aster.Benchmarks.Messaging -Job dry -Filter * -Label smoke
```
