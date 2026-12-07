# ADR-041: Outbox Native-Batch Chunking & Kafka Drain Throughput

**Status:** Accepted (2026-12-03, Phase 10 W5)

## Context

End-to-end Kafka throughput (`kafka.e2e`, `batch-size=100`, `linger.ms=5`, `lz4`) measured `38.6k–41.9k msg/s` at commit `d24af85`, whereas `outbox.sqlserver.kafka` (`--outbox-concurrency 8 --outbox-batch 100`) either stalled under host SQL contention (~23.7k–23.8k) or drained at only `~438 msg/s` (~228 s for 100,000 messages) compared to `outbox.sqlserver.rabbitmq` at `1,187.1 msg/s` (84.24 s).

Controlled instrumentation (`ASTER_LOAD_DIAG_LOG`, `ASTER_LOAD_NO_CONSUMER`, debug EventIds `2421` and `3065`) isolated the bottleneck:

1. **Consumer health (`KafkaTransportConsumer`, EventId `2421`):**
   - Clean baseline run (`105,000` consumed = `5,000` warmup + `100,000` measured): `seeks=0`, `rejected=0`, `nativePauses=3`, `nativeResumes=4`, `storedOffsets=105,000`.
   - `ASTER_LOAD_NO_CONSUMER=1` (seed + SQL dispatcher only, no Kafka consumer): Seed `49.06 s`, Drain `242.30 s` (`412.7 msg/s`), confirming that consumer prefetch/seek/backpressure was **not** limiting throughput.

2. **Dispatcher native-batch chunking (`OutboxDispatcher`, EventId `3065`):**
   - `OutboxDispatcher.RunNativeBatchTransportAsync` previously computed `chunkLimit = Math.Min(ctx.Concurrency, TransportBatch.MaxItems)`.
   - With `--outbox-concurrency 8` and `--outbox-batch 100`, every 100-item claim was fractured into **`13` sequential `PublishBatch` chunks of `<= 8` items** per pass.
   - Across 1,000 passes (`outbox.sqlserver.kafka`, clean host): `claim=13.7 ms` avg (`p50=11.1 ms`), **`publish=203.5 ms` avg (`p50=200.7 ms`, 89.2% of pass duration)**, `mark=10.6 ms` avg (`p50=8.9 ms`), `total=228.1 ms`.
   - With `ProducerLinger` unset (Confluent/librdkafka default `linger.ms=5`, `acks=all`, idempotent producer) across 6 partitions, each sequential 8-item chunk paid a separate ~15.6 ms linger + broker ack round-trip (`13 × ~15.6 ms ≈ 203 ms`). Even on RabbitMQ, `chunks=13` added sequential publish-confirm round-trips (`84.24 s` drain).

3. **SQL Server container host contention (environmental note):**
   - Earlier timeouts around `~23,700–23,800` coincided with concurrent Docker Testcontainers suites saturating the host while the SQL Server load container pinned `CpusetCpus="0-1"`: SQL `seed` inflated from `42.22 s` to `189.01–209.06 s`, `SOS_WORK_DISPATCHER` waits jumped from `8,413` to `950,947`, `claim`/`mark` rose to `101.8–109.8 ms` / `43.5–81.0 ms`, and SQL CPU stayed at `97–177%` until `MarkPublishedBatch` exceeded its `5 s` completion timeout. On an idle Docker host, SQL Server CPU remained `5.6–12.7%` during drain and `seed` consistently finished in `42–45 s`.

## Decision

1. **Decouple native-batch chunk size from `MaxPublishConcurrency` in `OutboxDispatcher.RunNativeBatchTransportAsync`:**
   - Use `TransportBatch.MaxItems` (`1000`) as `chunkLimit` instead of `Math.Min(ctx.Concurrency, TransportBatch.MaxItems)`.
   - Reserve `Math.Min(chunk.Count, ctx.Concurrency)` permits from `ctx.InFlightPermits` (`SemaphoreSlim(concurrency, concurrency)`) per chunk so chunks larger than `MaxPublishConcurrency` never deadlock on permit acquisition while preserving global multi-transport concurrency throttling.
   - Keep chunks strictly sequential per transport, preserving intra-chunk claim order for `PartitionKey` and tracking `failedKeys` so any key `K` failing mid-chunk prevents subsequent chunks in the same pass from publishing later items with key `K` (`R10-1`, releasing unstarted items without incrementing `AttemptCount`).

2. **Retain zero-payload `LogLevel.Debug` diagnostics:**
   - Keep EventId `2421` (`KafkaTransportConsumer` counters: consumed, empty/EOF polls, accepted/rejected, seeks, pauses/resumes, stored offsets) and EventId `3065` (`OutboxDispatcher` pass claim/publish/mark/release/total ms and chunk count), gated behind `LogLevel.Debug` with no payload logging.

## Consequences

- **Throughput (100,000 messages, 512 B payload, idle Docker host, 2 CPU / 2 GiB containers):**
  - `outbox.sqlserver.kafka` (`--outbox-concurrency 8 --outbox-batch 100`, 3 runs):
    - **Before:** `438.3 msg/s` (`228.16 s` drain, `42.22 s` seed; `chunks=13`, `publish=203.5 ms` avg).
    - **After:** Run 1 `2,361.0 msg/s` (`42.36 s` drain, `42.91 s` seed), Run 2 `2,448.4 msg/s` (`40.84 s` drain, `42.64 s` seed), Run 3 `2,341.4 msg/s` (`42.71 s` drain, `42.65 s` seed) — **5.4× speedup** (`0` duplicates, `0` missing; `publish` dropped from `203.5 ms` to `17.9 ms` avg across `chunks=1`).
  - `outbox.sqlserver.rabbitmq` (`--outbox-concurrency 8 --outbox-batch 100`, 1 run):
    - **Before:** `1,187.1 msg/s` (`84.24 s` drain, `45.38 s` seed).
    - **After:** **`2,623.5 msg/s`** (`38.12 s` drain, `44.82 s` seed) — **2.2× speedup**.
  - `kafka.e2e` (`--publish-mode batch --batch-size 100 --kafka-linger-ms 5 --kafka-compression lz4`, 1 run):
    - **`35,243.5 msg/s`** (`0` duplicates, `0` missing, `p50=40.13 ms`, `p99=82.30 ms`), no regression.
- **Specification delta vs. `tech-design-p10.md` §4.3 & §R1:**
  - Native-batch `chunkLimit` follows `TransportBatch.MaxItems` (`1000`) rather than `min(MaxPublishConcurrency, TransportBatch.MaxItems)`. `MaxPublishConcurrency` (`C`) acts as the semaphore permit budget rather than a cap on in-flight items within a single native-batch chunk (which holds up to `min(BatchSize, 1000)` items per claim, reserving `min(chunk.Count, C)` permits).
  - **Ordering / `R10-1` failure blast radius:** When an item fails with a retryable/reschedule error mid-chunk, subsequent items with the same `PartitionKey` **within the same chunk** may still publish (the `R10-1` contract guarantees claim order only for consecutive successes); the intra-chunk blast radius therefore increases from `<= C - 1` to `<= chunk` (up to `TransportBatch.MaxItems`), while subsequent chunks skip and release remaining items for that key without attempt penalty.
  - **`PublishTimeout` applies to the full chunk:** A single `PublishTimeout` deadline governs the entire native-batch chunk of up to `min(BatchSize, 1000)` items. Configure `(BatchSize * averagePayloadBytes) / availableBandwidth < PublishTimeout` (while maintaining `PublishTimeout * 2 < LeaseDuration`).

## Rejected Alternatives

- **Changing `KafkaTransport` default `ProducerLinger` (`null` -> `0`):** Rejected because `ProducerLinger` intentionally defaults to unset (`KafkaThroughputTests` verifies `cfg.LingerMs` is null unless configured) and forcing `linger.ms=0` penalizes single-publish batching under concurrent producers.
- **Splitting chunks whenever a `PartitionKey` repeats or running parallel chunks per transport:** Rejected because 1-key or 4-key workloads (`seq % 4`) would collapse chunk sizes back down to 1–4 items (`O(N)` round-trips), while running multiple chunks in parallel on the same transport violates `PartitionKey` ordering and `failedKeys` guarantees across chunks without adding extra synchronization complexity.

## Phase 12 Addendum: Permit Release & Mark Outcome Telemetry Trade-offs

- **Releasing `InFlightPermits` before DB completion I/O:** Both `RunNativeBatchTransportAsync` and `RunKeyLaneAsync` release `InFlightPermits` in an inner `finally` block **before** running `MarkPublishedBatch`, `Reschedule`, or `MarkDeadLettered`, eliminating cross-transport and cross-lane head-of-line stalling behind bounded SQL mark retries (up to `LeaseDuration - safetyMargin`).
  - **Trade-off under flaky SQL:** Unrelated transports and key-lanes continue acquiring permits and publishing while another worker is retrying SQL completion, which widens the potential at-least-once duplicate window if mark persistence ultimately fails and leases expire. Furthermore, concurrent database mark calls are bounded by the active dispatcher worker count (up to `C` key-lane workers per non-native-batch transport plus one worker per native-batch transport) rather than strictly `C`.
- **`mark_outcome_unknown` (`Information`, EventIds `3066`/`3067`):** When a `MarkPublished`/`MarkPublishedBatch` retry returns not-found after an earlier timed-out or interrupted attempt (`IsUnknownMarkOutcome`), the dispatcher records `outcome="mark_outcome_unknown"` at `Information` instead of `lease_lost` (`Warning`). This avoids false-alarm lease-loss warnings when the timed-out attempt actually committed on the server, with the documented trade-off that a real lease loss following a timed-out attempt (where another worker reclaimed and processed the delivery before retry) is logged at `Information` rather than `Warning`.
