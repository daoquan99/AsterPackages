# ADR-036: Transactional Outbox Batch Enqueue (`EnqueueBatchAsync`)

**Status:** Accepted (2026-12-03, Phase 11 W2)

## Context

In `1.0.0-rc.2`, outbox enqueue throughput measured `1.4k–2.6k msg/s` (`outbox.sqlserver.enqueue`, `outbox.postgresql.enqueue`, `outbox.mongodb.enqueue`) because each business transaction enqueued a single message and committed immediately. When a business unit of work emits multiple domain events in a single transaction, or when ingestion workloads write batches of messages atomically with business state:

- Calling `IMongoOutboxPublisher.EnqueueAsync` `N` times inside a MongoDB transaction performs `N` separate `BulkWriteAsync` network round-trips inside that session.
- Calling `IOutboxPublisher<TDbContext>.EnqueueAsync` `N` times on EF Core repeats `DbContext.Model` lookup, transport normalization, and `DbContext.Add` (`AutoDetectChanges`) per message, and callers lack a single bounded batch contract (`1..1000`) with all-or-nothing validation before staging any entity.

## Decision

1. **Add `EnqueueBatchAsync<TMessage>` to `IOutboxPublisher<TDbContext>` and `IMongoOutboxPublisher`:**
   - **EF Core (`Aster.Messaging.Persistence.EFCore`):**
     - `Task EnqueueBatchAsync<TMessage>(IReadOnlyList<TMessage> messages, Func<TMessage, OutboxPublishOptions?>? options = null, CancellationToken cancellationToken = default) where TMessage : notnull`
     - `Task EnqueueBatchAsync<TMessage>(TDbContext dbContext, IReadOnlyList<TMessage> messages, Func<TMessage, OutboxPublishOptions?>? options = null, CancellationToken cancellationToken = default) where TMessage : notnull`
   - **MongoDB (`Aster.Messaging.Persistence.MongoDb`):**
     - `Task EnqueueBatchAsync<TMessage>(IClientSessionHandle session, IReadOnlyList<TMessage> messages, Func<TMessage, MongoOutboxPublishOptions?>? options = null, CancellationToken cancellationToken = default) where TMessage : notnull`

2. **Bounds, All-or-Nothing Validation, and Parity with Single Enqueue:**
   - Maximum batch size is **`1000`** (`ArgumentOutOfRangeException` when `messages.Count is 0 or > 1000`, matching `IBatchPublishEndpoint.PublishBatch` / `TransportBatch.MaxItems`).
   - Null `messages`, null `dbContext`/`session`, or null elements throw `ArgumentNullException`.
   - Every item is validated **before** staging any entity onto `TDbContext` or sending any write to MongoDB: target transport resolution (`Transports` / `DefaultTransport`), `SendTo` endpoint address validation, `NotBefore` (`<= 365 days`), envelope creation & validation via `IMessageEnvelopeFactory.Create` (contract, body size, headers, reserved keys, control characters), duplicate explicit `MessageId` detection within the batch (`ArgumentException`), and JSON content-type enforcement (EF Core `NotSupportedException`).
   - If any item fails validation, **zero** `OutboxMessage`/`OutboxDelivery` entities are added to `ChangeTracker` and **zero** documents are written to MongoDB.

3. **Persistence & Round-Trip Strategy (Atomic Outbox Preserved):**
   - **EF Core (SQL Server & PostgreSQL):** Validates all items into local objects first, then calls `dbContext.Set<OutboxMessage>().AddRange(outboxMessages)` once without calling `SaveChangesAsync()`. The caller commits business entities and outbox rows together in a single `SaveChangesAsync()` (and transaction). EF Core provider batching (`Npgsql` batches up to 1000 commands per round-trip; SQL Server batches per `MaxBatchSize`, default 42) sends the batch inserts together with business changes.
   - **MongoDB:** Validates all items and builds `WriteModel<BsonDocument>` (`UpdateOneModel { IsUpsert = true }` with pipeline `$set` using server `$$NOW` per ADR-028 §5 / R10-12) for all `N * transports` deliveries, executing a **single** ordered `BulkWriteAsync(session, models)` inside the caller's active multi-document transaction (`session.IsInTransaction == true`).
   - **Intra-batch Ordering:** Outbox messages preserve batch index order (`CreatedAtUtc` non-decreasing from `TimeProvider`), and delivery IDs within a batch use monotonic RFC 9562 UUIDv7 ordinals (`unix_ts_ms` + batch delivery ordinal in `rand_a` / top `rand_b` bits + cryptographic randomness in remaining `rand_b` bits) so PostgreSQL (`ORDER BY ..., "Id" ASC`) and MongoDB (`Id.CompareTo`) preserve `0..N-1` claim order even when DB clock timestamps tie within the same transaction. (SQL Server tie-breaking uses the dedicated `Sequence` column planned separately in Phase 11 W2.)

4. **Load Harness:**
   - Add `outbox.sqlserver.enqueue-batch`, `outbox.postgresql.enqueue-batch`, and `outbox.mongodb.enqueue-batch` to `Aster.LoadHarness` and `eng/scripts/load.ps1`, parameterized by `--batch-size` / `-BatchSize` (`1..1000`, default `100`).

## Consequences

- Business entities and all `N` outbox messages commit and roll back atomically in the caller's single transaction.
- `IOutboxPublisher<TDbContext>` remains strictly provider-neutral (no `Npgsql` or `SqlClient` dependency in `Aster.Messaging.Persistence.EFCore`).
- MongoDB batch enqueue reduces `N` transaction write round-trips to `1` while retaining server-side `$$NOW` clock semantics (immune to app-server clock skew).

## Rejected Alternatives

- **Direct `NpgsqlBinaryImporter` (`COPY`) or raw `unnest` inside `IOutboxPublisher.EnqueueBatchAsync`:** Rejected because `IOutboxPublisher<TDbContext>` stages changes before `SaveChangesAsync()` (when no `DbTransaction` may exist yet); executing raw SQL during `EnqueueBatchAsync` would commit outbox rows if `SaveChangesAsync()` is never called or fails, breaking atomic outbox semantics, and would violate `Aster.Messaging.Persistence.EFCore` provider neutrality. Moreover, Npgsql EF Core already batches up to 1000 `INSERT` statements in one round-trip during `SaveChangesAsync()`.
- **MongoDB `InsertManyAsync` with client `DateTime.UtcNow`:** Rejected because `InsertManyAsync` cannot evaluate server-side `$$NOW` aggregation expressions, which would violate ADR-028 §5 (R10-12) and break immediate-claim invariants under app-server clock skew. `BulkWriteAsync` with ordered `UpdateOneModel { IsUpsert = true }` achieves the same single round-trip while preserving `$$NOW`.
- **Overloading `EnqueueAsync(IReadOnlyList<TMessage>, ...)`:** Rejected because generic type inference on `EnqueueAsync<IReadOnlyList<T>>` vs `EnqueueAsync<T>` would be ambiguous and inconsistent with `IBatchPublishEndpoint.PublishBatch`.
