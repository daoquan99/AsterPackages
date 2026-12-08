# MongoDB Persistence (`Aster.Messaging.Persistence.MongoDb`)

`Aster.Messaging.Persistence.MongoDb`, paired with `Aster.Messaging.Persistence`, provides MongoDB transactional outbox storage, batched publication marking, delayed scheduling (`NotBefore`), inbox deduplication, optimistic-concurrency saga storage, operational admin APIs (`IOutboxAdmin`), and TTL-based retention without any Entity Framework Core dependency. Delivery guarantees remain **at-least-once**; ASTER does not support exactly-once delivery.

## Package Setup

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.5" />
  <PackageReference Include="Aster.Messaging.Persistence.MongoDb" Version="1.0.0-rc.5" />
  <PackageReference Include="MongoDB.Driver" Version="3.14.1" />
</ItemGroup>
```

The package targets `net8.0`, `net10.0`, and `net11.0` using `MongoDB.Driver` `3.14.1` with manual `BsonDocument` mapping (`GuidRepresentation.Standard`) and never registers global `BsonSerializer` or `BsonClassMap` conventions. The only driver type exposed on the public API is `MongoDB.Driver.IClientSessionHandle`.

## Replica Set Requirement & Transaction Window

Multi-document transactions require a MongoDB **Replica Set** (including a single-node replica set for local/test environments) or a **Sharded Cluster (`mongos`)**:

- At startup, `MongoMessagingStartupValidator` executes `hello` on the `admin` database and fails fast with `MessagingConfigurationException` (EventId `3601`) if neither `setName` nor `msg == "isdbgrid"` is present.
- Standalone store reads/writes use `ReadConcern.Majority`, `WriteConcern.WMajority`, and `ReadPreference.Primary`. Multi-document transactions started by the inbox middleware and `CancelScheduled` use `ReadConcern.Snapshot`, `WriteConcern.WMajority`, and `ReadPreference.Primary`.
- **60-second transaction lifetime limit:** MongoDB enforces `transactionLifetimeLimitSeconds` (default `60 s`). Because inbox-enabled consumers execute within an open transaction, configure `AttemptTimeout <= 50 s` on inbox endpoints; endpoints exceeding `50 s` emit startup warning EventId `3604`.

## Registration & Configuration

Register your `IMongoClient` singleton, messaging runtime, MongoDB persistence options, optional inbox/saga stores, and the provider-neutral outbox dispatcher:

```csharp
services.AddSingleton<IMongoClient>(_ => new MongoClient(mongoConnectionString));

services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t => { /* ... */ });
    m.AddConsumer<OrderCreatedConsumer>();
    m.ConfigureEndpoint<OrderCreatedConsumer>(ep =>
    {
        ep.Name = "orders-processor";
        ep.Retry = new RetryPolicyOptions { MaxAttempts = 5, AttemptTimeout = TimeSpan.FromSeconds(30) };
    });
});

services.AddAsterMongoMessaging(o =>
{
    o.DatabaseName = "orders_db";                 // ^[A-Za-z0-9_-]{1,63}$
    o.CollectionPrefix = "aster_";                // ^[a-z0-9_]{1,32}$
    o.PublishedOutboxRetention = TimeSpan.FromDays(7);
    o.ProcessedInboxRetention = TimeSpan.FromDays(7);
    o.CompletedSagaRetention = TimeSpan.FromDays(30);
    o.DefaultTransport = "rabbit";
});

services.AddAsterMongoInbox(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst; // or CheckFirst
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});

services.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
services.AddAsterOutboxDispatcher(o => { o.BatchSize = 100; o.MaxPublishConcurrency = 16; });
```

## Transactional Outbox Enqueue

`IMongoOutboxPublisher.EnqueueAsync` requires an active transaction on an `IClientSessionHandle` created by the registered `IMongoClient`:

```csharp
using var session = await mongoClient.StartSessionAsync(cancellationToken: ct);
await session.WithTransactionAsync(async (s, txCt) =>
{
    await orders.InsertOneAsync(s, orderDocument, cancellationToken: txCt);
    await outbox.EnqueueAsync(s, new OrderPlacedEvent(orderId), cancellationToken: txCt);
    return true;
}, cancellationToken: ct);
```

- Missing/inactive transaction throws `InvalidOperationException`; a session from a different `IMongoClient` instance throws `ArgumentException`.
- For batch enqueue inside the same transaction (`1..1000` messages and at most `5000` total delivery records across target transports), inject `IMongoOutboxBatchPublisher` (registered by `AddAsterMongoMessaging` as the same `Scoped` instance as `IMongoOutboxPublisher`) and call `EnqueueBatchAsync` (all-or-nothing validation before a single ordered `BulkWriteAsync`; intra-batch ordering is preserved within a single `Claim`).
- When `NotBefore` is `null`, `nextAttemptAtUtc` is set to server `$$NOW`; when `NotBefore` is specified, the server sets `nextAttemptAtUtc` via `{ $max: ["$$NOW", notBefore] }` inside the `$set` pipeline so immediate vs. delayed eligibility never depends on client clock skew. All time comparisons in `Claim`, `MarkPublished`, `Reschedule`, `Replay`, and `GetStatistics` use server `$expr` + `$$NOW` rather than client clocks.

## Collections, Indexes, and TTL Retention

| Collection | Key Fields & `_id` | Indexes |
|---|---|---|
| `{p}outbox` | `_id` (UUID), `outboxMessageId`, `status`, `transportName`, `destination`, `attemptCount`, `nextAttemptAtUtc`, `leaseToken`, `leaseUntilUtc`, `publishedLeaseToken`, `createdAtUtc`, `publishedAtUtc`, `deadLetteredAtUtc`, `lastError`, `env` | `ix_claim_v2` `{nextAttemptAtUtc:1, createdAtUtc:1, transportName:1, _id:1}` partial `status < 2`; `ix_msg` `{outboxMessageId:1}`; `ix_env_id` `{env.id:1}`; `ix_dlq` `{status:1, deadLetteredAtUtc:1}`; TTL `ix_ttl_published` `{publishedAtUtc:1}` partial `status = 2` |
| `{p}inbox` | `_id` `{c, t, m}`, `type`, `processedAtUtc` | TTL `ix_ttl_processed` `{processedAtUtc:1}` (when retention configured) |
| `{p}sagas` | `_id` `{s, c}`, `state`, `data` (UTF-8 JSON ≤ 1 MiB), `tenantId`, `version` (`long`), `createdAtUtc`, `updatedAtUtc`, `completedAtUtc` | TTL `ix_ttl_completed` `{completedAtUtc:1}` (when retention configured) |

- Cleanup uses MongoDB TTL indexes (no background cleanup hosted service). TTL only deletes published outbox deliveries (`status: 2`), processed inbox records, and completed sagas (`completedAtUtc` omitted on active sagas).
- Changing a retention duration with `CreateIndexes = true` updates the TTL index via `collMod` (EventId `3602`), and resetting retention to `null` drops the TTL index safely (ignoring `IndexNotFound` code `27` under concurrent startup). If `CreateIndexes = true` and `ix_claim_v2` has a mismatched key or partial filter, startup fails fast (`3606`). If any TTL index (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed`) has a mismatched key or partial filter while `CreateIndexes = true`, startup also fails fast before running `collMod` (`3609`) so MongoDB's TTL monitor cannot delete `Pending`, `Leased`, or `DeadLettered` documents (remediate safely by dropping the misdefined index, e.g. `db.<prefix>outbox.dropIndex("ix_ttl_published")`, and letting startup recreate it or recreating it manually with `{ publishedAtUtc: 1 }` and `partialFilterExpression: { status: 2 }`). Mismatched non-TTL secondary indexes (`ix_msg`, `ix_env_id`, `ix_dlq`) log Warning (`3607`). When legacy `ix_claim` is still present, startup retains it and logs Warning (`3608`). Setting `CreateIndexes = false` fails fast on any missing or mismatched index/TTL definition (`3603`).
- **Upgrade note (`ix_claim` → `ix_claim_v2` in `1.0.0-rc.2`):** For large collections, pre-create `ix_claim_v2` off-peak before deploying (`db.<prefix>outbox.createIndex({nextAttemptAtUtc:1,createdAtUtc:1,transportName:1,_id:1},{name:"ix_claim_v2",partialFilterExpression:{status:{$lt:2}}})`) because `CreateIndexes = true` awaits the index build synchronously inside `StartAsync` (liveness/startup probes may restart pods); pre-creation is mandatory when `CreateIndexes = false`. Keep `ix_claim` until confident no rollback to `1.0.0-rc.1` with `CreateIndexes = false` is required before running `db.<prefix>outbox.dropIndex("ix_claim")`.

## Claiming, Inbox Deduplication, and Saga Concurrency

- **Batch-token claim & batch mark:** `Claim` uses an index-backed 3-round find + `updateMany` + `find` with a shared batch `leaseToken` and server `$$NOW`. Steps 2 (`updateMany`) and 3 (`find`) execute in a **causally-consistent session** (`CausalConsistency = true`) with `ReadConcern.Majority` and `ReadPreference.Primary` so step 3 reads step 2's lease writes even across replica set failovers. Because claim is not wrapped in a multi-document transaction, if a worker process crashes **between step 2 and step 3**, those leased deliveries remain in `Leased` (`status: 1`) with `attemptCount` incremented by `1` until the lease expires (`leaseUntilUtc` / `nextAttemptAtUtc`), after which another worker can reclaim them (or dead-letter them if `attemptCount > MaxAttempts`). `MarkPublished` and `IOutboxBatchStore.MarkPublishedBatch` stamp `publishedLeaseToken: token`, process chunks of up to 500 deliveries grouped by `leaseToken` via non-transactional `UpdateManyAsync` calls (`WriteConcern.WMajority`, `CausalConsistency = true` — no multi-document transaction across chunks, token groups, or documents during failover), and identify successful deliveries via `find({ _id ∈ ids, status: 2, publishedLeaseToken: token })` (exact and independent of clock/millisecond ordering).
- **Inbox middleware & `IMongoConsumeSession`:** Registered as `ConsumeMiddlewarePosition.Innermost`. When `DuplicateCheck` is `CheckFirst`, a non-transactional `ReadConcern.Majority` + `ReadPreference.Primary` lookup runs before opening the transaction; the transactional unique `_id` insert remains authoritative. Commit retries `UnknownTransactionCommitResult` up to 3 times (`CancellationToken.None`, EventId `3611`), while `TransientTransactionError` aborts and surfaces to runtime retry policies. Active inbox transactions are exposed via scoped `IMongoConsumeSession.Session` so business writes, outbox enqueues, and `MongoSagaStore` mutations share one atomic transaction.
- **Saga store:** Uses conditional `updateOne` (`_id`, `version`, `tenantId`) with atomic `$inc: { version: 1 }`, throwing `SagaConcurrencyException` on version conflicts or duplicate `_id` (`11000`), `MessageRejectedException` on tenant mismatch, and `SagaDataTooLargeException` above 1 MiB.

## Known Limitations

- **Non-UUID `_id` poison documents:** Step 1 of `MongoOutboxStore.Claim` filters `_id: { $type: "binData" }` in MongoDB, so documents inserted externally with non-binary `_id` values (such as `ObjectId`, `string`, or `int`) are excluded at query time without blocking valid deliveries and without emitting Warning `3613`. If a document has a `binData` `_id` that is not a valid UUID (`UuidStandard`/`UuidLegacy`), `Claim` skips it (up to 3 rounds per call) and emits a rate-limited Warning (`3613`, 30-second cooldown, logging only the collection name and cumulative **skip-event count** during the cooldown window—not distinct document count—and never `_id` values or payloads). Inspect and remediate out-of-band without reading `env.body` using:
  ```js
  db.<prefix>outbox.find({ _id: { $not: { $type: "binData" } } }, { _id: 1, status: 1, transportName: 1, createdAtUtc: 1 })
  ```
  *(If Warning `3613` continues to fire, also inspect `status < 2` documents with `binData` `_id`s whose subtype is not `3`/`4` or whose length is not `16` bytes.)*
- **Global `AsterMongoInboxOptions.DuplicateCheck`:** `DuplicateCheck` is configured globally across all consumers registered via `AddAsterMongoInbox` rather than per consumer; multiple `AddAsterMongoInbox` calls overwrite `DuplicateCheck` with the last configured value.
- **Replica set required:** Standalone MongoDB instances are rejected at startup (`3601`) because multi-document transactions are required.

## Diagnostics (EventIds `3201`, `3601`–`3613`)

Connection strings, credentials, payloads, and `MongoException.Message` are never logged:

- **`3201` (Warning):** `ProcessedInboxRetention` is shorter than `ReplayHorizon` / redelivery horizon.
- **`3601` (Error):** Standalone topology does not support multi-document transactions.
- **`3602` (Warning):** TTL index retention updated via `collMod`.
- **`3603` (Error):** Required index or TTL index missing/mismatched while `CreateIndexes = false`.
- **`3604` (Warning):** Inbox consumer `AttemptTimeout` exceeds 50 seconds.
- **`3605` (Error):** `AddAsterMongoInbox` or `AddAsterMongoSagaStore` registered without `AddAsterMongoMessaging`.
- **`3606` (Error):** Existing `ix_claim_v2` index has a mismatched key or partial filter while `CreateIndexes = true`.
- **`3607` (Warning):** Existing non-TTL secondary index (`ix_msg`, `ix_env_id`, `ix_dlq`) has a mismatched key or partial filter while `CreateIndexes = true`.
- **`3608` (Warning):** Legacy `ix_claim` index exists alongside `ix_claim_v2`; retained automatically and safe to drop manually (`db.<prefix>outbox.dropIndex("ix_claim")`) once upgrade is verified and rollback to `1.0.0-rc.1` is no longer needed.
- **`3609` (Error):** Existing TTL index (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed`) has a mismatched key or partial filter while `CreateIndexes = true`; startup fails fast before `collMod` to protect un-published deliveries. Drop the misdefined index (for example `db.<prefix>outbox.dropIndex("ix_ttl_published")`) and restart or recreate it with the expected key and `partialFilterExpression`.
- **`3610` (Debug):** Duplicate delivery suppressed by MongoDB inbox.
- **`3611` (Warning):** Retrying inbox `CommitTransaction` after `UnknownTransactionCommitResult`.
- **`3612` (Warning):** Retrying `CancelScheduled` `CommitTransaction` after `UnknownTransactionCommitResult`.
- **`3613` (Warning):** Recorded non-UUID `binData` `_id` skip event(s) during `Claim` (rate-limited per 30 s cooldown; reports collection name and cumulative skip-event count only; non-`binData` `_id`s are excluded by Step 1 without logging).
