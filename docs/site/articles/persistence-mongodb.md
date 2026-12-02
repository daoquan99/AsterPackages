# MongoDB Persistence (`Aster.Messaging.Persistence.MongoDb`)

`Aster.Messaging.Persistence.MongoDb`, paired with `Aster.Messaging.Persistence`, provides MongoDB transactional outbox storage, batched publication marking, delayed scheduling (`NotBefore`), inbox deduplication, optimistic-concurrency saga storage, operational admin APIs (`IOutboxAdmin`), and TTL-based retention without any Entity Framework Core dependency. Delivery guarantees remain **at-least-once**; ASTER does not support exactly-once delivery.

## Package Setup

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.2" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.2" />
  <PackageReference Include="Aster.Messaging.Persistence.MongoDb" Version="1.0.0-rc.2" />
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
- Immediate deliveries (`NotBefore` null or `<= now`) assign `nextAttemptAtUtc` using server `$$NOW`. All time comparisons in `Claim`, `MarkPublished`, `Reschedule`, `Replay`, and `GetStatistics` use server `$expr` + `$$NOW` rather than client clocks.

## Collections, Indexes, and TTL Retention

| Collection | Key Fields & `_id` | Indexes |
|---|---|---|
| `{p}outbox` | `_id` (UUID), `outboxMessageId`, `status`, `transportName`, `destination`, `attemptCount`, `nextAttemptAtUtc`, `leaseToken`, `leaseUntilUtc`, `createdAtUtc`, `publishedAtUtc`, `deadLetteredAtUtc`, `lastError`, `env` | `ix_claim` `{status:1, nextAttemptAtUtc:1, createdAtUtc:1}` partial `status < 2`; `ix_msg` `{outboxMessageId:1}`; `ix_dlq` `{status:1, deadLetteredAtUtc:1}`; TTL `ix_ttl_published` `{publishedAtUtc:1}` partial `status = 2` |
| `{p}inbox` | `_id` `{c, t, m}`, `type`, `processedAtUtc` | TTL `ix_ttl_processed` `{processedAtUtc:1}` (when retention configured) |
| `{p}sagas` | `_id` `{s, c}`, `state`, `data` (UTF-8 JSON ≤ 1 MiB), `tenantId`, `version` (`long`), `createdAtUtc`, `updatedAtUtc`, `completedAtUtc` | TTL `ix_ttl_completed` `{completedAtUtc:1}` (when retention configured) |

- Cleanup uses MongoDB TTL indexes (no background cleanup hosted service). TTL only deletes published outbox deliveries (`status: 2`), processed inbox records, and completed sagas (`completedAtUtc` omitted on active sagas).
- Changing a retention duration with `CreateIndexes = true` updates the TTL index via `collMod` (EventId `3602`). Setting `CreateIndexes = false` validates exact index and TTL definitions at startup (EventId `3603`).

## Claiming, Inbox Deduplication, and Saga Concurrency

- **Batch-token claim & batch mark:** `Claim` uses an index-backed 3-round find + `updateMany` with a shared batch `leaseToken` and server `$$NOW`. `IOutboxBatchStore.MarkPublishedBatch` updates chunks of up to 500 deliveries grouped by token and verifies partial lease losses via `find({_id ∈ ids, leaseToken ≠ token})`.
- **Inbox middleware & `IMongoConsumeSession`:** Registered as `ConsumeMiddlewarePosition.Innermost`. When `DuplicateCheck` is `CheckFirst`, a non-transactional `ReadConcern.Majority` + `ReadPreference.Primary` lookup runs before opening the transaction; the transactional unique `_id` insert remains authoritative. Commit retries `UnknownTransactionCommitResult` up to 3 times (`CancellationToken.None`, EventId `3611`), while `TransientTransactionError` aborts and surfaces to runtime retry policies. Active inbox transactions are exposed via scoped `IMongoConsumeSession.Session` so business writes, outbox enqueues, and `MongoSagaStore` mutations share one atomic transaction.
- **Saga store:** Uses conditional `updateOne` (`_id`, `version`, `tenantId`) with atomic `$inc: { version: 1 }`, throwing `SagaConcurrencyException` on version conflicts or duplicate `_id` (`11000`), `MessageRejectedException` on tenant mismatch, and `SagaDataTooLargeException` above 1 MiB.

## Diagnostics (EventIds `3201`, `3601`–`3611`)

Connection strings, credentials, payloads, and `MongoException.Message` are never logged:

- **`3201` (Warning):** `ProcessedInboxRetention` is shorter than `ReplayHorizon` / redelivery horizon.
- **`3601` (Error):** Standalone topology does not support multi-document transactions.
- **`3602` (Warning):** TTL index retention updated via `collMod`.
- **`3603` (Error):** Required index or TTL index missing/mismatched while `CreateIndexes = false`.
- **`3604` (Warning):** Inbox consumer `AttemptTimeout` exceeds 50 seconds.
- **`3605` (Error):** `AddAsterMongoInbox` or `AddAsterMongoSagaStore` registered without `AddAsterMongoMessaging`.
- **`3610` (Debug):** Duplicate delivery suppressed by MongoDB inbox.
- **`3611` (Warning):** Retrying `CommitTransaction` after `UnknownTransactionCommitResult`.
