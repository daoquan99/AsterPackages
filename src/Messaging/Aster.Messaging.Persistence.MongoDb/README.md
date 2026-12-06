# Aster.Messaging.Persistence.MongoDb

MongoDB persistence provider (`MongoDB.Driver` `3.14.1`, zero Entity Framework Core dependency) for ASTER Messaging outbox (`IMongoOutboxPublisher`, `IMongoOutboxBatchPublisher`), inbox deduplication (`IMongoConsumeSession`), optimistic-concurrency saga storage, operational admin (`IOutboxAdmin`), and TTL index retention. Requires a MongoDB Replica Set or Sharded Cluster (`mongos`) supporting multi-document transactions. Delivery semantics are at-least-once (not exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Persistence --prerelease
dotnet add package Aster.Messaging.Persistence.MongoDb --prerelease
```

## Quick Start

```csharp
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;

services.AddSingleton<IMongoClient>(_ => new MongoClient(mongoConnectionString));

services.AddAsterMongoMessaging(o =>
{
    o.DatabaseName = "orders_db";
    o.CollectionPrefix = "aster_";
    o.DefaultTransport = "rabbit";
});
services.AddAsterMongoInbox(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst;
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});
services.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
services.AddAsterOutboxDispatcher(o => o.BatchSize = 100);
```

## Documentation

- See the *MongoDB Persistence Guide* article in the ASTER documentation (`docs/site/articles/persistence-mongodb.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
