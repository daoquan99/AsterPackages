# Aster.Messaging.Persistence.MongoDb

MongoDB persistence provider (`MongoDB.Driver` `3.14.1`, zero Entity Framework Core dependency) for ASTER Messaging outbox (`IMongoOutboxPublisher`, `IMongoOutboxBatchPublisher`), inbox deduplication (`IMongoConsumeSession`), optimistic-concurrency saga storage, operational admin (`IOutboxAdmin`), and TTL index retention. Requires a MongoDB Replica Set or Sharded Cluster (`mongos`) supporting multi-document transactions. Delivery semantics are at-least-once (not exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Persistence
dotnet add package Aster.Messaging.Persistence.MongoDb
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

- [MongoDB Persistence Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/persistence-mongodb.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
