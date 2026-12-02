using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

[Collection("MongoDb")]
public sealed class MongoOutboxStoreConformanceTests(MongoTestFixture fixture)
    : OutboxStoreConformanceTests;

[Collection("MongoDb")]
public sealed class MongoOutboxBatchStoreConformanceTests(MongoTestFixture fixture)
    : OutboxBatchStoreConformanceTests;

[Collection("MongoDb")]
public sealed class MongoOutboxAdminConformanceTests(MongoTestFixture fixture)
    : OutboxAdminConformanceTests;

[Collection("MongoDb")]
public sealed class MongoSagaStoreConformanceTests(MongoTestFixture fixture)
    : SagaStoreConformanceTests;

[Collection("MongoDb")]
public sealed class MongoInboxConformanceTests(MongoTestFixture fixture)
    : InboxConformanceTests;

[Collection("MongoDb")]
public sealed class MongoDispatcherConcurrencyConformanceTests(MongoTestFixture fixture)
    : DispatcherConcurrencyConformanceTests;
