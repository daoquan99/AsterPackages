using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.Tests;

public sealed class MongoOptionsAndValidationTests
{
    [Fact]
    public void Options_Bounds()
    {
        var opts = new AsterMongoMessagingOptions();
        Assert.Equal("aster_", opts.CollectionPrefix);
        Assert.Equal(TimeSpan.FromDays(3), opts.ReplayHorizon);
        Assert.True(opts.CreateIndexes);

        // Valid values
        opts.DatabaseName = "aster_db-01";
        opts.DatabaseName = new string('a', 63);
        opts.CollectionPrefix = "m1_";
        opts.CollectionPrefix = new string('z', 32);
        opts.DefaultTransport = null;
        opts.DefaultTransport = "rabbitmq";
        opts.PublishedOutboxRetention = null;
        opts.PublishedOutboxRetention = TimeSpan.FromHours(1);
        opts.ProcessedInboxRetention = null;
        opts.ProcessedInboxRetention = TimeSpan.FromHours(1);
        opts.CompletedSagaRetention = null;
        opts.CompletedSagaRetention = TimeSpan.FromMinutes(1);
        opts.ReplayHorizon = TimeSpan.FromHours(2);

        // Invalid DatabaseName
        Assert.ThrowsAny<ArgumentException>(() => opts.DatabaseName = null);
        Assert.Throws<ArgumentException>(() => opts.DatabaseName = "");
        Assert.Throws<ArgumentException>(() => opts.DatabaseName = "   ");
        Assert.Throws<ArgumentException>(() => opts.DatabaseName = "bad.db");
        Assert.Throws<ArgumentException>(() => opts.DatabaseName = "bad/db");
        Assert.Throws<ArgumentException>(() => opts.DatabaseName = "bad$db");
        Assert.Throws<ArgumentException>(() => opts.DatabaseName = new string('a', 64));

        // Invalid CollectionPrefix
        Assert.ThrowsAny<ArgumentException>(() => opts.CollectionPrefix = null!);
        Assert.Throws<ArgumentException>(() => opts.CollectionPrefix = "");
        Assert.Throws<ArgumentException>(() => opts.CollectionPrefix = "Aster_");
        Assert.Throws<ArgumentException>(() => opts.CollectionPrefix = "bad-prefix");
        Assert.Throws<ArgumentException>(() => opts.CollectionPrefix = new string('a', 33));

        // Invalid DefaultTransport
        Assert.Throws<ArgumentException>(() => opts.DefaultTransport = "");
        Assert.Throws<ArgumentException>(() => opts.DefaultTransport = "   ");
        Assert.Throws<ArgumentException>(() => opts.DefaultTransport = "bad\ntransport");
        Assert.Throws<ArgumentException>(() => opts.DefaultTransport = new string('t', 129));

        // Invalid Outbox/Inbox retention (< 1 hour or overflow)
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.PublishedOutboxRetention = TimeSpan.Zero);
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.PublishedOutboxRetention = TimeSpan.FromMinutes(59));
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.PublishedOutboxRetention = TimeSpan.FromHours(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.PublishedOutboxRetention = TimeSpan.FromSeconds((double)int.MaxValue + 1));

        Assert.Throws<ArgumentOutOfRangeException>(() => opts.ProcessedInboxRetention = TimeSpan.Zero);
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.ProcessedInboxRetention = TimeSpan.FromMinutes(59));
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.ProcessedInboxRetention = TimeSpan.FromHours(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.ProcessedInboxRetention = TimeSpan.FromSeconds((double)int.MaxValue + 1));

        // Invalid Saga retention (<= 0 or overflow)
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.CompletedSagaRetention = TimeSpan.Zero);
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.CompletedSagaRetention = TimeSpan.FromSeconds(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.CompletedSagaRetention = TimeSpan.FromSeconds((double)int.MaxValue + 1));

        // Invalid ReplayHorizon
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.ReplayHorizon = TimeSpan.Zero);
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.ReplayHorizon = TimeSpan.FromMinutes(-5));
        Assert.Throws<ArgumentOutOfRangeException>(() => opts.ReplayHorizon = TimeSpan.FromDays(3651));

        // MongoOutboxPublishOptions.SendTo bounds (matches EndpointAddress naming rules)
        var pubOpts = new MongoOutboxPublishOptions { SendTo = null };
        pubOpts.SendTo = "billing-queue";
        Assert.Throws<ArgumentException>(() => pubOpts.SendTo = "");
        Assert.Throws<ArgumentException>(() => pubOpts.SendTo = "   ");
        Assert.Throws<ArgumentException>(() => pubOpts.SendTo = "bad\rqueue");
        Assert.Throws<ArgumentException>(() => pubOpts.SendTo = "BadUpperCase");
        Assert.Throws<ArgumentException>(() => pubOpts.SendTo = new string('q', 257));

        // AsterMongoInboxOptions.DuplicateCheck enum guard
        var inboxOpts = new AsterMongoInboxOptions { DuplicateCheck = InboxDuplicateCheck.CheckFirst };
        Assert.Equal(InboxDuplicateCheck.CheckFirst, inboxOpts.DuplicateCheck);
        Assert.Throws<ArgumentOutOfRangeException>(() => inboxOpts.DuplicateCheck = (InboxDuplicateCheck)999);
    }

    [Fact]
    public void CollectionNamespace_MaxAllowedAndOver120Utf8Bytes_Validated()
    {
        MongoValidation.ValidateCollectionNamespaces(new string('d', 63), new string('p', 32));

        Assert.Throws<MessagingConfigurationException>(() =>
            MongoValidation.ValidateNamespaceByteLimit(new string('a', 100), new string('p', 25) + "outbox"));
    }

    [Fact]
    public void AddAsterMongoMessaging_MissingDatabaseName_ThrowsMessagingConfigurationException()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() => services.AddAsterMongoMessaging(_ => { }));
    }

    [Fact]
    public void DiContainer_WithInboxAndSaga_ValidateScopesAndOnBuild_Succeeds()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<UnitDummyTransport>("inmemory"));
        services.AddSingleton<IMongoClient>(client);
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = "aster_unit_di";
            o.DefaultTransport = "inmemory";
        });
        services.AddAsterMongoInbox(o => o.Consumers.Add(typeof(DummyUnitConsumer)));
        services.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(DummyUnitSagaData)));

        using var sp = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true
        });

        using var scope = sp.CreateScope();
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>());
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<IMongoConsumeSession>());
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<ISagaStore>());
        Assert.NotNull(scope.ServiceProvider.GetRequiredService<MongoInboxConsumeMiddleware>());
        Assert.Single(sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>());
        Assert.NotNull(sp.GetRequiredService<IOutboxStore>());
        Assert.NotNull(sp.GetRequiredService<IOutboxBatchStore>());
        Assert.NotNull(sp.GetRequiredService<IOutboxAdmin>());
    }

    [Fact]
    public void MongoConsumeSession_OutsideInboxScope_ThrowsInvalidOperationException()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<UnitDummyTransport>("inmemory"));
        services.AddSingleton<IMongoClient>(client);
        services.AddAsterMongoMessaging(o => o.DatabaseName = "aster_unit_session");
        services.AddAsterMongoInbox(o => o.Consumers.Add(typeof(DummyUnitConsumer)));

        using var sp = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });
        using var scope = sp.CreateScope();
        var session = scope.ServiceProvider.GetRequiredService<IMongoConsumeSession>();

        Assert.Throws<InvalidOperationException>(() => _ = session.Session);
    }

    [Fact]
    public void AddAsterMongoInbox_RejectsAbstractConsumerType()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMongoInbox(o => o.Consumers.Add(typeof(AbstractUnitConsumer))));
    }

    [Fact]
    public void AddAsterMongoSagaStore_RejectsOpenGenericType()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(GenericUnitSagaData<>))));
    }

    [Fact]
    public void Validator_IndexKeysMatch_AcceptsNumericEquivalence_AndPreservesKeyOrder()
    {
        var expectedKeys = new BsonDocument
        {
            ["nextAttemptAtUtc"] = 1,
            ["createdAtUtc"] = 1,
            ["transportName"] = 1,
            ["_id"] = 1
        };

        var doubleKeysIndex = new BsonDocument("key", new BsonDocument
        {
            ["nextAttemptAtUtc"] = 1.0,
            ["createdAtUtc"] = 1.0,
            ["transportName"] = 1.0,
            ["_id"] = 1.0
        });
        var int64KeysIndex = new BsonDocument("key", new BsonDocument
        {
            ["nextAttemptAtUtc"] = 1L,
            ["createdAtUtc"] = 1L,
            ["transportName"] = 1L,
            ["_id"] = 1L
        });
        var wrongOrderIndex = new BsonDocument("key", new BsonDocument
        {
            ["nextAttemptAtUtc"] = 1.0,
            ["transportName"] = 1.0,
            ["createdAtUtc"] = 1.0,
            ["_id"] = 1.0
        });
        var wrongValueIndex = new BsonDocument("key", new BsonDocument
        {
            ["nextAttemptAtUtc"] = 1.5,
            ["createdAtUtc"] = 1.0,
            ["transportName"] = 1.0,
            ["_id"] = 1.0
        });

        Assert.True(MongoMessagingStartupValidator.IndexKeysMatch(doubleKeysIndex, expectedKeys));
        Assert.True(MongoMessagingStartupValidator.IndexKeysMatch(int64KeysIndex, expectedKeys));
        Assert.False(MongoMessagingStartupValidator.IndexKeysMatch(wrongOrderIndex, expectedKeys));
        Assert.False(MongoMessagingStartupValidator.IndexKeysMatch(wrongValueIndex, expectedKeys));
    }

    [Fact]
    public void Validator_PartialFilterMatch_AcceptsNumericEquivalence_Recursively()
    {
        var expectedPartial = new BsonDocument("status", new BsonDocument("$lt", 2));

        var doublePartialIndex = new BsonDocument(
            "partialFilterExpression",
            new BsonDocument("status", new BsonDocument("$lt", 2.0)));
        var int64PartialIndex = new BsonDocument(
            "partialFilterExpression",
            new BsonDocument("status", new BsonDocument("$lt", 2L)));
        var nestedArrayDouble = new BsonDocument(
            "partialFilterExpression",
            new BsonDocument("$and", new BsonArray
            {
                new BsonDocument("status", new BsonDocument("$lt", 2.0))
            }));
        var expectedNestedArray = new BsonDocument(
            "$and",
            new BsonArray
            {
                new BsonDocument("status", new BsonDocument("$lt", 2))
            });
        var wrongNumericPartialIndex = new BsonDocument(
            "partialFilterExpression",
            new BsonDocument("status", new BsonDocument("$lt", 2.5)));
        var wrongOperatorPartialIndex = new BsonDocument(
            "partialFilterExpression",
            new BsonDocument("status", new BsonDocument("$lte", 2.0)));

        Assert.True(MongoMessagingStartupValidator.PartialFilterMatch(doublePartialIndex, expectedPartial));
        Assert.True(MongoMessagingStartupValidator.PartialFilterMatch(int64PartialIndex, expectedPartial));
        Assert.True(MongoMessagingStartupValidator.PartialFilterMatch(nestedArrayDouble, expectedNestedArray));
        Assert.False(MongoMessagingStartupValidator.PartialFilterMatch(wrongNumericPartialIndex, expectedPartial));
        Assert.False(MongoMessagingStartupValidator.PartialFilterMatch(wrongOperatorPartialIndex, expectedPartial));
    }

    [AsterMessage("unit.dummy.v1")]
    private sealed record DummyUnitMessage(string Value);

    private abstract class AbstractUnitConsumer : IConsumer<DummyUnitMessage>
    {
        public Task Consume(ConsumeContext<DummyUnitMessage> context) => Task.CompletedTask;
    }

    private sealed class DummyUnitConsumer : IConsumer<DummyUnitMessage>
    {
        public Task Consume(ConsumeContext<DummyUnitMessage> context) => Task.CompletedTask;
    }

    private sealed class DummyUnitSagaData
    {
        public string? State { get; set; }
    }

    private sealed class GenericUnitSagaData<T>
    {
        public T? Value { get; set; }
    }
}
