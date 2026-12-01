using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.MongoDb.Tests;

public sealed class MongoDbScaffoldTests
{
    [Fact]
    public void MongoDb_OptionsDefaults_ContractsAndTestHooks_AreAccessible()
    {
        var msgOptions = new AsterMongoMessagingOptions();
        Assert.Null(msgOptions.DatabaseName);
        Assert.Equal("aster_", msgOptions.CollectionPrefix);
        Assert.Null(msgOptions.DefaultTransport);
        Assert.Null(msgOptions.PublishedOutboxRetention);
        Assert.Null(msgOptions.ProcessedInboxRetention);
        Assert.Null(msgOptions.CompletedSagaRetention);
        Assert.Equal(TimeSpan.FromDays(3), msgOptions.ReplayHorizon);
        Assert.True(msgOptions.CreateIndexes);

        var pubOptions = new MongoOutboxPublishOptions();
        Assert.Empty(pubOptions.Transports);

        var inboxOptions = new AsterMongoInboxOptions();
        Assert.Empty(inboxOptions.Consumers);
        Assert.Equal(InboxDuplicateCheck.InsertFirst, inboxOptions.DuplicateCheck);

        var sagaOptions = new AsterMongoSagaStoreOptions();
        Assert.Empty(sagaOptions.Sagas);

        Assert.NotNull(typeof(IMongoOutboxPublisher));
        Assert.NotNull(typeof(IMongoConsumeSession));

        var hooks = new MongoTestHooks
        {
            BeforeCommit = () => Task.CompletedTask,
            OnClaimRound = _ => { },
        };
        Assert.NotNull(hooks.BeforeCommit);
        Assert.NotNull(hooks.OnClaimRound);
    }

    [Fact]
    public void MongoDb_DiExtensions_StubsThrowPlannedW4MongoDb()
    {
        var services = new ServiceCollection();
        var ex1 = Assert.Throws<NotImplementedException>(() => services.AddAsterMongoMessaging(_ => { }));
        var ex2 = Assert.Throws<NotImplementedException>(() => services.AddAsterMongoInbox(_ => { }));
        var ex3 = Assert.Throws<NotImplementedException>(() => services.AddAsterMongoSagaStore(_ => { }));

        Assert.Contains("Planned: w4-mongodb", ex1.Message, StringComparison.Ordinal);
        Assert.Contains("Planned: w4-mongodb", ex2.Message, StringComparison.Ordinal);
        Assert.Contains("Planned: w4-mongodb", ex3.Message, StringComparison.Ordinal);
    }
}
