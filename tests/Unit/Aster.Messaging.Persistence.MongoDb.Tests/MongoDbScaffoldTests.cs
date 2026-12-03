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
        Assert.NotNull(typeof(IMongoOutboxBatchPublisher));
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
    public void MongoDb_DiExtensions_RegisterServicesWithExpectedLifetimes()
    {
        var services = new ServiceCollection();
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = "aster_unit_test";
            o.DefaultTransport = "inmemory";
        });
        services.AddAsterMongoInbox(_ => { });
        services.AddAsterMongoSagaStore(_ => { });

        Assert.Contains(services, d =>
            d.ServiceType == typeof(IMongoOutboxPublisher) &&
            d.Lifetime == ServiceLifetime.Scoped);
        Assert.Contains(services, d =>
            d.ServiceType == typeof(IMongoOutboxBatchPublisher) &&
            d.Lifetime == ServiceLifetime.Scoped);
        Assert.Contains(services, d =>
            d.ServiceType == typeof(IOutboxStore) &&
            d.Lifetime == ServiceLifetime.Singleton);
        Assert.Contains(services, d =>
            d.ServiceType == typeof(IOutboxBatchStore) &&
            d.Lifetime == ServiceLifetime.Singleton);
        Assert.Contains(services, d =>
            d.ServiceType == typeof(IOutboxAdmin) &&
            d.Lifetime == ServiceLifetime.Singleton);
        Assert.Contains(services, d =>
            d.ServiceType == typeof(IMongoConsumeSession) &&
            d.Lifetime == ServiceLifetime.Scoped);
        Assert.Contains(services, d =>
            d.ServiceType == typeof(MongoInboxConsumeMiddleware) &&
            d.Lifetime == ServiceLifetime.Scoped);
        Assert.Contains(services, d =>
            string.Equals(d.ServiceType.Name, "ConsumeMiddlewareRegistration", StringComparison.Ordinal) &&
            d.Lifetime == ServiceLifetime.Singleton);
        Assert.Contains(services, d =>
            d.ServiceType == typeof(global::Aster.Messaging.Sagas.ISagaStore) &&
            d.Lifetime == ServiceLifetime.Scoped);
        Assert.Equal(1, services.Count(d => d.ServiceType == typeof(global::Microsoft.Extensions.Hosting.IHostedService)));
    }
}
