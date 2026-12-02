using System.Reflection;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

internal static class MongoConformanceHelper
{
    public static async Task<(IMongoClient Client, ServiceProvider Services)> CreateStoreProviderAsync(
        MongoTestFixture fixture,
        string dbName,
        Action<IServiceCollection>? configureServices = null,
        CancellationToken cancellationToken = default)
    {
        var client = fixture.CreateClient();
        var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: configureServices,
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, cancellationToken).ConfigureAwait(false);
        return (client, sp);
    }

    public static async Task DisposeAsync(IMongoClient? client, ServiceProvider? sp, string dbName)
    {
        if (sp is not null)
        {
            await MongoTestFixture.StopHostedServicesAsync(sp, CancellationToken.None).ConfigureAwait(false);
            await sp.DisposeAsync().ConfigureAwait(false);
        }

        if (client is not null)
        {
            try
            {
                await client.DropDatabaseAsync(dbName, CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
            }

            client.Dispose();
        }
    }
}

[Collection("MongoDb")]
public sealed class MongoOutboxStoreConformanceTests(MongoTestFixture fixture)
    : OutboxStoreConformanceTests, IAsyncLifetime
{
    private readonly string _dbName = fixture.CreateDatabaseName("aster_conf_outbox_");
    private IMongoClient? _client;
    private ServiceProvider? _sp;

    protected override bool LeaseTokenIsPerDelivery => false;

    public async Task InitializeAsync()
        => (_client, _sp) = await MongoConformanceHelper.CreateStoreProviderAsync(fixture, _dbName);

    public Task DisposeAsync()
        => MongoConformanceHelper.DisposeAsync(_client, _sp, _dbName);

    protected override Task<IOutboxStore> CreateStoreAsync(CancellationToken cancellationToken = default)
        => Task.FromResult(_sp!.GetRequiredService<IOutboxStore>());

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default)
        => MongoTestFixture.SeedOutboxAsync(_client!, _dbName, "aster_", seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default)
        => MongoTestFixture.ReadDeliveryAsync(_client!, _dbName, "aster_", deliveryId, cancellationToken);

    protected override Task AdvanceDbClockAsync(
        TimeSpan delta,
        IReadOnlyCollection<Guid>? deliveryIds = null,
        CancellationToken cancellationToken = default)
        => MongoTestFixture.AdvanceClockAsync(_client!, _dbName, "aster_", delta, deliveryIds, cancellationToken);
}

[Collection("MongoDb")]
public sealed class MongoOutboxBatchStoreConformanceTests(MongoTestFixture fixture)
    : OutboxBatchStoreConformanceTests, IAsyncLifetime
{
    private readonly string _dbName = fixture.CreateDatabaseName("aster_conf_batch_");
    private IMongoClient? _client;
    private ServiceProvider? _sp;

    public async Task InitializeAsync()
        => (_client, _sp) = await MongoConformanceHelper.CreateStoreProviderAsync(fixture, _dbName);

    public Task DisposeAsync()
        => MongoConformanceHelper.DisposeAsync(_client, _sp, _dbName);

    protected override Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(
        CancellationToken cancellationToken = default)
        => Task.FromResult((
            _sp!.GetRequiredService<IOutboxStore>(),
            _sp!.GetRequiredService<IOutboxBatchStore>()));

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default)
        => MongoTestFixture.SeedOutboxAsync(_client!, _dbName, "aster_", seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default)
        => MongoTestFixture.ReadDeliveryAsync(_client!, _dbName, "aster_", deliveryId, cancellationToken);
}

[Collection("MongoDb")]
public sealed class MongoOutboxAdminConformanceTests(MongoTestFixture fixture)
    : OutboxAdminConformanceTests, IAsyncLifetime
{
    private readonly string _dbName = fixture.CreateDatabaseName("aster_conf_admin_");
    private IMongoClient? _client;
    private ServiceProvider? _sp;

    public async Task InitializeAsync()
        => (_client, _sp) = await MongoConformanceHelper.CreateStoreProviderAsync(fixture, _dbName);

    public Task DisposeAsync()
        => MongoConformanceHelper.DisposeAsync(_client, _sp, _dbName);

    protected override Task<IOutboxAdmin> CreateStoreAsync(CancellationToken cancellationToken = default)
        => Task.FromResult(_sp!.GetRequiredService<IOutboxAdmin>());

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default)
        => MongoTestFixture.SeedOutboxAsync(_client!, _dbName, "aster_", seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default)
        => MongoTestFixture.ReadDeliveryAsync(_client!, _dbName, "aster_", deliveryId, cancellationToken);
}

[Collection("MongoDb")]
public sealed class MongoSagaStoreConformanceTests(MongoTestFixture fixture)
    : SagaStoreConformanceTests, IAsyncLifetime
{
    private readonly string _dbName = fixture.CreateDatabaseName("aster_conf_saga_");
    private readonly List<AsyncServiceScope> _scopes = [];
    private readonly object _lock = new();
    private IMongoClient? _client;
    private ServiceProvider? _sp;

    public async Task InitializeAsync()
    {
        _client = fixture.CreateClient();
        var sp = fixture.BuildServiceProvider(
            _dbName,
            configureServices: s => s.AddAsterMongoSagaStore(_ => { }),
            client: _client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None).ConfigureAwait(false);
        await sp.DisposeAsync().ConfigureAwait(false);
    }

    public async Task DisposeAsync()
    {
        foreach (var scope in _scopes)
        {
            await scope.DisposeAsync().ConfigureAwait(false);
        }

        await MongoConformanceHelper.DisposeAsync(_client, _sp, _dbName).ConfigureAwait(false);
    }

    protected override Task<ISagaStore> CreateStoreAsync(
        IReadOnlyCollection<Type> sagaTypes,
        CancellationToken cancellationToken = default)
    {
        lock (_lock)
        {
            if (_sp is null)
            {
                var services = new ServiceCollection();
                services.AddLogging();
                services.AddSingleton(_client!);
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterMongoMessaging(o =>
                {
                    o.DatabaseName = _dbName;
                    o.DefaultTransport = "mem";
                });
                services.AddAsterMongoSagaStore(o =>
                {
                    foreach (var t in sagaTypes)
                    {
                        o.Sagas.Add(t);
                    }
                });
                _sp = services.BuildServiceProvider();
            }

            var scope = _sp.CreateAsyncScope();
            _scopes.Add(scope);
            return Task.FromResult(scope.ServiceProvider.GetRequiredService<ISagaStore>());
        }
    }
}

[Collection("MongoDb")]
public sealed class MongoInboxConformanceTests(MongoTestFixture fixture)
    : InboxConformanceTests, IAsyncLifetime
{
    private readonly string _dbName = fixture.CreateDatabaseName("aster_conf_inbox_");
    private IMongoClient? _client;

    public Task InitializeAsync()
    {
        _client = fixture.CreateClient();
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        if (_client is not null)
        {
            try
            {
                await _client.DropDatabaseAsync(_dbName, CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
            }

            _client.Dispose();
        }
    }

    protected override Task<IHost> CreateConsumeHostAsync(
        Type consumerType,
        Action<IServiceCollection>? configureServices = null,
        CancellationToken cancellationToken = default)
    {
        var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(_client!);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    typeof(AsterMessagingBuilder)
                        .GetMethod(nameof(AsterMessagingBuilder.AddConsumer), BindingFlags.Instance | BindingFlags.Public)!
                        .MakeGenericMethod(consumerType)
                        .Invoke(m, null);

                    Action<EndpointConfigurator> configureEndpoint = e => e.Name = "conformance-inbox";
                    typeof(AsterMessagingBuilder)
                        .GetMethod(nameof(AsterMessagingBuilder.ConfigureEndpoint), BindingFlags.Instance | BindingFlags.Public)!
                        .MakeGenericMethod(consumerType)
                        .Invoke(m, [configureEndpoint]);
                });
                services.AddAsterMongoMessaging(o =>
                {
                    o.DatabaseName = _dbName;
                    o.DefaultTransport = "mem";
                });
                services.AddAsterMongoInbox(o => o.Consumers.Add(consumerType));
                configureServices?.Invoke(services);
            })
            .Build();

        return Task.FromResult(host);
    }

    protected override async Task<int> ReadInboxCountAsync(
        string consumerName,
        string transportName,
        string messageId,
        CancellationToken cancellationToken = default)
    {
        var coll = _client!.GetDatabase(_dbName)
            .GetCollection<BsonDocument>("aster_inbox")
            .WithReadConcern(ReadConcern.Majority)
            .WithReadPreference(ReadPreference.Primary);

        var idDoc = new BsonDocument
        {
            ["c"] = consumerName,
            ["t"] = transportName,
            ["m"] = messageId
        };

        var count = await coll.CountDocumentsAsync(new BsonDocument("_id", idDoc), cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        return (int)count;
    }
}

[Collection("MongoDb")]
public sealed class MongoDispatcherConcurrencyConformanceTests(MongoTestFixture fixture)
    : DispatcherConcurrencyConformanceTests, IAsyncLifetime
{
    private readonly string _dbName = fixture.CreateDatabaseName("aster_conf_disp_");
    private IMongoClient? _client;
    private ServiceProvider? _sp;

    public async Task InitializeAsync()
        => (_client, _sp) = await MongoConformanceHelper.CreateStoreProviderAsync(fixture, _dbName);

    public Task DisposeAsync()
        => MongoConformanceHelper.DisposeAsync(_client, _sp, _dbName);

    protected override Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(
        CancellationToken cancellationToken = default)
        => Task.FromResult((
            _sp!.GetRequiredService<IOutboxStore>(),
            _sp!.GetRequiredService<IOutboxBatchStore>()));

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default)
        => MongoTestFixture.SeedOutboxAsync(_client!, _dbName, "aster_", seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default)
        => MongoTestFixture.ReadDeliveryAsync(_client!, _dbName, "aster_", deliveryId, cancellationToken);
}
