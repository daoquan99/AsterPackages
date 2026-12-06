using Aster.Messaging.Persistence.Dapper.SqlServer;
using Aster.Messaging.Persistence.Dapper.Tests.Fakes;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Xunit;

namespace Aster.Messaging.Persistence.Dapper.Tests;

public sealed class DapperSagaAndCleanupUnitTests
{
    [Fact]
    public async Task SagaStore_Rejects_Payload_Over_1MiB_Utf8()
    {
        var fakeConn = new FakeDbConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperSqlServer(o =>
        {
            o.ConnectionFactory = _ => fakeConn;
            o.ValidateSchemaOnStartup = false;
        });
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(SampleDapperSagaData)));

        await using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<ISagaStore>();
        Assert.True(store.CanStore(typeof(SampleDapperSagaData)));

        var huge = new SampleDapperSagaData { Status = new string('x', 1024 * 1024 + 10) };
        var instance = new SagaInstance<SampleDapperSagaData>("sample-saga", "corr-1", "active", huge, null, null);

        await Assert.ThrowsAsync<SagaDataTooLargeException>(() => store.Insert(instance, CancellationToken.None));
        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task SagaStore_Update_Rejects_Missing_ConcurrencyToken()
    {
        var fakeConn = new FakeDbConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperSqlServer(o =>
        {
            o.ConnectionFactory = _ => fakeConn;
            o.ValidateSchemaOnStartup = false;
        });
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(SampleDapperSagaData)));

        await using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<ISagaStore>();

        var instance = new SagaInstance<SampleDapperSagaData>("sample-saga", "corr-2", "active", new SampleDapperSagaData { Status = "ok" }, null, null);
        await Assert.ThrowsAsync<SagaConcurrencyException>(() => store.Update(instance, CancellationToken.None));
        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task SagaStore_Insert_Duplicate_Pk_Maps_To_SagaConcurrencyException_And_Ignores_Other_Constraints()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.NonQueryHandlers.Enqueue(_ => throw new PostgresException("dup", "ERROR", "ERROR", "23505", constraintName: "PK_SagaStates"));
        fakeConn.NonQueryHandlers.Enqueue(_ => throw new PostgresException("other", "ERROR", "ERROR", "23505", constraintName: "UX_Other"));

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperPostgreSql(o =>
        {
            o.ConnectionFactory = _ => fakeConn;
            o.ValidateSchemaOnStartup = false;
        });
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(SampleDapperSagaData)));

        await using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<ISagaStore>();

        var instance1 = new SagaInstance<SampleDapperSagaData>("sample-saga", "corr-3", "active", new SampleDapperSagaData { Status = "a" }, null, null);
        await Assert.ThrowsAsync<SagaConcurrencyException>(() => store.Insert(instance1, CancellationToken.None));

        var instance2 = new SagaInstance<SampleDapperSagaData>("sample-saga", "corr-4", "active", new SampleDapperSagaData { Status = "b" }, null, null);
        await Assert.ThrowsAsync<PostgresException>(() => store.Insert(instance2, CancellationToken.None));
    }

    [Fact]
    public async Task CleanupStore_Validates_Positive_BatchSize_And_NonNegative_Age()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperSqlServer("Server=localhost;Database=A", o => o.ValidateSchemaOnStartup = false);

        await using var sp = services.BuildServiceProvider();
        var cleanup = sp.GetRequiredService<IMessagingCleanupStore>();
        var sagaCleanup = sp.GetRequiredService<ISagaCleanupStore>();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => cleanup.DeletePublishedOlderThan(TimeSpan.FromDays(1), 0));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => cleanup.DeleteProcessedInboxOlderThan(TimeSpan.FromSeconds(-1), 10));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => sagaCleanup.DeleteCompletedSagasOlderThan(TimeSpan.FromDays(1), 0));
    }

    [Fact]
    public void AddAsterDapperMessagingCleanup_Registers_HostedService_And_Stores()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperSqlServer("Server=localhost;Database=A", o => o.ValidateSchemaOnStartup = false);
        services.AddAsterDapperMessagingCleanup(o => o.BatchSize = 250);

        using var sp = services.BuildServiceProvider();
        Assert.Contains(sp.GetServices<IHostedService>(), static h => h.GetType().Name.Contains("Cleanup", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SagaStore_Load_Rejects_Overlength_SagaName_And_CorrelationId()
    {
        var fakeConn = new FakeDbConnection();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        services.AddAsterDapperSqlServer(o =>
        {
            o.ConnectionFactory = _ => fakeConn;
            o.ValidateSchemaOnStartup = false;
        });
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(SampleDapperSagaData)));

        await using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<ISagaStore>();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            store.Load<SampleDapperSagaData>(new string('s', 201), "corr-ok", CancellationToken.None));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            store.Load<SampleDapperSagaData>("sample-saga", new string('c', 129), CancellationToken.None));
        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task SqlServerProvider_DirectEntrypoints_RejectOverlengthStrings_InsteadOfTruncating()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();
        var provider = new SqlServerDapperPersistenceProvider();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            provider.LoadSagaAsync(fakeConn, tx, "messaging", new string('s', 201), "c1", TimeSpan.FromSeconds(5), CancellationToken.None));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            provider.LoadSagaAsync(fakeConn, tx, "messaging", "s1", new string('c', 129), TimeSpan.FromSeconds(5), CancellationToken.None));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            provider.ExistsInboxAsync(fakeConn, tx, "messaging", new string('e', 201), "mem", "m1", TimeSpan.FromSeconds(5), CancellationToken.None));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            provider.TryInsertInboxFirstAsync(
                fakeConn,
                tx,
                "messaging",
                new InboxInsertRecord("ep", "mem", new string('m', 129), "evt", DateTime.UtcNow),
                TimeSpan.FromSeconds(5),
                CancellationToken.None));

        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task AddAsterDapperSagaStore_RegistersHandlerType_MatchingStartupSagaValidator()
    {
        var fakeConn = new FakeDbConnection();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
                    m.AddSaga<SampleDapperHandlerSaga, SampleDapperSagaData>(s =>
                    {
                        s.Name = "sample-dapper-handler-saga";
                        s.Event<SampleDapperSagaStart>(e => e.CorrelationId).StartsSaga().InStates(SagaStates.Initial);
                    });
                });
                services.AddAsterDapperSqlServer(o =>
                {
                    o.ConnectionFactory = _ => fakeConn;
                    o.ValidateSchemaOnStartup = false;
                });
                services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(SampleDapperHandlerSaga)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var store = host.Services.GetRequiredService<ISagaStore>();
            Assert.True(store.CanStore(typeof(SampleDapperHandlerSaga)));
            Assert.False(store.CanStore(typeof(SampleDapperSagaData)));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [AsterMessage("test.dapper.saga-start", 1)]
    public sealed record SampleDapperSagaStart(string CorrelationId);

    public sealed class SampleDapperHandlerSaga : ISagaHandler<SampleDapperSagaData, SampleDapperSagaStart>
    {
        public Task Handle(SagaContext<SampleDapperSagaData, SampleDapperSagaStart> context) => Task.CompletedTask;
    }
}
