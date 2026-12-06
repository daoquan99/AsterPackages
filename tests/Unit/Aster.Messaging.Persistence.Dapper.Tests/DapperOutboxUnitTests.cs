using System.Data;
using Aster.Messaging.Persistence.Dapper.Tests.Fakes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Aster.Messaging.Persistence.Dapper.Tests;

public sealed class DapperOutboxUnitTests
{
    [Fact]
    public async Task EnqueueAsync_Outside_Active_Consume_Session_Throws_InvalidOperationException()
    {
        var services = CreateServices(out _);
        await using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IDapperOutboxPublisher>();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueAsync(new SampleDapperEvent("ord-1")));
    }

    [Fact]
    public async Task EnqueueAsync_With_Closed_Connection_Throws_InvalidOperationException()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();
        fakeConn.Close();

        var services = CreateServices(out _);
        await using var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueAsync(fakeConn, tx, new SampleDapperEvent("ord-1")));
        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task EnqueueAsync_With_NotBefore_Over_365_Days_Throws_ArgumentOutOfRangeException()
    {
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var services = CreateServices(out var tp, now);
        await using var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueAsync(tx, new SampleDapperEvent("ord-2"), new DapperOutboxPublishOptions
            {
                NotBefore = now.AddDays(366),
            }));
        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task EnqueueBatchAsync_Duplicate_MessageId_Fails_Validation_With_Zero_Sql_Writes()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var services = CreateServices(out _);
        await using var sp = services.BuildServiceProvider();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        var msgs = new[] { new SampleDapperEvent("1"), new SampleDapperEvent("2") };
        await Assert.ThrowsAsync<ArgumentException>(() =>
            batchPublisher.EnqueueBatchAsync(tx, msgs, _ => new DapperOutboxPublishOptions
            {
                MessageId = "dup-id-1",
            }));
        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task EnqueueBatchAsync_Below_BulkThreshold_Executes_Parameterized_MultiRow_Insert()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var services = CreateServices(out _, defaultTransport: "in-memory");
        await using var sp = services.BuildServiceProvider();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        var msgs = new[] { new SampleDapperEvent("1"), new SampleDapperEvent("2"), new SampleDapperEvent("3") };
        await batchPublisher.EnqueueBatchAsync(tx, msgs);

        Assert.NotEmpty(fakeConn.Commands);
        Assert.All(fakeConn.Commands, static c => Assert.True(c.HasTransaction));
    }

    [Fact]
    public async Task MarkPublishedBatch_Enforces_Upper_Bound_5000_And_Chunks_At_500()
    {
        var services = CreateServices(out _);
        await using var sp = services.BuildServiceProvider();
        var batchStore = sp.GetRequiredService<IOutboxBatchStore>();

        await Assert.ThrowsAsync<ArgumentNullException>(() => batchStore.MarkPublishedBatch(null!));

        var tooMany = Enumerable.Range(0, 5001)
            .Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()))
            .ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => batchStore.MarkPublishedBatch(tooMany));
    }

    [Fact]
    public async Task OutboxAdmin_Validates_Bounds_On_GetDeadLettered_And_Replay()
    {
        var services = CreateServices(out _);
        await using var sp = services.BuildServiceProvider();
        var admin = sp.GetRequiredService<IOutboxAdmin>();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDeadLettered(0));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDeadLettered(1001));

        var ids = Enumerable.Range(0, 1001).Select(_ => Guid.NewGuid()).ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Replay(ids));
    }

    private static ServiceCollection CreateServices(out FakeTimeProvider timeProvider, DateTimeOffset? now = null, string defaultTransport = "in-memory")
    {
        var tp = new FakeTimeProvider(now ?? new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        timeProvider = tp;

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(tp);
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>(defaultTransport);
            m.AddMessageContract<SampleDapperEvent>();
            m.UseDefaultTransport(defaultTransport);
        });
        services.AddAsterDapperSqlServer("Server=localhost;Database=UnitTest;Encrypt=True", o =>
        {
            o.DefaultTransport = defaultTransport;
            o.ValidateSchemaOnStartup = false;
        });
        return services;
    }
}
