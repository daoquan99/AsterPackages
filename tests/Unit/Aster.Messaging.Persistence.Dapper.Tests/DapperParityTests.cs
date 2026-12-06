using System.Collections.Frozen;
using System.Data;
using System.Data.Common;
using Aster.Messaging.Persistence.Dapper.Tests.Fakes;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Aster.Messaging.Persistence.Dapper.Tests;

public sealed class DapperParityTests
{
    [Fact]
    public async Task InboxMiddleware_Uses_EndpointName_Not_ConsumerTypeFullName()
    {
        var fakeConn = new FakeDbConnection();
        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);
        using var sp = BuildInboxServiceProvider(provider, InboxDuplicateCheck.InsertFirst, out _);
        using var scope = sp.CreateScope();

        var middleware = scope.ServiceProvider.GetServices<IConsumeMiddleware>().Single();
        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "orders-queue", "msg-ep-1");

        await middleware.Invoke(ctx, () => Task.CompletedTask);

        var inserted = Assert.Single(provider.InboxInserts);
        Assert.Equal("orders-queue", inserted.ConsumerName);
    }

    [Fact]
    public async Task InboxMiddleware_CheckFirst_Probes_Exists_Without_Transaction_Then_Inserts_Before_Next()
    {
        var fakeConn = new FakeDbConnection();
        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);
        using var sp = BuildInboxServiceProvider(provider, InboxDuplicateCheck.CheckFirst, out _);
        using var scope = sp.CreateScope();

        var middleware = scope.ServiceProvider.GetServices<IConsumeMiddleware>().Single();
        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "orders-queue", "msg-chk-order");

        await middleware.Invoke(ctx, () =>
        {
            provider.Trace.Add(("Next", DapperConsumeSessionAmbient.Current?.Transaction is not null));
            return Task.CompletedTask;
        });

        Assert.Equal(
        [
            ("ExistsInbox", false),
            ("TryInsertInboxFirst", true),
            ("Next", true),
        ],
        provider.Trace);
    }

    [Fact]
    public async Task OutboxPublisher_Publish_Destination_Includes_SchemaVersion_And_Null_RoutingKey()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);
        using var sp = BuildOutboxServiceProvider(provider);
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await publisher.EnqueueAsync(
            fakeConn,
            tx,
            new SampleDapperEvent("ord-v1"),
            new DapperOutboxPublishOptions { PartitionKey = "part-1" });

        var delivery = Assert.Single(provider.SingleDeliveries);
        Assert.Equal("publish:test.dapper.sample-event/v1", delivery.Destination);
        Assert.Null(delivery.RoutingKey);
    }

    [Fact]
    public async Task OutboxPublisher_NonJson_ContentType_Throws_NotSupportedException()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);
        using var sp = BuildOutboxServiceProvider(provider, new BinaryEnvelopeFactory());
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await Assert.ThrowsAsync<NotSupportedException>(() =>
            publisher.EnqueueAsync(fakeConn, tx, new SampleDapperEvent("ord-bin")));
        Assert.Empty(provider.SingleDeliveries);
    }

    [Fact]
    public async Task OutboxPublisher_SendTo_Validates_EndpointAddress_Format()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);
        using var sp = BuildOutboxServiceProvider(provider);
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueAsync(
                fakeConn,
                tx,
                new SampleDapperEvent("ord-bad-ep"),
                new DapperOutboxPublishOptions { SendTo = "Invalid Endpoint Name!" }));
    }

    [Fact]
    public async Task OutboxPublisher_Batch_AllScheduled_Different_Times_Uses_Bulk_While_Mixed_Falls_Back()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);
        var now = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        using var sp = BuildOutboxServiceProvider(provider, timeProvider: new FakeTimeProvider(now));
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        var futureMessages = Enumerable.Range(0, 32).Select(i => new SampleDapperEvent($"f-{i}")).ToArray();
        await batchPublisher.EnqueueBatchAsync(
            fakeConn,
            tx,
            futureMessages,
            m => new DapperOutboxPublishOptions
            {
                NotBefore = now.AddMinutes(int.Parse(m.OrderId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture) + 1),
            });

        Assert.Equal(1, provider.BulkCalls);
        Assert.Equal(0, provider.MultiRowCalls);

        var mixedMessages = Enumerable.Range(0, 32).Select(i => new SampleDapperEvent($"m-{i}")).ToArray();
        await batchPublisher.EnqueueBatchAsync(
            fakeConn,
            tx,
            mixedMessages,
            m => m.OrderId == "m-0" ? null : new DapperOutboxPublishOptions { NotBefore = now.AddMinutes(5) });

        Assert.Equal(1, provider.BulkCalls);
        Assert.Equal(1, provider.MultiRowCalls);
    }

    [Fact]
    public async Task CleanupService_StartAsync_Logs_3716_When_ProcessedInboxRetention_Below_ReplayHorizon()
    {
        var loggerProvider = new CapturingLoggerProvider();
        var fakeConn = new FakeDbConnection();
        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
        RegisterFakeProvider(services, provider);
        services.AddAsterDapperMessagingCleanup(o =>
        {
            o.Enabled = false;
            o.ProcessedInboxRetention = TimeSpan.FromHours(1);
            o.ReplayHorizon = TimeSpan.FromHours(24);
        });

        await using var sp = services.BuildServiceProvider();
        var cleanupService = sp.GetServices<IHostedService>()
            .OfType<DapperMessagingCleanupService>()
            .Single();

        await cleanupService.StartAsync(CancellationToken.None);
        await cleanupService.StopAsync(CancellationToken.None);

        Assert.Contains(loggerProvider.Entries, static e => e.EventId.Id == 3716 && e.Level == LogLevel.Warning);
    }

    [Fact]
    public async Task AddAsterDapperInbox_Without_AddLogging_Resolves_And_Executes_Middleware()
    {
        var fakeConn = new FakeDbConnection();
        var provider = new RecordingDapperProvider(fakeConn, existsResult: false, insertResult: true);

        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
            m.AddConsumer<SampleDapperConsumer>();
        });
        RegisterFakeProvider(services, provider);
        services.AddAsterDapperInbox(o =>
        {
            o.Consumers.Add(typeof(SampleDapperConsumer));
        });

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var middleware = scope.ServiceProvider.GetRequiredService<DapperInboxConsumeMiddleware>();
        var middlewares = scope.ServiceProvider.GetServices<IConsumeMiddleware>();
        Assert.Contains(middlewares, static m => m is DapperInboxConsumeMiddleware);

        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "ep-no-logging", "msg-no-log");
        var invoked = false;
        await middleware.Invoke(ctx, () =>
        {
            invoked = true;
            return Task.CompletedTask;
        });

        Assert.True(invoked);
        Assert.Single(provider.InboxInserts);
    }

    private static ServiceProvider BuildInboxServiceProvider(
        RecordingDapperProvider provider,
        InboxDuplicateCheck mode,
        out CapturingLoggerProvider loggerProvider)
    {
        var capturing = new CapturingLoggerProvider();
        loggerProvider = capturing;
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(capturing));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
            m.AddConsumer<SampleDapperConsumer>();
        });
        RegisterFakeProvider(services, provider);
        services.AddAsterDapperInbox(o =>
        {
            o.Consumers.Add(typeof(SampleDapperConsumer));
            o.DuplicateCheck = mode;
        });
        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildOutboxServiceProvider(
        RecordingDapperProvider provider,
        IMessageEnvelopeFactory? envelopeFactory = null,
        TimeProvider? timeProvider = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        if (timeProvider is not null)
        {
            services.AddSingleton(timeProvider);
        }

        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
            m.UseDefaultTransport("in-memory");
        });

        if (envelopeFactory is not null)
        {
            services.AddSingleton(envelopeFactory);
        }

        RegisterFakeProvider(services, provider);
        return services.BuildServiceProvider();
    }

    private static void RegisterFakeProvider(IServiceCollection services, RecordingDapperProvider provider)
    {
        AsterDapperPersistenceServiceCollectionExtensions.RegisterProviderCore(
            services,
            provider.ProviderName,
            provider.ValidateSchemaName,
            _ => provider,
            o =>
            {
                o.ConnectionString = "Server=localhost;Database=Fake";
                o.DefaultTransport = "in-memory";
                o.ValidateSchemaOnStartup = false;
            });
    }

    private static ConsumeMiddlewareContext CreateMiddlewareContext(
        IServiceProvider sp,
        Type consumerType,
        string endpointName,
        string messageId)
    {
        var envelope = new MessageEnvelope(
            messageId,
            "test.dapper.sample-event",
            1,
            "application/json",
            DateTimeOffset.UtcNow,
            null,
            null,
            null,
            null,
            null,
            FrozenDictionary<string, string>.Empty,
            "{}"u8.ToArray());

        return new ConsumeMiddlewareContext(new TestConsumeContext(envelope), consumerType, endpointName, "in-memory", sp);
    }

    private sealed class TestConsumeContext(MessageEnvelope envelope) : ConsumeContext
    {
        public override MessageEnvelope Envelope => envelope;
        public override CancellationToken CancellationToken => CancellationToken.None;
        public override IPublishEndpoint PublishEndpoint => throw new NotSupportedException();
        public override ISendEndpointProvider SendEndpointProvider => throw new NotSupportedException();
    }

    private sealed class BinaryEnvelopeFactory : IMessageEnvelopeFactory
    {
        public MessageEnvelope Create<TMessage>(TMessage message, MessageOptions? options = null) where TMessage : notnull =>
            Create((object)message, options);

        public MessageEnvelope Create(object message, MessageOptions? options = null) =>
            new(
                options?.MessageId ?? "bin-1",
                "test.dapper.sample-event",
                1,
                "application/octet-stream",
                DateTimeOffset.UtcNow,
                null,
                null,
                null,
                null,
                null,
                FrozenDictionary<string, string>.Empty,
                new byte[] { 1, 2, 3 });
    }

    private sealed class RecordingDapperProvider(FakeDbConnection connection, bool existsResult, bool insertResult)
        : IDapperPersistenceProvider
    {
        public string ProviderName => "Fake";
        public List<(string Step, bool HasTransaction)> Trace { get; } = [];
        public List<InboxInsertRecord> InboxInserts { get; } = [];
        public List<OutboxDeliveryRecord> SingleDeliveries { get; } = [];
        public int BulkCalls { get; private set; }
        public int MultiRowCalls { get; private set; }

        public void ValidateSchemaName(string? schema, List<string> errors) =>
            DapperSchemaValidation.ValidateCommonSchema(schema, ProviderName, errors);

        public DbConnection CreateConnection(IServiceProvider serviceProvider, AsterDapperMessagingOptions options, ILogger logger) =>
            connection;

        public bool IsTransientConflict(Exception exception) => false;

        public Task EnsureSchemaAsync(DbConnection c, string schema, TimeSpan commandTimeout, CancellationToken ct) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<string>> ValidateStartupSchemaAsync(DbConnection c, string schema, TimeSpan commandTimeout, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public Task EnqueueSingleAsync(
            DbConnection c,
            DbTransaction tx,
            string schema,
            OutboxMessageRecord message,
            IReadOnlyList<OutboxDeliveryRecord> deliveries,
            TimeSpan commandTimeout,
            CancellationToken ct)
        {
            SingleDeliveries.AddRange(deliveries);
            return Task.CompletedTask;
        }

        public Task EnqueueBatchMultiRowAsync(
            DbConnection c,
            DbTransaction tx,
            string schema,
            IReadOnlyList<OutboxMessageRecord> messages,
            IReadOnlyList<OutboxDeliveryRecord> deliveries,
            TimeSpan commandTimeout,
            CancellationToken ct)
        {
            MultiRowCalls++;
            return Task.CompletedTask;
        }

        public Task BulkInsertBatchAsync(
            DbConnection c,
            DbTransaction tx,
            string schema,
            IReadOnlyList<OutboxMessageRecord> messages,
            IReadOnlyList<OutboxDeliveryRecord> deliveries,
            TimeSpan commandTimeout,
            CancellationToken ct)
        {
            BulkCalls++;
            return Task.CompletedTask;
        }

        public Task<bool> ExistsInboxAsync(
            DbConnection c,
            DbTransaction? tx,
            string schema,
            string consumerName,
            string transportName,
            string messageId,
            TimeSpan commandTimeout,
            CancellationToken ct)
        {
            Trace.Add(("ExistsInbox", tx is not null));
            return Task.FromResult(existsResult);
        }

        public Task<bool> TryInsertInboxFirstAsync(
            DbConnection c,
            DbTransaction tx,
            string schema,
            InboxInsertRecord record,
            TimeSpan commandTimeout,
            CancellationToken ct)
        {
            Trace.Add(("TryInsertInboxFirst", tx is not null));
            InboxInserts.Add(record);
            return Task.FromResult(insertResult);
        }

        public Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimAsync(DbConnection c, string schema, int batchSize, TimeSpan leaseDuration, IReadOnlyCollection<string> transportNames, DateTime? utcNowOverride, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> MarkPublishedAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, DateTime? utcNowOverride, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<IReadOnlyList<Guid>> MarkPublishedBatchAsync(DbConnection c, string schema, IReadOnlyList<OutboxLeaseRef> deliveries, DateTime? utcNowOverride, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> RescheduleAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, TimeSpan delay, DateTime? nextAttemptAtUtcOverride, string error, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> MarkDeadLetteredAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, DateTime? utcNowOverride, string error, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> ReleaseLeaseAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<OutboxStatistics> GetStatisticsAsync(DbConnection c, string schema, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLetteredAsync(DbConnection c, string schema, int maxCount, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> ReplayAsync(DbConnection c, string schema, IReadOnlyCollection<Guid> deliveryIds, DateTime? utcNowOverride, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> CancelScheduledAsync(DbConnection c, string schema, string messageId, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> DeletePublishedOutboxOlderThanAsync(DbConnection c, string schema, TimeSpan age, DateTime? cutoffUtcOverride, int batchSize, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> DeleteProcessedInboxOlderThanAsync(DbConnection c, string schema, TimeSpan age, DateTime? cutoffUtcOverride, int batchSize, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> DeleteCompletedSagasOlderThanAsync(DbConnection c, string schema, TimeSpan age, DateTime? cutoffUtcOverride, int batchSize, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<RawSagaRow?> LoadSagaAsync(DbConnection c, DbTransaction? tx, string schema, string sagaName, string correlationId, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task InsertSagaAsync(DbConnection c, DbTransaction? tx, string schema, RawSagaInsertRecord record, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<SagaUpdateOutcome> UpdateSagaAsync(DbConnection c, DbTransaction? tx, string schema, RawSagaUpdateRecord record, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
    }
}
