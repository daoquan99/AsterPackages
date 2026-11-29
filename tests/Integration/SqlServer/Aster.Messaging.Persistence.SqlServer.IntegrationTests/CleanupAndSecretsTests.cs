using System.Data;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class CleanupAndSecretsTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Cleanup_DoesNotDeletePendingLeasedDeadLettered()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        await InsertOutboxRowAsync(db.ConnectionString, "msg-pending", OutboxDeliveryStatus.Pending, publishedMinutesAgo: null, createdMinutesAgo: 120);
        await InsertOutboxRowAsync(db.ConnectionString, "msg-leased", OutboxDeliveryStatus.Leased, publishedMinutesAgo: null, createdMinutesAgo: 120);
        await InsertOutboxRowAsync(db.ConnectionString, "msg-dlq", OutboxDeliveryStatus.DeadLettered, publishedMinutesAgo: null, createdMinutesAgo: 120);

        var cleanup = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        var deleted = await cleanup.DeletePublishedOlderThan(TimeSpan.Zero, batchSize: 100);

        Assert.Equal(0, deleted);
        Assert.Equal(3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task Cleanup_DeletesPublishedOnly_AfterAge()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        await InsertOutboxRowAsync(db.ConnectionString, "msg-old-pub-1", OutboxDeliveryStatus.Published, publishedMinutesAgo: 120, createdMinutesAgo: 130);
        await InsertOutboxRowAsync(db.ConnectionString, "msg-old-pub-2", OutboxDeliveryStatus.Published, publishedMinutesAgo: 90, createdMinutesAgo: 100);
        await InsertOutboxRowAsync(db.ConnectionString, "msg-recent-pub", OutboxDeliveryStatus.Published, publishedMinutesAgo: 5, createdMinutesAgo: 10);

        var cleanup = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");

        // Batch size 1 deletes oldest eligible first, second call deletes the other old row, third deletes 0 (recent kept).
        Assert.Equal(1, await cleanup.DeletePublishedOlderThan(TimeSpan.FromMinutes(60), batchSize: 1));
        Assert.Equal(1, await cleanup.DeletePublishedOlderThan(TimeSpan.FromMinutes(60), batchSize: 10));
        Assert.Equal(0, await cleanup.DeletePublishedOlderThan(TimeSpan.FromMinutes(60), batchSize: 10));

        var remaining = await db.QueryScalarAsync<string>("SELECT MessageId FROM [messaging].[OutboxMessages];");
        Assert.Equal("msg-recent-pub", remaining);
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task Cleanup_MessageWithOtherNonPublishedDelivery_Kept()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var msgId = Guid.NewGuid();
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                INSERT INTO [messaging].[OutboxMessages]
                    (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
                VALUES
                    (@msgId, N'msg-mixed', N'orders.order-created', 1, N'application/json', N'{}', N'{}', DATEADD(minute, -120, SYSUTCDATETIME()));

                INSERT INTO [messaging].[OutboxDeliveries]
                    (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc)
                VALUES
                    (NEWID(), @msgId, N't1', N'publish:orders.order-created/v1', 2, 1, DATEADD(minute, -120, SYSUTCDATETIME())),
                    (NEWID(), @msgId, N't2', N'publish:orders.order-created/v1', 0, 0, NULL);
                """;
            cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
            await cmd.ExecuteNonQueryAsync();
        }

        var cleanup = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        var deleted = await cleanup.DeletePublishedOlderThan(TimeSpan.FromMinutes(60), batchSize: 100);

        Assert.Equal(0, deleted);
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task Cleanup_Inbox_ByProcessedAt()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                INSERT INTO [messaging].[InboxMessages] (ConsumerName, TransportName, MessageId, MessageType, ProcessedAtUtc)
                VALUES
                    (N'ep-1', N'mem', N'inbox-old-1', N'orders.order-created', DATEADD(minute, -120, SYSUTCDATETIME())),
                    (N'ep-1', N'mem', N'inbox-old-2', N'orders.order-created', DATEADD(minute, -90, SYSUTCDATETIME())),
                    (N'ep-1', N'mem', N'inbox-new',   N'orders.order-created', DATEADD(minute, -5, SYSUTCDATETIME()));
                """;
            await cmd.ExecuteNonQueryAsync();
        }

        var cleanup = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        Assert.Equal(2, await cleanup.DeleteProcessedInboxOlderThan(TimeSpan.FromMinutes(60), batchSize: 10));
        Assert.Equal(0, await cleanup.DeleteProcessedInboxOlderThan(TimeSpan.FromMinutes(60), batchSize: 10));

        var remainingId = await db.QueryScalarAsync<string>("SELECT MessageId FROM [messaging].[InboxMessages];");
        Assert.Equal("inbox-new", remainingId);
    }

    [Fact]
    public async Task ConnectionString_NeverInLogsOrExceptions()
    {
        const string secretPassword = "PLACEHOLDER_SECRET_PASSWORD_DO_NOT_LEAK_998877";

        // 1. Malformed connection string passed to AddAsterSqlServerOutboxStore & AddAsterMessagingSchema.
        var badConn = $"Server=127.0.0.1;Password={secretPassword};InvalidKey====";
        var services = new ServiceCollection();

        var ex1 = Assert.Throws<MessagingConfigurationException>(() => services.AddAsterSqlServerOutboxStore(badConn));
        Assert.DoesNotContain(secretPassword, ex1.ToString(), StringComparison.Ordinal);
        Assert.Null(ex1.InnerException);

        var ex2 = Assert.Throws<MessagingConfigurationException>(() => services.AddAsterMessagingSchema(badConn));
        Assert.DoesNotContain(secretPassword, ex2.ToString(), StringComparison.Ordinal);
        Assert.Null(ex2.InnerException);

        // 2. Unreachable SQL Server through SqlServerOutboxStore + OutboxDispatcher logging.
        var unreachableConn = $"Server=127.0.0.1,1;Database=aster_nonexistent;User Id=sa;Password={secretPassword};Encrypt=False;Connect Timeout=1;";
        var store = new SqlServerOutboxStore(unreachableConn, "messaging");

        var sqlEx = await Assert.ThrowsAsync<SqlException>(() => store.Claim(10, TimeSpan.FromSeconds(30), ["mem"]));
        Assert.DoesNotContain(secretPassword, sqlEx.ToString(), StringComparison.Ordinal);

        // 3. Verify OutboxDispatcher error log never includes the connection string or password.
        var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(logCapture));
        var fakeTime = new FakeTimeProvider();

        var dispatcher = new OutboxDispatcher(
            store,
            new NoOpEnvelopePublisher(),
            new SingleTransportTopology("mem"),
            new AlwaysStartedBusState(),
            Options.Create(new OutboxDispatcherOptions()),
            loggerFactory.CreateLogger<OutboxDispatcher>(),
            fakeTime);

        await dispatcher.StartAsync(CancellationToken.None);
        try
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (logCapture.Messages.Count == 0 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(50);
            }
        }
        finally
        {
            await dispatcher.StopAsync(CancellationToken.None);
        }

        Assert.NotEmpty(logCapture.Messages);
        foreach (var line in logCapture.Messages)
        {
            Assert.DoesNotContain(secretPassword, line, StringComparison.Ordinal);
            Assert.DoesNotContain("Password=", line, StringComparison.OrdinalIgnoreCase);
        }
    }

    private static async Task InsertOutboxRowAsync(
        string connectionString,
        string messageId,
        OutboxDeliveryStatus status,
        int? publishedMinutesAgo,
        int createdMinutesAgo)
    {
        var msgId = Guid.NewGuid();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                (@msgId, @messageId, N'orders.order-created', 1, N'application/json', N'{}', N'{}', DATEADD(minute, -@createdAgo, SYSUTCDATETIME()));

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, DeadLetteredAtUtc, LeaseToken, LeaseUntilUtc)
            VALUES
                (NEWID(), @msgId, N'mem', N'publish:orders.order-created/v1', @status, 1,
                 CASE WHEN @pubAgo IS NULL THEN NULL ELSE DATEADD(minute, -@pubAgo, SYSUTCDATETIME()) END,
                 CASE WHEN @status = 3 THEN DATEADD(minute, -@createdAgo, SYSUTCDATETIME()) ELSE NULL END,
                 CASE WHEN @status = 1 THEN NEWID() ELSE NULL END,
                 CASE WHEN @status = 1 THEN DATEADD(minute, 5, SYSUTCDATETIME()) ELSE NULL END);
            """;
        cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@status", SqlDbType.TinyInt).Value = (byte)status;
        cmd.Parameters.Add("@createdAgo", SqlDbType.Int).Value = createdMinutesAgo;
        cmd.Parameters.Add("@pubAgo", SqlDbType.Int).Value = publishedMinutesAgo.HasValue ? publishedMinutesAgo.Value : DBNull.Value;
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed class NoOpEnvelopePublisher : ITransportEnvelopePublisher
    {
        public Task<Transport.TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new Transport.TransportPublishResult(true, true));

        public Task<Transport.TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new Transport.TransportPublishResult(true, true));
    }

    private sealed class SingleTransportTopology(string name) : IMessagingTopology
    {
        public string DefaultTransport => name;

        public IReadOnlyList<string> Transports => [name];

        public IReadOnlyList<Transport.EndpointDefinition> Endpoints => Array.Empty<Transport.EndpointDefinition>();

        public IReadOnlyDictionary<string, Type> EndpointConsumers => new Dictionary<string, Type>();
    }

    private sealed class AlwaysStartedBusState : IMessageBusState
    {
        public bool IsStarted => true;

        public Task WhenStarted(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Transport.ITransportCapabilities GetTransportCapabilities(string transportName) =>
            new Transport.TransportCapabilities { PublisherConfirms = true };
    }
}
