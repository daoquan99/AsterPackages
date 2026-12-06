using System.Data;
using Aster.Messaging.Persistence.Dapper.SqlServer;
using Aster.Messaging.Persistence.Dapper.Tests.Fakes;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Aster.Messaging.Persistence.Dapper.Tests;

public sealed class DapperInboxUnitTests
{
    [Fact]
    public async Task InboxMiddleware_InsertFirst_NewMessage_Calls_Next_Once_And_Commits_Session()
    {
        var fakeConn = new FakeDbConnection();
        // Inbox insert returns 1 (row inserted)
        fakeConn.ScalarHandlers.Enqueue(_ => 1);

        var services = CreateInboxServices(fakeConn, InboxDuplicateCheck.InsertFirst, out var loggerProvider);
        await using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var middleware = scope.ServiceProvider.GetServices<IConsumeMiddleware>().Single();
        var session = scope.ServiceProvider.GetRequiredService<IDapperConsumeSession>();
        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "msg-101");

        var calls = 0;
        var activeInsideNext = false;
        await middleware.Invoke(ctx, () =>
        {
            calls++;
            activeInsideNext = session.IsActive && ReferenceEquals(session.Connection, fakeConn) && session.Transaction is not null;
            return Task.CompletedTask;
        });

        Assert.Equal(1, calls);
        Assert.True(activeInsideNext);
        Assert.False(session.IsActive);
        Assert.Single(fakeConn.Transactions);
        Assert.True(fakeConn.Transactions[0].IsCommitted);
        Assert.False(fakeConn.Transactions[0].IsRolledBack);
    }

    [Fact]
    public async Task InboxMiddleware_DuplicateMessage_Skips_Next_Without_Exception_Or_Payload_Log()
    {
        var fakeConn = new FakeDbConnection();
        // Inbox insert returns null (conflict/no row inserted)
        fakeConn.ScalarHandlers.Enqueue(_ => null);

        var services = CreateInboxServices(fakeConn, InboxDuplicateCheck.InsertFirst, out var loggerProvider);
        await using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var middleware = scope.ServiceProvider.GetServices<IConsumeMiddleware>().Single();
        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "msg-dup-1");

        var calls = 0;
        await middleware.Invoke(ctx, () =>
        {
            calls++;
            return Task.CompletedTask;
        });

        Assert.Equal(0, calls);
        Assert.Single(fakeConn.Transactions);
        Assert.True(fakeConn.Transactions[0].IsRolledBack || fakeConn.Transactions[0].IsCommitted);
        Assert.Contains(loggerProvider.Entries, static e => e.EventId.Id == 3705);
        Assert.DoesNotContain(loggerProvider.Entries, static e => e.Message.Contains("secret-payload", StringComparison.Ordinal));
    }

    [Fact]
    public async Task InboxMiddleware_CheckFirst_Skips_Next_When_Existing_Row_Found()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.ScalarHandlers.Enqueue(_ => 1); // existence check finds row

        var services = CreateInboxServices(fakeConn, InboxDuplicateCheck.CheckFirst, out _);
        await using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var middleware = scope.ServiceProvider.GetServices<IConsumeMiddleware>().Single();
        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "msg-chk-dup");

        var calls = 0;
        await middleware.Invoke(ctx, () =>
        {
            calls++;
            return Task.CompletedTask;
        });

        Assert.Equal(0, calls);
    }

    [Fact]
    public async Task InboxMiddleware_When_Next_Throws_Rolls_Back_And_Clears_Session()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.ScalarHandlers.Enqueue(_ => 1);

        var services = CreateInboxServices(fakeConn, InboxDuplicateCheck.InsertFirst, out _);
        await using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var middleware = scope.ServiceProvider.GetServices<IConsumeMiddleware>().Single();
        var session = scope.ServiceProvider.GetRequiredService<IDapperConsumeSession>();
        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "msg-fail");

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            middleware.Invoke(ctx, () => throw new InvalidOperationException("handler boom")));

        Assert.False(session.IsActive);
        Assert.Single(fakeConn.Transactions);
        Assert.False(fakeConn.Transactions[0].IsCommitted);
        Assert.True(fakeConn.Transactions[0].IsRolledBack);
    }

    [Fact]
    public async Task InboxMiddleware_Propagates_NonInbox_Unique_Constraint_Violation()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.ScalarHandlers.Enqueue(_ => throw new PostgresException(
            "duplicate key value violates unique constraint",
            "ERROR",
            "ERROR",
            "23505",
            constraintName: "PK_Orders"));

        var services = CreateInboxServices(fakeConn, InboxDuplicateCheck.InsertFirst, out _, usePostgreSql: true);
        await using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var middleware = scope.ServiceProvider.GetServices<IConsumeMiddleware>().Single();
        var ctx = CreateMiddlewareContext(scope.ServiceProvider, typeof(SampleDapperConsumer), "msg-orders-pk");

        await Assert.ThrowsAsync<PostgresException>(() => middleware.Invoke(ctx, () => Task.CompletedTask));
    }

    [Fact]
    public async Task SqlServer_TryInsertInboxFirst_DoesNotEmitSerializableRangeLockHints()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();
        fakeConn.ScalarHandlers.Enqueue(_ => 1);

        var provider = new SqlServerDapperPersistenceProvider();
        var inserted = await provider.TryInsertInboxFirstAsync(
            fakeConn,
            tx,
            "messaging",
            new InboxInsertRecord("ep", "mem", "msg-1", "test.evt", DateTime.UtcNow),
            TimeSpan.FromSeconds(5),
            CancellationToken.None);

        Assert.True(inserted);
        var cmd = Assert.Single(fakeConn.Commands);
        Assert.DoesNotContain("UPDLOCK", cmd.CommandText, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("HOLDLOCK", cmd.CommandText, StringComparison.OrdinalIgnoreCase);
    }

    private static ServiceCollection CreateInboxServices(
        FakeDbConnection fakeConn,
        InboxDuplicateCheck mode,
        out CapturingLoggerProvider loggerProvider,
        bool usePostgreSql = false)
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

        if (usePostgreSql)
        {
            services.AddAsterDapperPostgreSql(o =>
            {
                o.ConnectionFactory = _ => fakeConn;
                o.ValidateSchemaOnStartup = false;
            });
        }
        else
        {
            services.AddAsterDapperSqlServer(o =>
            {
                o.ConnectionFactory = _ => fakeConn;
                o.ValidateSchemaOnStartup = false;
            });
        }

        services.AddAsterDapperInbox(o =>
        {
            o.Consumers.Add(typeof(SampleDapperConsumer));
            o.DuplicateCheck = mode;
        });

        return services;
    }

    private static ConsumeMiddlewareContext CreateMiddlewareContext(IServiceProvider sp, Type consumerType, string messageId)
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
            new Dictionary<string, string>(StringComparer.Ordinal),
            "{\"orderId\":\"secret-payload\"}"u8.ToArray());

        return new ConsumeMiddlewareContext(new TestConsumeContext(envelope), consumerType, "ep", "in-memory", sp);
    }

    private sealed class TestConsumeContext(MessageEnvelope envelope) : ConsumeContext
    {
        public override MessageEnvelope Envelope => envelope;
        public override CancellationToken CancellationToken => CancellationToken.None;
        public override IPublishEndpoint PublishEndpoint => throw new NotSupportedException();
        public override ISendEndpointProvider SendEndpointProvider => throw new NotSupportedException();
    }
}
