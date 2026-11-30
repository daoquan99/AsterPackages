using System.Data;
using System.Security.Cryptography;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

/// <summary>
/// Fix round 1 (w2-persistence): real SQL 1205 classification/retry and RabbitMQ channel-level refusal through the outbox dispatcher.
/// </summary>
[Collection(SqlServerTestGroup.Name)]
public sealed class Phase6DeadlockAndRefusalTests(SqlServerContainerFixture fixture)
{
    private const string RabbitMqImage = "rabbitmq:4.1-management";

    [Fact]
    public async Task IsDeadlock1205_RealSqlExceptions_OnlyDeadlockClassified()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);
        await SqlDeadlockHarness.CreateProbeTableAsync(db.ConnectionString);

        // 1. A genuine deadlock victim SqlException (error 1205) is classified as deadlock, also when wrapped.
        var deadlock = await SqlDeadlockHarness.ProvokeDeadlockVictimAsync(db.ConnectionString);
        Assert.Equal(1205, deadlock.Number);
        Assert.True(SqlServerOutboxStore.IsDeadlock1205(deadlock));
        Assert.True(SqlServerOutboxStore.IsDeadlock1205(new InvalidOperationException("wrapper", deadlock)));

        // 2. Unique/PK violation (2627) is not a deadlock.
        var duplicate = await Assert.ThrowsAsync<SqlException>(() =>
            db.ExecuteSqlAsync("INSERT INTO [dbo].[DeadlockProbe] (Id, V) VALUES (1, 0);"));
        Assert.Equal(2627, duplicate.Number);
        Assert.False(SqlServerOutboxStore.IsDeadlock1205(duplicate));

        // 3. Lock request timeout (1222) is not a deadlock.
        var lockTimeout = await SqlDeadlockHarness.ProvokeLockTimeoutAsync(db.ConnectionString);
        Assert.Equal(1222, lockTimeout.Number);
        Assert.False(SqlServerOutboxStore.IsDeadlock1205(lockTimeout));

        // 4. The retry wrapper does not retry a non-deadlock SqlException.
        var attempts = 0;
        var propagated = await Assert.ThrowsAsync<SqlException>(() =>
            SqlServerOutboxStore.ExecuteWithDeadlockRetry<int>(async ct =>
            {
                attempts++;
                await db.ExecuteSqlAsync("INSERT INTO [dbo].[DeadlockProbe] (Id, V) VALUES (2, 0);", ct);
                return 0;
            }));
        Assert.Equal(2627, propagated.Number);
        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task ExecuteWithDeadlockRetry_RealSql1205_VictimRetried_Succeeds()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);
        await SqlDeadlockHarness.CreateProbeTableAsync(db.ConnectionString);
        var deadlocksBefore = await SqlDeadlockHarness.GetDeadlockCountAsync(db.ConnectionString);

        var attempts = 0;
        Exception? firstFailure = null;
        var result = await SqlServerOutboxStore.ExecuteWithDeadlockRetry(async ct =>
        {
            attempts++;
            if (attempts == 1)
            {
                // First attempt is forced to be the deadlock victim (real SQL 1205, default classifier).
                var victimError = await SqlDeadlockHarness.ProvokeDeadlockVictimAsync(db.ConnectionString, ct);
                firstFailure = victimError;
                throw victimError;
            }

            await db.ExecuteSqlAsync("UPDATE [dbo].[DeadlockProbe] SET V = V + 100 WHERE Id IN (1, 2);", ct);
            return "committed";
        });

        Assert.Equal("committed", result);
        Assert.Equal(2, attempts);
        var sqlFailure = Assert.IsType<SqlException>(firstFailure);
        Assert.Equal(1205, sqlFailure.Number);
        Assert.True(await SqlDeadlockHarness.GetDeadlockCountAsync(db.ConnectionString) > deadlocksBefore);

        // Winner session (+1 on both rows) committed, victim rolled back, retry (+100 on both rows) committed.
        Assert.Equal(101, await db.QueryScalarAsync<int>("SELECT V FROM [dbo].[DeadlockProbe] WHERE Id = 1;"));
        Assert.Equal(101, await db.QueryScalarAsync<int>("SELECT V FROM [dbo].[DeadlockProbe] WHERE Id = 2;"));
    }

    [Fact]
    public async Task ChannelLevelRefusal_OutboxDispatcher_DeadLettersAfterMaxAttempts()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        await using var rabbit = new RabbitMqBuilder(RabbitMqImage)
            .WithUsername("guest")
            .WithPassword("guest")
            .Build();

        using (var startCts = new CancellationTokenSource(TimeSpan.FromMinutes(3)))
        {
            await rabbit.StartAsync(startCts.Token);
        }

        // Transport user may configure (declare exchanges) and read, but has no write permission on any real exchange:
        // the broker refuses basic.publish with a channel-level 403 ACCESS_REFUSED while the connection stays open.
        const string limitedUser = "aster-limited";
        var limitedPassword = "p" + Convert.ToHexString(RandomNumberGenerator.GetBytes(12)).ToLowerInvariant();
        await RabbitCtlAsync(rabbit, "add_user", limitedUser, limitedPassword);
        await RabbitCtlAsync(rabbit, "set_permissions", "-p", "/", limitedUser, ".*", "^aster-never$", ".*");

        var mappedPort = rabbit.GetMappedPublicPort(5672);
        var limitedUri = $"amqp://{limitedUser}:{limitedPassword}@{rabbit.Hostname}:{mappedPort}/";

        using var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.SetMinimumLevel(LogLevel.Trace);
            b.AddProvider(logCapture);
        });

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<RabbitMqTransport>("rabbit", t =>
                    {
                        t.ConnectionString(limitedUri);
                        t.PublisherConfirms = true;
                        t.PublishTimeout = TimeSpan.FromSeconds(10);
                    });
                    m.AddMessageContract<OrderCreatedEvent>();
                });

                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
            })
            .Build();

        await host.StartAsync();
        try
        {
            await using (var scope = host.Services.CreateAsyncScope())
            {
                var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();
                var orderId = Guid.NewGuid();
                ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = "ORD-REFUSED-1", Amount = 1m });
                await outbox.EnqueueAsync(new OrderCreatedEvent(orderId, "ORD-REFUSED-1", 1m));
                await ordersDb.SaveChangesAsync();
            }

            var deliveryId = await db.QueryScalarAsync<Guid>("SELECT TOP (1) Id FROM [messaging].[OutboxDeliveries];");

            const int maxAttempts = 3;
            var dispatcher = new OutboxDispatcher(
                host.Services.GetRequiredService<IOutboxStore>(),
                host.Services.GetRequiredService<ITransportEnvelopePublisher>(),
                host.Services.GetRequiredService<IMessagingTopology>(),
                host.Services.GetRequiredService<IMessageBusState>(),
                Options.Create(new OutboxDispatcherOptions
                {
                    BatchSize = 10,
                    MaxAttempts = maxAttempts,
                    LeaseDuration = TimeSpan.FromSeconds(30),
                    PublishTimeout = TimeSpan.FromSeconds(10),
                    InitialRetryDelay = TimeSpan.FromSeconds(10),
                    MaxRetryDelay = TimeSpan.FromSeconds(30),
                    StatisticsInterval = TimeSpan.Zero,
                }),
                loggerFactory.CreateLogger<OutboxDispatcher>());

            using var runCts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            for (var attempt = 1; attempt <= maxAttempts; attempt++)
            {
                // Exactly one claim + one publish attempt per run: the refusal is charged as an attempt
                // (not treated as TransportUnavailable, which would refund the attempt and hot-loop forever).
                var processed = await dispatcher.RunOnceAsync(runCts.Token);
                Assert.False(
                    dispatcher.LastRunHitTransportUnavailable,
                    $"Run {attempt}: channel-level refusal must not be classified as transport unavailable (processed={processed}; logs={string.Join("; ", logCapture.Messages)}).");
                Assert.Equal(1, processed);
                Assert.Equal(attempt, await db.QueryScalarAsync<int>($"SELECT AttemptCount FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';"));

                if (attempt < maxAttempts)
                {
                    Assert.Equal(
                        (byte)OutboxDeliveryStatus.Pending,
                        await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';"));
                    // Reschedule schedules a >= 8s backoff, so polling again before due time must claim 0 rows (no hot loop).
                    Assert.Equal(0, await dispatcher.RunOnceAsync(runCts.Token));
                    await db.MakeDueNowAsync(deliveryId);
                }
            }

            Assert.Equal(
                (byte)OutboxDeliveryStatus.DeadLettered,
                await db.QueryScalarAsync<byte>($"SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';"));
            Assert.Equal(maxAttempts, await db.QueryScalarAsync<int>($"SELECT AttemptCount FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}' AND DeadLetteredAtUtc IS NOT NULL;"));

            // No hot loop: a dead-lettered delivery is never claimed again.
            Assert.Equal(0, await dispatcher.RunOnceAsync(runCts.Token));
            Assert.Equal(maxAttempts, await db.QueryScalarAsync<int>($"SELECT AttemptCount FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';"));

            // Privacy: neither the transport password nor the connection URI leaks into persisted errors or logs.
            var lastError = await db.QueryScalarAsync<string>($"SELECT LastError FROM [messaging].[OutboxDeliveries] WHERE Id = '{deliveryId}';") ?? string.Empty;
            Assert.Equal(typeof(MessagingException).FullName, lastError);
            Assert.DoesNotContain(limitedPassword, lastError, StringComparison.Ordinal);
            Assert.All(logCapture.Messages, m => Assert.DoesNotContain(limitedPassword, m, StringComparison.Ordinal));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private static async Task RabbitCtlAsync(RabbitMqContainer container, params string[] args)
    {
        var result = await container.ExecAsync(["rabbitmqctl", .. args]);
        Assert.True(result.ExitCode == 0, $"rabbitmqctl {args[0]} failed with exit code {result.ExitCode}.");
    }
}

/// <summary>
/// Deterministic SQL Server deadlock harness: a HIGH-priority "winner" session plus explicit lock ordering
/// and a DMV-based sync point (no sleeps as oracle). Uses non-pooled connections so session-level SET options never leak.
/// </summary>
internal static class SqlDeadlockHarness
{
    private static readonly TimeSpan BlockWaitTimeout = TimeSpan.FromSeconds(30);

    public static Task CreateProbeTableAsync(string connectionString) =>
        ExecuteAsync(connectionString, """
            CREATE TABLE [dbo].[DeadlockProbe] ([Id] int NOT NULL CONSTRAINT [PK_DeadlockProbe] PRIMARY KEY, [V] int NOT NULL);
            INSERT INTO [dbo].[DeadlockProbe] (Id, V) VALUES (1, 0), (2, 0);
            """);

    /// <summary>
    /// Forces a real deadlock between a LOW-priority victim and a HIGH-priority winner on [dbo].[DeadlockProbe]
    /// (rows 1 and 2 locked in opposite order) and returns the victim's SqlException (1205). The winner adds +1 to both rows and commits.
    /// </summary>
    public static async Task<SqlException> ProvokeDeadlockVictimAsync(string connectionString, CancellationToken ct = default)
    {
        var unpooled = Unpooled(connectionString);
        await using var winner = await WinnerSession.BeginAsync(unpooled, "UPDATE [dbo].[DeadlockProbe] SET V = V + 1 WHERE Id = 2;", ct);

        await using var victim = new SqlConnection(unpooled);
        await victim.OpenAsync(ct);
        await ExecuteOnAsync(victim, null, "SET DEADLOCK_PRIORITY LOW;", ct);
        await using var victimTx = (SqlTransaction)await victim.BeginTransactionAsync(ct);
        await ExecuteOnAsync(victim, victimTx, "UPDATE [dbo].[DeadlockProbe] SET V = V + 10 WHERE Id = 1;", ct);

        var victimBlocked = ExecuteOnAsync(victim, victimTx, "UPDATE [dbo].[DeadlockProbe] SET V = V + 10 WHERE Id = 2;", ct);
        await winner.WaitUntilAnotherSessionIsBlockedAsync(ct);

        // Closing the cycle: winner now needs row 1 held by the victim -> deadlock monitor kills the LOW-priority victim.
        var closeCycle = winner.ExecuteAsync("UPDATE [dbo].[DeadlockProbe] SET V = V + 1 WHERE Id = 1;", ct);

        var ex = await Assert.ThrowsAsync<SqlException>(() => victimBlocked);
        await closeCycle;
        await winner.CommitAsync(ct);
        return ex;
    }

    /// <summary>Returns the SqlException (1222) raised when a LOCK_TIMEOUT 0 session hits a row X-locked by another session.</summary>
    public static async Task<SqlException> ProvokeLockTimeoutAsync(string connectionString, CancellationToken ct = default)
    {
        var unpooled = Unpooled(connectionString);
        await using var holder = await WinnerSession.BeginAsync(unpooled, "UPDATE [dbo].[DeadlockProbe] SET V = V + 1 WHERE Id = 1;", ct);

        await using var probe = new SqlConnection(unpooled);
        await probe.OpenAsync(ct);
        var ex = await Assert.ThrowsAsync<SqlException>(() =>
            ExecuteOnAsync(probe, null, "SET LOCK_TIMEOUT 0; SELECT V FROM [dbo].[DeadlockProbe] WHERE Id = 1;", ct));
        await holder.RollbackAsync(ct);
        return ex;
    }

    /// <summary>Server-wide cumulative deadlock count (sys.dm_os_performance_counters "Number of Deadlocks/sec", _Total).</summary>
    public static async Task<long> GetDeadlockCountAsync(string connectionString, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(Unpooled(connectionString));
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT TOP (1) cntr_value
            FROM sys.dm_os_performance_counters
            WHERE counter_name LIKE N'Number of Deadlocks/sec%' AND instance_name = N'_Total';
            """;
        var value = await cmd.ExecuteScalarAsync(ct);
        return value is null or DBNull ? 0 : Convert.ToInt64(value, System.Globalization.CultureInfo.InvariantCulture);
    }

    public static string Unpooled(string connectionString) =>
        new SqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString;

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(Unpooled(connectionString));
        await conn.OpenAsync(ct);
        await ExecuteOnAsync(conn, null, sql, ct);
    }

    private static async Task ExecuteOnAsync(SqlConnection conn, SqlTransaction? tx, string sql, CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = sql;
        cmd.CommandTimeout = 60;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A DEADLOCK_PRIORITY HIGH session holding an open transaction; it never becomes the deadlock victim.</summary>
    public sealed class WinnerSession : IAsyncDisposable
    {
        private readonly SqlConnection _connection;
        private readonly string _connectionString;
        private SqlTransaction? _transaction;

        private WinnerSession(SqlConnection connection, string connectionString, int spid)
        {
            _connection = connection;
            _connectionString = connectionString;
            Spid = spid;
        }

        public int Spid { get; }

        public static async Task<WinnerSession> BeginAsync(string unpooledConnectionString, string firstLockSql, CancellationToken ct)
        {
            var conn = new SqlConnection(unpooledConnectionString);
            await conn.OpenAsync(ct);
            await using var spidCmd = conn.CreateCommand();
            spidCmd.CommandText = "SET DEADLOCK_PRIORITY HIGH; SELECT @@SPID;";
            var spid = Convert.ToInt32(await spidCmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);

            var session = new WinnerSession(conn, unpooledConnectionString, spid);
            session._transaction = (SqlTransaction)await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
            await session.ExecuteAsync(firstLockSql, ct);
            return session;
        }

        public Task ExecuteAsync(string sql, CancellationToken ct = default) =>
            ExecuteOnAsync(_connection, _transaction, sql, ct);

        /// <summary>Sync point: waits (DMV poll) until some other session is blocked by this session's locks.</summary>
        public async Task WaitUntilAnotherSessionIsBlockedAsync(CancellationToken ct = default)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(BlockWaitTimeout);
            await using var monitor = new SqlConnection(_connectionString);
            await monitor.OpenAsync(timeout.Token);
            while (true)
            {
                await using var cmd = monitor.CreateCommand();
                cmd.CommandText = "SELECT COUNT(*) FROM sys.dm_os_waiting_tasks WHERE blocking_session_id = @spid AND session_id <> @spid;";
                cmd.Parameters.Add("@spid", SqlDbType.Int).Value = Spid;
                var blocked = Convert.ToInt32(await cmd.ExecuteScalarAsync(timeout.Token), System.Globalization.CultureInfo.InvariantCulture);
                if (blocked > 0)
                {
                    return;
                }

                await Task.Delay(10, timeout.Token);
            }
        }

        public async Task CommitAsync(CancellationToken ct = default)
        {
            if (_transaction is not null)
            {
                await _transaction.CommitAsync(ct);
                await _transaction.DisposeAsync();
                _transaction = null;
            }
        }

        public async Task RollbackAsync(CancellationToken ct = default)
        {
            if (_transaction is not null)
            {
                await _transaction.RollbackAsync(ct);
                await _transaction.DisposeAsync();
                _transaction = null;
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_transaction is not null)
            {
                try
                {
                    await _transaction.RollbackAsync();
                }
                catch (InvalidOperationException)
                {
                    // Transaction already completed by the server.
                }

                await _transaction.DisposeAsync();
            }

            await _connection.DisposeAsync();
        }
    }
}
