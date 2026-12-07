using System.Buffers.Binary;
using System.Collections;
using System.Data;
using System.Data.Common;
using System.Data.SqlTypes;
using System.Diagnostics.CodeAnalysis;
using Aster.Messaging.Persistence.Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.Dapper.Tests;

public sealed class DapperSqlServerIdGenerationTests
{
    [Fact]
    public void SqlServerOutboxIdGenerator_100kSequentialIds_StrictlyIncreasingUnderSqlGuidCompareTo()
    {
        var generator = new SqlServerOutboxIdGenerator();
        var frozen = new DateTimeOffset(2026, 12, 7, 1, 0, 0, TimeSpan.Zero);

        var prev = new SqlGuid(generator.NewId(frozen));
        for (var i = 1; i < 100_000; i++)
        {
            var curr = new SqlGuid(generator.NewId(frozen));
            Assert.True(curr.CompareTo(prev) > 0);
            prev = curr;
        }
    }

    [Fact]
    public void SqlServerOutboxIdGenerator_4Threads_MonotonicPerThreadAnd1MUnique()
    {
        const int threadCount = 4;
        const int perThread = 250_000;
        var generator = new SqlServerOutboxIdGenerator();
        var barrier = new Barrier(threadCount);
        var perThreadIds = new Guid[threadCount][];
        for (var t = 0; t < threadCount; t++)
        {
            perThreadIds[t] = new Guid[perThread];
        }

        var frozen = new DateTimeOffset(2026, 12, 7, 2, 0, 0, TimeSpan.Zero);
        var threads = new Thread[threadCount];

        for (var t = 0; t < threadCount; t++)
        {
            var idx = t;
            threads[t] = new Thread(() =>
            {
                var target = perThreadIds[idx];
                barrier.SignalAndWait();
                for (var i = 0; i < perThread; i++)
                {
                    target[i] = generator.NewId(frozen);
                }
            });
            threads[t].Start();
        }

        foreach (var thread in threads)
        {
            thread.Join();
        }

        var unique = new HashSet<Guid>(threadCount * perThread);
        for (var t = 0; t < threadCount; t++)
        {
            var target = perThreadIds[t];
            var prev = new SqlGuid(target[0]);
            Assert.True(unique.Add(target[0]));
            for (var i = 1; i < perThread; i++)
            {
                var curr = new SqlGuid(target[i]);
                Assert.True(curr.CompareTo(prev) > 0);
                Assert.True(unique.Add(target[i]));
                prev = curr;
            }
        }

        Assert.Equal(1_000_000, unique.Count);
    }

    [Fact]
    public void SqlServerOutboxIdGenerator_HasAtLeast56RandomBits_AndTimestampInBytes10To15()
    {
        var generator = new SqlServerOutboxIdGenerator();
        var timestamp = new DateTimeOffset(2026, 12, 7, 3, 30, 0, 123, TimeSpan.Zero);
        var expectedMs = timestamp.ToUnixTimeMilliseconds();

        Span<byte> zeroSeen = stackalloc byte[8];
        Span<byte> oneSeen = stackalloc byte[8];
        Span<byte> paddedMs = stackalloc byte[8];

        for (var i = 0; i < 512; i++)
        {
            var raw = generator.NewId(timestamp).ToByteArray();
            paddedMs.Clear();
            raw.AsSpan(10, 6).CopyTo(paddedMs[2..]);
            Assert.Equal(expectedMs, BinaryPrimitives.ReadInt64BigEndian(paddedMs));
            Assert.Equal(0x80, raw[8] & 0xC0);
            Assert.Equal(0x80, raw[7] & 0xF0);

            for (var b = 0; b < 8; b++)
            {
                zeroSeen[b] |= (byte)~raw[b];
                oneSeen[b] |= raw[b];
            }
        }

        var randomBits = 0;
        for (var b = 0; b < 8; b++)
        {
            var both = (byte)(zeroSeen[b] & oneSeen[b]);
            for (var bit = 0; bit < 8; bit++)
            {
                if ((both & (1 << bit)) != 0)
                {
                    randomBits++;
                }
            }
        }

        Assert.True(randomBits >= 56, $"Expected >= 56 random bits, observed {randomBits}.");
    }

    [Fact]
    public async Task DapperOutboxPublisher_SqlServerVsPostgreSqlProvider_GeneratesDialectMonotonicIds()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 5, 0, 0, TimeSpan.Zero));
        await using var conn = new StubDbConnection();
        await using var tx = new StubDbTransaction(conn);

        // 1. SqlServer provider -> SqlGuid-monotonic IDs for single, multi-row, and bulk paths.
        var sqlProvider = new StubCapturingDapperProvider("SqlServer");
        await using (var sqlSp = BuildDapperSp(sqlProvider, fakeTime))
        {
            var publisher = sqlSp.GetRequiredService<IDapperOutboxPublisher>();
            var batchPublisher = sqlSp.GetRequiredService<IDapperOutboxBatchPublisher>();

            await publisher.EnqueueAsync(conn, tx, new DapperSampleEvent("single-1"));
            fakeTime.Advance(TimeSpan.FromMilliseconds(1));
            await batchPublisher.EnqueueBatchAsync(conn, tx, Enumerable.Range(0, 10).Select(i => new DapperSampleEvent($"small-{i}")).ToArray());
            await batchPublisher.EnqueueBatchAsync(conn, tx, Enumerable.Range(0, 60).Select(i => new DapperSampleEvent($"bulk-{i}")).ToArray());

            Assert.Equal(71, sqlProvider.Messages.Count);
            Assert.Equal(71, sqlProvider.Deliveries.Count);

            for (var i = 1; i < sqlProvider.Messages.Count; i++)
            {
                Assert.True(
                    new SqlGuid(sqlProvider.Messages[i].Id).CompareTo(new SqlGuid(sqlProvider.Messages[i - 1].Id)) > 0,
                    $"Dapper SQL Server message[{i}] not monotonic under SqlGuid.");
            }

            for (var i = 1; i < sqlProvider.Deliveries.Count; i++)
            {
                Assert.True(
                    new SqlGuid(sqlProvider.Deliveries[i].Id).CompareTo(new SqlGuid(sqlProvider.Deliveries[i - 1].Id)) > 0,
                    $"Dapper SQL Server delivery[{i}] not monotonic under SqlGuid.");
            }
        }

        // 2. PostgreSql provider -> UUIDv7 preserved for single and batch.
        var pgProvider = new StubCapturingDapperProvider("PostgreSql");
        await using (var pgSp = BuildDapperSp(pgProvider, fakeTime))
        {
            var publisher = pgSp.GetRequiredService<IDapperOutboxPublisher>();
            var batchPublisher = pgSp.GetRequiredService<IDapperOutboxBatchPublisher>();

            await publisher.EnqueueAsync(conn, tx, new DapperSampleEvent("pg-single"));
            await batchPublisher.EnqueueBatchAsync(conn, tx, Enumerable.Range(0, 10).Select(i => new DapperSampleEvent($"pg-{i}")).ToArray());

            Assert.Equal(11, pgProvider.Deliveries.Count);
#if NET9_0_OR_GREATER
            foreach (var d in pgProvider.Deliveries)
            {
                Assert.Equal(7, d.Id.Version);
            }
#endif
        }
    }

    [Fact]
    public async Task PostgreSqlDapperPublisher_IgnoresForeignGlobalSqlServerIdGeneratorInSameServiceCollection()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 12, 30, 0, TimeSpan.Zero));
        var pgProvider = new StubCapturingDapperProvider("PostgreSql");

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddSingleton<Aster.Messaging.Persistence.IOutboxIdGenerator>(
            Aster.Messaging.Persistence.SqlServerOutboxIdGenerator.Shared);
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("inmemory");
            m.AddMessageContract<DapperSampleEvent>();
        });
        AsterDapperPersistenceServiceCollectionExtensions.RegisterProviderCore(
            services,
            pgProvider.ProviderName,
            pgProvider.ValidateSchemaName,
            _ => pgProvider,
            o =>
            {
                o.ConnectionString = "Host=127.0.0.1;Database=Dummy;Username=postgres;Password=dummy;";
                o.BulkInsertThreshold = 50;
                o.DefaultTransport = "inmemory";
                o.ValidateSchemaOnStartup = false;
            });

        await using var sp = services.BuildServiceProvider();
        await using var conn = new StubDbConnection();
        await using var tx = new StubDbTransaction(conn);

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        await publisher.EnqueueAsync(conn, tx, new DapperSampleEvent("pg-mixed-di"));

        var delivery = Assert.Single(pgProvider.Deliveries);
        var version = delivery.Id.ToByteArray(bigEndian: true)[6] >> 4;
#if NET9_0_OR_GREATER
        Assert.Equal(7, version);
#else
        Assert.Equal(4, version);
#endif
    }

    [Fact]
    public async Task DapperOutboxPublisher_ClockGoesBackwards_RemainsStrictlyMonotonic()
    {
        var t0 = new DateTimeOffset(2026, 12, 7, 13, 0, 0, TimeSpan.Zero);
        var clock = new BackwardCapableTimeProvider(t0);
        var sqlProvider = new StubCapturingDapperProvider("SqlServer");

        await using var sp = BuildDapperSp(sqlProvider, clock);
        await using var conn = new StubDbConnection();
        await using var tx = new StubDbTransaction(conn);

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        await publisher.EnqueueAsync(conn, tx, new DapperSampleEvent("t0"));
        clock.SetUtcNow(t0.AddSeconds(-10));
        await publisher.EnqueueAsync(conn, tx, new DapperSampleEvent("t-10s"));
        clock.SetUtcNow(t0.AddMinutes(-30));
        await batchPublisher.EnqueueBatchAsync(
            conn,
            tx,
            Enumerable.Range(0, 6).Select(i => new DapperSampleEvent($"batch-{i}")).ToArray());

        Assert.Equal(8, sqlProvider.Messages.Count);
        Assert.Equal(8, sqlProvider.Deliveries.Count);
        for (var i = 1; i < sqlProvider.Messages.Count; i++)
        {
            Assert.True(new SqlGuid(sqlProvider.Messages[i].Id).CompareTo(new SqlGuid(sqlProvider.Messages[i - 1].Id)) > 0);
            Assert.True(new SqlGuid(sqlProvider.Deliveries[i].Id).CompareTo(new SqlGuid(sqlProvider.Deliveries[i - 1].Id)) > 0);
        }
    }

    private sealed class BackwardCapableTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private long _utcTicks = initialUtc.UtcTicks;

        public void SetUtcNow(DateTimeOffset value) => Volatile.Write(ref _utcTicks, value.UtcTicks);

        public override DateTimeOffset GetUtcNow() => new(Volatile.Read(ref _utcTicks), TimeSpan.Zero);
    }

    private static ServiceProvider BuildDapperSp(StubCapturingDapperProvider provider, TimeProvider timeProvider)
    {
        var services = new ServiceCollection();
        services.AddSingleton(timeProvider);
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("inmemory");
            m.AddMessageContract<DapperSampleEvent>();
        });
        AsterDapperPersistenceServiceCollectionExtensions.RegisterProviderCore(
            services,
            provider.ProviderName,
            provider.ValidateSchemaName,
            _ => provider,
            o =>
            {
                o.ConnectionString = "Server=127.0.0.1;Database=Dummy;Trusted_Connection=True;";
                o.BulkInsertThreshold = 50;
                o.DefaultTransport = "inmemory";
                o.ValidateSchemaOnStartup = false;
            });
        return services.BuildServiceProvider();
    }

    [AsterMessage("unit.dapper.sqlguid.sample-event", 1)]
    private sealed record DapperSampleEvent(string OrderId);

    private sealed class StubCapturingDapperProvider(string providerName) : IDapperPersistenceProvider
    {
        public string ProviderName { get; } = providerName;
        public List<OutboxMessageRecord> Messages { get; } = [];
        public List<OutboxDeliveryRecord> Deliveries { get; } = [];

        public void ValidateSchemaName(string? schema, List<string> errors) =>
            DapperSchemaValidation.ValidateCommonSchema(schema, ProviderName, errors);

        public DbConnection CreateConnection(IServiceProvider serviceProvider, AsterDapperMessagingOptions options, ILogger logger) =>
            new StubDbConnection();

        public bool IsTransientConflict(Exception exception) => false;

        public bool SupportsBulkInsert(DbConnection connection, DbTransaction transaction) => true;

        public Task EnsureSchemaAsync(DbConnection connection, string schema, TimeSpan commandTimeout, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<string>> ValidateStartupSchemaAsync(DbConnection connection, string schema, TimeSpan commandTimeout, CancellationToken cancellationToken) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public Task EnqueueSingleAsync(
            DbConnection connection,
            DbTransaction transaction,
            string schema,
            OutboxMessageRecord message,
            IReadOnlyList<OutboxDeliveryRecord> deliveries,
            TimeSpan commandTimeout,
            CancellationToken cancellationToken)
        {
            Messages.Add(message);
            Deliveries.AddRange(deliveries);
            return Task.CompletedTask;
        }

        public Task EnqueueBatchMultiRowAsync(
            DbConnection connection,
            DbTransaction transaction,
            string schema,
            IReadOnlyList<OutboxMessageRecord> messages,
            IReadOnlyList<OutboxDeliveryRecord> deliveries,
            TimeSpan commandTimeout,
            CancellationToken cancellationToken)
        {
            Messages.AddRange(messages);
            Deliveries.AddRange(deliveries);
            return Task.CompletedTask;
        }

        public Task<bool> BulkInsertBatchAsync(
            DbConnection connection,
            DbTransaction transaction,
            string schema,
            IReadOnlyList<OutboxMessageRecord> messages,
            IReadOnlyList<OutboxDeliveryRecord> deliveries,
            TimeSpan commandTimeout,
            CancellationToken cancellationToken)
        {
            Messages.AddRange(messages);
            Deliveries.AddRange(deliveries);
            return Task.FromResult(true);
        }

        public Task<bool> ExistsInboxAsync(DbConnection c, DbTransaction? tx, string schema, string consumerName, string transportName, string messageId, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> TryInsertInboxFirstAsync(DbConnection c, DbTransaction tx, string schema, InboxInsertRecord record, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimAsync(DbConnection c, string schema, int batchSize, TimeSpan leaseDuration, IReadOnlyCollection<string> transportNames, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> MarkPublishedAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<IReadOnlyList<Guid>> MarkPublishedBatchAsync(DbConnection c, string schema, IReadOnlyList<OutboxLeaseRef> deliveries, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> RescheduleAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> MarkDeadLetteredAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, string error, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> ReleaseLeaseAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<OutboxStatistics> GetStatisticsAsync(DbConnection c, string schema, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLetteredAsync(DbConnection c, string schema, int maxCount, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> ReplayAsync(DbConnection c, string schema, IReadOnlyCollection<Guid> deliveryIds, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> CancelScheduledAsync(DbConnection c, string schema, string messageId, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> DeletePublishedOutboxOlderThanAsync(DbConnection c, string schema, TimeSpan age, int batchSize, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> DeleteProcessedInboxOlderThanAsync(DbConnection c, string schema, TimeSpan age, int batchSize, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<int> DeleteCompletedSagasOlderThanAsync(DbConnection c, string schema, TimeSpan age, int batchSize, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<RawSagaRow?> LoadSagaAsync(DbConnection c, DbTransaction? tx, string schema, string sagaName, string correlationId, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task InsertSagaAsync(DbConnection c, DbTransaction? tx, string schema, RawSagaInsertRecord record, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<SagaUpdateOutcome> UpdateSagaAsync(DbConnection c, DbTransaction? tx, string schema, RawSagaUpdateRecord record, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
    }

    private sealed class StubDbConnection : DbConnection
    {
        [AllowNull]
        public override string ConnectionString { get; set; } = string.Empty;
        public override string Database => "Dummy";
        public override string DataSource => "127.0.0.1";
        public override string ServerVersion => "16.0";
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new StubDbTransaction(this);
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }

    private sealed class StubDbTransaction(DbConnection connection) : DbTransaction
    {
        public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;
        protected override DbConnection DbConnection => connection;
        public override void Commit() { }
        public override void Rollback() { }
    }
}
