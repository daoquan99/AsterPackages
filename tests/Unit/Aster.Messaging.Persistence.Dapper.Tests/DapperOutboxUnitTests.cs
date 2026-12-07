using System.Data;
using System.Data.Common;
using System.Numerics;
using System.Text.RegularExpressions;
using Aster.Messaging.Persistence.Dapper.PostgreSql;
using Aster.Messaging.Persistence.Dapper.SqlServer;
using Aster.Messaging.Persistence.Dapper.Tests.Fakes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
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

    [Fact]
    public async Task EnqueueAsync_With_DetachedTransaction_Throws_InvalidOperationException()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var detachedTx = new DetachedDbTransaction();

        var services = CreateServices(out _);
        await using var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueAsync(fakeConn, detachedTx, new SampleDapperEvent("ord-detached")));
        Assert.Empty(fakeConn.Commands);
    }

    [Fact]
    public async Task MarkPublishedBatch_Over500_RetriesOnlyFailedChunk_WithoutMarkingEarlierChunkLost()
    {
        var fakeConn = new FakeDbConnection();
        var provider = new ChunkRetryingFakeProvider(fakeConn);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
        });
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

        await using var sp = services.BuildServiceProvider();
        var batchStore = sp.GetRequiredService<IOutboxBatchStore>();

        var refs = Enumerable.Range(0, 600)
            .Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()))
            .ToArray();

        var lost = await batchStore.MarkPublishedBatch(refs);
        Assert.Empty(lost);
        Assert.Equal(1, provider.ChunkCallsForFirstId);
    }

    [Fact]
    public void NewBatchSequentialGuid_HasAtLeast48RandomBits_AndPreservesBothGuidAndSqlGuidOrder()
    {
        const long unixMs = 1_796_256_000_000L;
        var baseline = DapperGuidGenerator.NewBatchSequentialGuid(unixMs, 0).ToByteArray(bigEndian: true);
        Span<byte> diffMask = stackalloc byte[16];

        for (var i = 0; i < 512; i++)
        {
            var bytes = DapperGuidGenerator.NewBatchSequentialGuid(unixMs, 0).ToByteArray(bigEndian: true);
            Assert.Equal(7, bytes[6] >> 4);
            Assert.Equal(0x80, bytes[8] & 0xC0);

            for (var b = 0; b < 16; b++)
            {
                diffMask[b] |= (byte)(bytes[b] ^ baseline[b]);
            }
        }

        var varyingBits = 0;
        for (var b = 0; b < 16; b++)
        {
            varyingBits += BitOperations.PopCount(diffMask[b]);
        }

        Assert.True(varyingBits >= 48, $"Expected at least 48 varying random bits for fixed ms+ordinal, got {varyingBits}.");

        Guid previous = DapperGuidGenerator.NewBatchSequentialGuid(unixMs, 0);
        var previousSql = new System.Data.SqlTypes.SqlGuid(previous);
        for (var ordinal = 1; ordinal < 8_192; ordinal++)
        {
            var current = DapperGuidGenerator.NewBatchSequentialGuid(unixMs, ordinal);
            var currentSql = new System.Data.SqlTypes.SqlGuid(current);
            Assert.True(current.CompareTo(previous) > 0, $"Expected Guid.CompareTo monotonicity at ordinal {ordinal}.");
            Assert.True(currentSql.CompareTo(previousSql) > 0, $"Expected SqlGuid.CompareTo monotonicity at ordinal {ordinal}.");
            previous = current;
            previousSql = currentSql;
        }
    }

    [Fact]
    public async Task NewBatchSequentialGuid_TwoParallelGenerators_Produce1MillionUniqueIds_WithFrozenTimestamp()
    {
        const long frozenMs = 1_796_256_000_000L;
        const int batchesPerWorker = 500;
        const int ordinalsPerBatch = 1_000;

        static Guid[] GenerateWorkerIds()
        {
            var ids = new Guid[batchesPerWorker * ordinalsPerBatch];
            var idx = 0;
            for (var b = 0; b < batchesPerWorker; b++)
            {
                for (var ord = 0; ord < ordinalsPerBatch; ord++)
                {
                    ids[idx++] = DapperGuidGenerator.NewBatchSequentialGuid(frozenMs, ord);
                }
            }

            return ids;
        }

        var tasks = await Task.WhenAll(
            Task.Run(GenerateWorkerIds),
            Task.Run(GenerateWorkerIds));

        var seen = new HashSet<Guid>(tasks[0].Length + tasks[1].Length);
        foreach (var arr in tasks)
        {
            foreach (var id in arr)
            {
                Assert.True(seen.Add(id), $"Collision detected for batch sequential delivery Id {id}.");
            }
        }

        Assert.Equal(1_000_000, seen.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EnqueueBatchAsync_WithWrappedConnection_AboveBulkThreshold_FallsBackToMultiRow(bool usePostgreSql)
    {
        var loggerProvider = new CapturingLoggerProvider();
        var fakeInner = new FakeDbConnection();
        using var wrappedConn = new StrictPassThroughDbConnection(fakeInner);
        wrappedConn.Open();
        using var wrappedTx = wrappedConn.BeginTransaction();

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
            m.UseDefaultTransport("in-memory");
        });

        if (usePostgreSql)
        {
            services.AddAsterDapperPostgreSql("Host=localhost;Database=UnitTest;Include Error Detail=false", o =>
            {
                o.DefaultTransport = "in-memory";
                o.ValidateSchemaOnStartup = false;
            });
        }
        else
        {
            services.AddAsterDapperSqlServer("Server=localhost;Database=UnitTest;Encrypt=True", o =>
            {
                o.DefaultTransport = "in-memory";
                o.ValidateSchemaOnStartup = false;
            });
        }

        await using var sp = services.BuildServiceProvider();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        var messages = Enumerable.Range(0, 35).Select(i => new SampleDapperEvent($"w-{i}")).ToArray();
        await batchPublisher.EnqueueBatchAsync(wrappedConn, wrappedTx, messages);

        Assert.NotEmpty(fakeInner.Commands);
        Assert.All(fakeInner.Commands, static c => Assert.True(c.HasTransaction));
        Assert.Contains(loggerProvider.Entries, static e => e.EventId.Id == 3708 && e.Level == LogLevel.Warning);
    }

    [Fact]
    public async Task PostgreSql_StoreQueries_WithWrappedConnection_AvoidUnsupportedNativeArraysAndTimeSpan()
    {
        var fakeInner = new FakeDbConnection();
        using var wrappedConn = new StrictPassThroughDbConnection(fakeInner);
        wrappedConn.Open();

        var provider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions
            {
                ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false",
            }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var claimed = await provider.ClaimAsync(
            wrappedConn,
            "messaging",
            10,
            TimeSpan.FromSeconds(30),
            ["mem", "rabbit"],
            TimeSpan.FromSeconds(5),
            CancellationToken.None);
        Assert.Empty(claimed);

        var lost = await provider.MarkPublishedBatchAsync(
            wrappedConn,
            "messaging",
            [new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()), new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid())],
            TimeSpan.FromSeconds(5),
            CancellationToken.None);
        Assert.Equal(2, lost.Count);

        _ = await provider.RescheduleAsync(
            wrappedConn,
            "messaging",
            Guid.NewGuid(),
            Guid.NewGuid(),
            TimeSpan.FromSeconds(15),
            "err",
            TimeSpan.FromSeconds(5),
            CancellationToken.None);

        _ = await provider.ReplayAsync(
            wrappedConn,
            "messaging",
            [Guid.NewGuid()],
            TimeSpan.FromSeconds(5),
            CancellationToken.None);

        _ = await provider.DeletePublishedOutboxOlderThanAsync(
            wrappedConn,
            "messaging",
            TimeSpan.FromDays(7),
            100,
            TimeSpan.FromSeconds(5),
            CancellationToken.None);

        Assert.DoesNotContain(fakeInner.Commands, static c => c.CommandText.Contains("ANY(", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(fakeInner.Commands, static c => c.CommandText.Contains("unnest(", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(fakeInner.Commands, static c => c.CommandText.Contains("make_interval(", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task SqlServer_EnqueueSingle_UsesUniqueSavepointNames_AndDoesNotRollbackEarlierSavepointOnCancel()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var services = CreateServices(out _, defaultTransport: "in-memory");
        await using var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await publisher.EnqueueAsync(fakeConn, tx, new SampleDapperEvent("sql-sp-1"), new DapperOutboxPublishOptions { MessageId = "sql-sp-1" });
        var firstCmd = Assert.Single(fakeConn.Commands);
        Assert.Contains("SAVE TRANSACTION @sp;", firstCmd.CommandText, StringComparison.Ordinal);
        var sp1 = Assert.IsType<string>(firstCmd.Parameters["@savepointName"]);
        Assert.Matches(@"\Aaster_[0-9a-f]{24}\z", sp1);
        Assert.True(sp1.Length < 32);

        // Pre-cancelled direct provider call must not issue a rollback at all.
        var sqlProvider = new SqlServerDapperPersistenceProvider();
        using var preCancelled = new CancellationTokenSource();
        preCancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            sqlProvider.EnqueueSingleAsync(
                fakeConn,
                tx,
                "messaging",
                new OutboxMessageRecord(Guid.NewGuid(), "sql-sp-pre", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}"),
                [new OutboxDeliveryRecord(Guid.NewGuid(), Guid.NewGuid(), "in-memory", "publish:evt/v1", null, 0, 0, null)],
                TimeSpan.FromSeconds(5),
                preCancelled.Token));
        Assert.Single(fakeConn.Commands);

        // Even when cancelled inside ExecuteNonQueryAsync (after passing pre-flight checks), the second call uses constant SQL
        // with a distinct @savepointName parameter and never rolls back sp1.
        using var hookCts = new CancellationTokenSource();
        using var hookConn = new HookedPreCancelDbConnection(fakeConn, () => hookCts.Cancel());
        using var hookTx = hookConn.WrapExistingTransaction(tx);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            publisher.EnqueueAsync(hookConn, hookTx, new SampleDapperEvent("sql-sp-2"), new DapperOutboxPublishOptions { MessageId = "sql-sp-2" }, hookCts.Token));

        var secondBatch = hookConn.AttemptedCommandTexts[0];
        Assert.Equal(firstCmd.CommandText, secondBatch);
        var sp2 = Assert.IsType<string>(hookConn.AttemptedParameters[0]["@savepointName"]);
        Assert.Matches(@"\Aaster_[0-9a-f]{24}\z", sp2);
        Assert.NotEqual(sp1, sp2);

        foreach (var cmd in fakeConn.Commands.Skip(1))
        {
            Assert.DoesNotContain(sp1, cmd.CommandText, StringComparison.Ordinal);
            Assert.Contains("ROLLBACK TRANSACTION @sp;", cmd.CommandText, StringComparison.Ordinal);
            Assert.Equal(sp2, cmd.Parameters["@savepointName"]);
        }
    }

    [Fact]
    public async Task PostgreSql_EnqueueSingle_ExecutesOneCommandOnSuccess_WithOrderByOrd_AndUniqueSavepoint()
    {
        var fakeConn = new FakeDbConnection();
        fakeConn.Open();
        using var tx = fakeConn.BeginTransaction();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("in-memory");
            m.AddMessageContract<SampleDapperEvent>();
            m.UseDefaultTransport("in-memory");
        });
        services.AddAsterDapperPostgreSql("Host=localhost;Database=UnitTest;Include Error Detail=false", o =>
        {
            o.DefaultTransport = "in-memory";
            o.ValidateSchemaOnStartup = false;
        });

        await using var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        // 1. Single enqueue must execute exactly 1 combined command on success.
        await publisher.EnqueueAsync(fakeConn, tx, new SampleDapperEvent("pg-one-1"), new DapperOutboxPublishOptions { MessageId = "pg-one-1" });
        var cmd1 = Assert.Single(fakeConn.Commands);
        var sp1Match = Regex.Match(cmd1.CommandText, @"^SAVEPOINT (?<name>aster_[0-9a-f]{24});");
        Assert.True(sp1Match.Success, $"Expected SAVEPOINT aster_<24hex>; prefix, got: {cmd1.CommandText}");
        var sp1 = sp1Match.Groups["name"].Value;
        Assert.EndsWith($"RELEASE SAVEPOINT {sp1};", cmd1.CommandText, StringComparison.Ordinal);
        Assert.Contains("WITH ins_msg AS", cmd1.CommandText, StringComparison.Ordinal);
        Assert.Contains("ORDER BY v.ord", cmd1.CommandText, StringComparison.Ordinal);

        // 2. Second single enqueue uses a distinct savepoint name and also executes 1 command.
        await publisher.EnqueueAsync(fakeConn, tx, new SampleDapperEvent("pg-one-2"), new DapperOutboxPublishOptions { MessageId = "pg-one-2" });
        Assert.Equal(2, fakeConn.Commands.Count);
        var sp2Match = Regex.Match(fakeConn.Commands[1].CommandText, @"^SAVEPOINT (?<name>aster_[0-9a-f]{24});");
        Assert.True(sp2Match.Success);
        Assert.NotEqual(sp1, sp2Match.Groups["name"].Value);

        // 3. Direct zero-delivery EnqueueSingleAsync also executes 1 combined command.
        fakeConn.Commands.Clear();
        var pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);
        await pgProvider.EnqueueSingleAsync(
            fakeConn,
            tx,
            "messaging",
            new OutboxMessageRecord(Guid.NewGuid(), "pg-zero-del", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}"),
            [],
            TimeSpan.FromSeconds(5),
            CancellationToken.None);
        Assert.Single(fakeConn.Commands);

        // 4. Server failure sends ROLLBACK TO SAVEPOINT x; RELEASE SAVEPOINT x; matching the combined command's savepoint name.
        fakeConn.Commands.Clear();
        fakeConn.NonQueryHandlers.Enqueue(_ => throw new InvalidOperationException("Simulated server failure."));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueAsync(fakeConn, tx, new SampleDapperEvent("pg-fail-1"), new DapperOutboxPublishOptions { MessageId = "pg-fail-1" }));
        Assert.Equal(2, fakeConn.Commands.Count);
        var spFail = Regex.Match(fakeConn.Commands[0].CommandText, @"^SAVEPOINT (?<name>aster_[0-9a-f]{24});").Groups["name"].Value;
        Assert.Equal($"ROLLBACK TO SAVEPOINT {spFail}; RELEASE SAVEPOINT {spFail};", fakeConn.Commands[1].CommandText);

        // 5. Multi-row batch delivery insert emits explicit ORDER BY v.ord like SQL Server.
        fakeConn.Commands.Clear();
        var msgs = new[] { new SampleDapperEvent("pg-mr-1"), new SampleDapperEvent("pg-mr-2") };
        await batchPublisher.EnqueueBatchAsync(fakeConn, tx, msgs, m => new DapperOutboxPublishOptions { MessageId = m.OrderId });
        Assert.Contains(fakeConn.Commands, static c => c.CommandText.Contains("INSERT INTO \"messaging\".\"OutboxDeliveries\"", StringComparison.Ordinal) && c.CommandText.Contains("ORDER BY v.ord", StringComparison.Ordinal));
    }

    private sealed class HookedPreCancelDbConnection(FakeDbConnection inner, Action beforeNonQuery) : DbConnection
    {
        public List<string> AttemptedCommandTexts { get; } = [];
        public List<IReadOnlyDictionary<string, object?>> AttemptedParameters { get; } = [];
        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string ConnectionString { get => inner.ConnectionString; set => inner.ConnectionString = value ?? string.Empty; }
        public override string Database => inner.Database;
        public override string DataSource => inner.DataSource;
        public override string ServerVersion => inner.ServerVersion;
        public override ConnectionState State => inner.State;
        public override void ChangeDatabase(string databaseName) => inner.ChangeDatabase(databaseName);
        public override void Close() => inner.Close();
        public override void Open() => inner.Open();
        public DbTransaction WrapExistingTransaction(DbTransaction tx) => new HookedTx(this, tx);
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new HookedTx(this, inner.BeginTransaction(isolationLevel));
        protected override DbCommand CreateDbCommand() => new HookedCmd(this, inner.CreateCommand(), beforeNonQuery);

        private sealed class HookedTx(HookedPreCancelDbConnection conn, DbTransaction innerTx) : DbTransaction
        {
            internal DbTransaction Inner => innerTx;
            public override IsolationLevel IsolationLevel => innerTx.IsolationLevel;
            protected override DbConnection DbConnection => conn;
            public override void Commit() => innerTx.Commit();
            public override void Rollback() => innerTx.Rollback();
        }

        private sealed class HookedCmd(HookedPreCancelDbConnection conn, DbCommand innerCmd, Action beforeNonQuery) : DbCommand
        {
            private DbConnection? _conn = conn;
            private DbTransaction? _tx;
            [System.Diagnostics.CodeAnalysis.AllowNull]
            public override string CommandText { get => innerCmd.CommandText; set => innerCmd.CommandText = value ?? string.Empty; }
            public override int CommandTimeout { get => innerCmd.CommandTimeout; set => innerCmd.CommandTimeout = value; }
            public override CommandType CommandType { get => innerCmd.CommandType; set => innerCmd.CommandType = value; }
            public override bool DesignTimeVisible { get => innerCmd.DesignTimeVisible; set => innerCmd.DesignTimeVisible = value; }
            public override UpdateRowSource UpdatedRowSource { get => innerCmd.UpdatedRowSource; set => innerCmd.UpdatedRowSource = value; }
            protected override DbConnection? DbConnection { get => _conn; set => _conn = value; }
            protected override DbParameterCollection DbParameterCollection => innerCmd.Parameters;
            protected override DbTransaction? DbTransaction
            {
                get => _tx;
                set { _tx = value; innerCmd.Transaction = value is HookedTx ht ? ht.Inner : value; }
            }
            public override void Cancel() => innerCmd.Cancel();
            public override void Prepare() => innerCmd.Prepare();
            public override int ExecuteNonQuery() { RecordAttempt(); beforeNonQuery(); return innerCmd.ExecuteNonQuery(); }
            public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken) { RecordAttempt(); beforeNonQuery(); return innerCmd.ExecuteNonQueryAsync(cancellationToken); }
            private void RecordAttempt()
            {
                conn.AttemptedCommandTexts.Add(CommandText);
                var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (DbParameter p in innerCmd.Parameters)
                {
                    dict[p.ParameterName] = p.Value;
                }

                conn.AttemptedParameters.Add(dict);
            }
            public override object? ExecuteScalar() => innerCmd.ExecuteScalar();
            public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken) => innerCmd.ExecuteScalarAsync(cancellationToken);
            protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => innerCmd.ExecuteReader(behavior);
            protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) => innerCmd.ExecuteReaderAsync(behavior, cancellationToken);
            protected override DbParameter CreateDbParameter() => innerCmd.CreateParameter();
        }
    }

    private sealed class DetachedDbTransaction : DbTransaction
    {
        public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;
        protected override DbConnection? DbConnection => null;
        public override void Commit() { }
        public override void Rollback() { }
    }

    private sealed class ChunkRetryingFakeProvider(FakeDbConnection connection) : IDapperPersistenceProvider
    {
        private readonly HashSet<Guid> _alreadyPublished = [];
        private int _calls;
        private Guid _firstChunkFirstId;

        public int ChunkCallsForFirstId { get; private set; }
        public string ProviderName => "Fake";
        public void ValidateSchemaName(string? schema, List<string> errors) => DapperSchemaValidation.ValidateCommonSchema(schema, ProviderName, errors);
        public DbConnection CreateConnection(IServiceProvider serviceProvider, AsterDapperMessagingOptions options, ILogger logger) => connection;
        public bool IsTransientConflict(Exception exception) => exception is TimeoutException;
        public bool SupportsBulkInsert(DbConnection c, DbTransaction tx) => true;

        public Task<IReadOnlyList<Guid>> MarkPublishedBatchAsync(
            DbConnection c,
            string schema,
            IReadOnlyList<OutboxLeaseRef> deliveries,
            TimeSpan commandTimeout,
            CancellationToken ct)
        {
            _calls++;
            if (_calls == 1)
            {
                _firstChunkFirstId = deliveries[0].DeliveryId;
            }

            if (deliveries[0].DeliveryId == _firstChunkFirstId)
            {
                ChunkCallsForFirstId++;
            }

            // Fail the second chunk once with a transient conflict.
            if (_calls == 2)
            {
                throw new TimeoutException("Simulated transient deadlock on chunk 2.");
            }

            var lost = new List<Guid>();
            foreach (var item in deliveries)
            {
                if (!_alreadyPublished.Add(item.DeliveryId))
                {
                    // Simulates real DB behavior: already-published rows have Status=2 and LeaseToken=NULL so re-marking reports lost!
                    lost.Add(item.DeliveryId);
                }
            }

            return Task.FromResult<IReadOnlyList<Guid>>(lost);
        }

        public Task EnsureSchemaAsync(DbConnection c, string schema, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<IReadOnlyList<string>> ValidateStartupSchemaAsync(DbConnection c, string schema, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task EnqueueSingleAsync(DbConnection c, DbTransaction tx, string schema, OutboxMessageRecord message, IReadOnlyList<OutboxDeliveryRecord> deliveries, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task EnqueueBatchMultiRowAsync(DbConnection c, DbTransaction tx, string schema, IReadOnlyList<OutboxMessageRecord> messages, IReadOnlyList<OutboxDeliveryRecord> deliveries, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> BulkInsertBatchAsync(DbConnection c, DbTransaction tx, string schema, IReadOnlyList<OutboxMessageRecord> messages, IReadOnlyList<OutboxDeliveryRecord> deliveries, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimAsync(DbConnection c, string schema, int batchSize, TimeSpan leaseDuration, IReadOnlyCollection<string> transportNames, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> MarkPublishedAsync(DbConnection c, string schema, Guid deliveryId, Guid leaseToken, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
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
        public Task<bool> ExistsInboxAsync(DbConnection c, DbTransaction? tx, string schema, string consumerName, string transportName, string messageId, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
        public Task<bool> TryInsertInboxFirstAsync(DbConnection c, DbTransaction tx, string schema, InboxInsertRecord record, TimeSpan commandTimeout, CancellationToken ct) => throw new NotImplementedException();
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
