using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Transport;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class InboxConsumeMiddlewareUnitTests
{
    [Fact]
    public async Task InsertFirst_Unique_UsesSingleConditionalInsert_NoInboxTracking_AndCommits()
    {
        var dbConn = new FakeSqlConnection();
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.InsertFirst);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "msg-1");

        var nextRuns = 0;
        var trackedCountInsideNext = -1;

        await middleware.Invoke(msgCtx, () =>
        {
            nextRuns++;
            trackedCountInsideNext = dbContext.ChangeTracker.Entries().Count();
            return Task.CompletedTask;
        });

        Assert.Equal(1, nextRuns);
        Assert.Equal(0, trackedCountInsideNext);
        Assert.Equal(1, dbConn.BeginTxCount);
        Assert.Equal(1, dbConn.CommitTxCount);
        Assert.Equal(0, dbConn.RollbackTxCount);
        var cmd = Assert.Single(dbConn.ExecutedCommands);
        Assert.Contains("OUTPUT 1", cmd.CommandText, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("WHERE NOT EXISTS", cmd.CommandText, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("[messaging].[InboxMessages]", cmd.CommandText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task InsertFirst_DuplicateZeroRows_RollsBackAndSuppressesWithoutException()
    {
        var dbConn = new FakeSqlConnection { NextScalarResult = null };
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var logger = new ListLogger<InboxConsumeMiddleware<TestInboxDbContext>>();
        var hooks = new InboxTestHooks
        {
            BeforeCommit = () => throw new InvalidOperationException("BeforeCommit must not run on duplicate."),
            AfterCommit = () => throw new InvalidOperationException("AfterCommit must not run on duplicate."),
        };

        var middleware = CreateMiddleware<TestInboxDbContext>(
            InboxDuplicateCheck.InsertFirst,
            logger: logger,
            hooks: hooks);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "dup-1");

        var nextRuns = 0;
        await middleware.Invoke(msgCtx, () =>
        {
            nextRuns++;
            return Task.CompletedTask;
        });

        Assert.Equal(0, nextRuns);
        Assert.Equal(1, dbConn.BeginTxCount);
        Assert.Equal(0, dbConn.CommitTxCount);
        Assert.Equal(1, dbConn.RollbackTxCount);
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Debug && e.EventId.Id == 2009);
    }

    [Fact]
    public async Task InsertFirst_ConcurrentRaceDuplicateKeyException_Suppressed()
    {
        var dbConn = new FakeSqlConnection
        {
            NextNonQueryException = new FakeDbException("Violation of PRIMARY KEY constraint 'PK_InboxMessages'."),
        };
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var classifier = new FakeConstraintClassifier("PK_InboxMessages");
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.InsertFirst, classifier: classifier);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "race-1");

        var nextRuns = 0;
        await middleware.Invoke(msgCtx, () =>
        {
            nextRuns++;
            return Task.CompletedTask;
        });

        Assert.Equal(0, nextRuns);
        Assert.Equal(1, dbConn.RollbackTxCount);
        Assert.Equal(0, dbConn.CommitTxCount);
    }

    [Fact]
    public async Task InsertFirst_NonDuplicateDbException_PropagatesAndRollsBack()
    {
        var dbConn = new FakeSqlConnection
        {
            NextNonQueryException = new FakeDbException("Timeout expired."),
        };
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var classifier = new FakeConstraintClassifier("PK_InboxMessages");
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.InsertFirst, classifier: classifier);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "err-1");

        await Assert.ThrowsAsync<FakeDbException>(() => middleware.Invoke(msgCtx, () => Task.CompletedTask));
        Assert.Equal(1, dbConn.RollbackTxCount);
        Assert.Equal(0, dbConn.CommitTxCount);
    }

    [Fact]
    public async Task InsertFirst_ConsumerThrows_RollsBackTransaction()
    {
        var dbConn = new FakeSqlConnection();
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.InsertFirst);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "fail-1");

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            middleware.Invoke(msgCtx, () => throw new InvalidOperationException("Consumer failed")));

        Assert.Equal(1, dbConn.BeginTxCount);
        Assert.Equal(0, dbConn.CommitTxCount);
        Assert.Equal(1, dbConn.RollbackTxCount);
    }

    [Fact]
    public async Task CheckFirst_Duplicate_OpensZeroTransactions()
    {
        var dbConn = new FakeSqlConnection { NextScalarResult = 1 };
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.CheckFirst);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "cf-dup-1");

        var nextRuns = 0;
        await middleware.Invoke(msgCtx, () =>
        {
            nextRuns++;
            return Task.CompletedTask;
        });

        Assert.Equal(0, nextRuns);
        Assert.Equal(0, dbConn.BeginTxCount);
        var cmd = Assert.Single(dbConn.ExecutedCommands);
        Assert.Contains("SELECT", cmd.CommandText, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("[messaging].[InboxMessages]", cmd.CommandText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ExecutionStrategy_TransientFailureBeforeCommit_RetriesAndCallsNextAgain()
    {
        var dbConn = new FakeSqlConnection();
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn, sql => sql.ExecutionStrategy(deps => new RetryOnceTransientStrategy(deps)))
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.InsertFirst);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "retry-before-1");

        var nextRuns = 0;
        await middleware.Invoke(msgCtx, () =>
        {
            var run = Interlocked.Increment(ref nextRuns);
            if (run == 1)
            {
                throw new TransientRetryTestException("Transient network error during next()");
            }

            return Task.CompletedTask;
        });

        Assert.Equal(2, nextRuns);
        Assert.Equal(2, dbConn.BeginTxCount);
        Assert.Equal(1, dbConn.RollbackTxCount);
        Assert.Equal(1, dbConn.CommitTxCount);
    }

    [Fact]
    public async Task ExecutionStrategy_TransientFailureAfterCommit_RetriesAndSuppressesWithoutCallingNextAgain()
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var dbConn = new FakeSqlConnection
        {
            OnExecuteScalar = cmd =>
            {
                if (!cmd.CommandText.Contains("InboxMessages", StringComparison.Ordinal))
                {
                    return 1;
                }

                var msgId = (string)cmd.Parameters[2].Value!;
                return seen.Add(msgId) ? 1 : null;
            },
        };

        var strategyAttempts = 0;
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn, sql => sql.ExecutionStrategy(deps =>
                new PostCommitRetryStrategy(deps, () => Interlocked.Increment(ref strategyAttempts))))
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        var services = BuildServices(dbContext);
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.InsertFirst);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "retry-after-1");

        var nextRuns = 0;
        await middleware.Invoke(msgCtx, () =>
        {
            Interlocked.Increment(ref nextRuns);
            return Task.CompletedTask;
        });

        Assert.Equal(2, strategyAttempts);
        Assert.Equal(1, nextRuns);
        Assert.Equal(1, dbConn.CommitTxCount);
        Assert.Equal(1, dbConn.RollbackTxCount);
    }

    [Fact]
    public async Task InsertFirst_UniqueWithBusinessEntity_SavesBusinessEntityAndCommits()
    {
        var dbConn = new FakeSqlConnection();
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        using var services = BuildServices(dbContext);
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.InsertFirst);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "biz-1");

        await middleware.Invoke(msgCtx, () =>
        {
            dbContext.BusinessRows.Add(new DummyBusinessRow { Id = Guid.NewGuid() });
            return Task.CompletedTask;
        });

        Assert.Equal(1, dbConn.BeginTxCount);
        Assert.Equal(1, dbConn.CommitTxCount);
        Assert.Equal(0, dbConn.RollbackTxCount);
        Assert.Contains(dbConn.ExecutedCommands, c => c.CommandText.Contains("[messaging].[InboxMessages]", StringComparison.Ordinal));
        Assert.Contains(dbConn.ExecutedCommands, c => c.CommandText.Contains("[test].[BusinessRows]", StringComparison.Ordinal));
    }

    [Fact]
    public async Task InsertFirst_CustomSchema_UsesMappedSchemaInSql()
    {
        var dbConn = new FakeSqlConnection();
        var options = new DbContextOptionsBuilder<CustomSchemaTestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new CustomSchemaTestInboxDbContext(options);
        var sc = new ServiceCollection();
        sc.AddSingleton(dbContext);
        using var services = sc.BuildServiceProvider();

        var opts = new AsterInboxOptions { Schema = "custom_msg", DuplicateCheck = InboxDuplicateCheck.InsertFirst };
        opts.Consumers.Add(typeof(DummyConsumer));
        var middleware = new InboxConsumeMiddleware<CustomSchemaTestInboxDbContext>(
            [new InboxOptionsHolder<CustomSchemaTestInboxDbContext>(opts)],
            new FakeConstraintClassifier("PK_InboxMessages"));

        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "custom-1");
        await middleware.Invoke(msgCtx, () => Task.CompletedTask);

        var cmd = Assert.Single(dbConn.ExecutedCommands);
        Assert.Contains("[custom_msg].[InboxMessages]", cmd.CommandText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CheckFirst_ExecutionStrategyRetriesOnFailure_WrapsCheckInExecutionStrategy()
    {
        var checkAttempts = 0;
        var dbConn = new FakeSqlConnection
        {
            OnExecuteScalar = cmd =>
            {
                if (cmd.CommandText.Contains("SELECT TOP (1) 1", StringComparison.OrdinalIgnoreCase))
                {
                    if (Interlocked.Increment(ref checkAttempts) == 1)
                    {
                        throw new TransientRetryTestException("Transient failure during CheckFirst probe");
                    }

                    return null;
                }

                return 1;
            },
        };

        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn, sql => sql.ExecutionStrategy(deps => new RetryOnceTransientStrategy(deps)))
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        using var services = BuildServices(dbContext);
        var middleware = CreateMiddleware<TestInboxDbContext>(InboxDuplicateCheck.CheckFirst);
        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "cf-retry-1");

        var nextRuns = 0;
        await middleware.Invoke(msgCtx, () =>
        {
            Interlocked.Increment(ref nextRuns);
            return Task.CompletedTask;
        });

        Assert.Equal(2, checkAttempts);
        Assert.Equal(1, nextRuns);
        Assert.Equal(1, dbConn.CommitTxCount);
    }

    [Fact]
    public async Task InsertFirst_And_CheckFirst_CustomColumnNames_UsesMappedColumnNames()
    {
        var dbConn = new FakeSqlConnection
        {
            OnExecuteScalar = cmd => cmd.CommandText.Contains("SELECT TOP (1) 1", StringComparison.OrdinalIgnoreCase) ? null : 1,
        };
        var options = new DbContextOptionsBuilder<CustomColumnTestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new CustomColumnTestInboxDbContext(options);
        var sc = new ServiceCollection();
        sc.AddSingleton(dbContext);
        using var services = sc.BuildServiceProvider();

        var opts = new AsterInboxOptions { DuplicateCheck = InboxDuplicateCheck.CheckFirst };
        opts.Consumers.Add(typeof(DummyConsumer));
        var middleware = new InboxConsumeMiddleware<CustomColumnTestInboxDbContext>(
            [new InboxOptionsHolder<CustomColumnTestInboxDbContext>(opts)],
            new FakeConstraintClassifier("PK_InboxMessages"));

        var msgCtx = CreateMiddlewareContext(services, typeof(DummyConsumer), "ep-1", "mem", "col-1");
        await middleware.Invoke(msgCtx, () => Task.CompletedTask);

        Assert.Equal(2, dbConn.ExecutedCommands.Count);
        var checkSql = dbConn.ExecutedCommands[0].CommandText;
        var insertSql = dbConn.ExecutedCommands[1].CommandText;

        Assert.Contains("[consumer_col]", checkSql, StringComparison.Ordinal);
        Assert.Contains("[transport_col]", checkSql, StringComparison.Ordinal);
        Assert.Contains("[msg_id_col]", checkSql, StringComparison.Ordinal);
        Assert.DoesNotContain("[ConsumerName]", checkSql, StringComparison.Ordinal);

        Assert.Contains("[consumer_col]", insertSql, StringComparison.Ordinal);
        Assert.Contains("[transport_col]", insertSql, StringComparison.Ordinal);
        Assert.Contains("[msg_id_col]", insertSql, StringComparison.Ordinal);
        Assert.Contains("[msg_type_col]", insertSql, StringComparison.Ordinal);
        Assert.Contains("[processed_at_col]", insertSql, StringComparison.Ordinal);
        Assert.DoesNotContain("[ConsumerName]", insertSql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ResolveSqlSpec_InvalidSchema_ThrowsArgumentException()
    {
        var dbConn = new FakeSqlConnection();
        var options = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;

        await using var dbContext = new TestInboxDbContext(options);
        using var services = BuildServices(dbContext);

        // Build an unmapped context where schema comes from AsterInboxOptions directly.
        var unmappedOptions = new DbContextOptionsBuilder<UnmappedInboxDbContext>()
            .UseSqlServer(dbConn)
            .Options;
        await using var unmappedDb = new UnmappedInboxDbContext(unmappedOptions);
        var sc = new ServiceCollection();
        sc.AddSingleton(unmappedDb);
        using var unmappedServices = sc.BuildServiceProvider();

        var opts = new AsterInboxOptions { Schema = "bad-schema;", DuplicateCheck = InboxDuplicateCheck.InsertFirst };
        opts.Consumers.Add(typeof(DummyConsumer));
        var middleware = new InboxConsumeMiddleware<UnmappedInboxDbContext>(
            [new InboxOptionsHolder<UnmappedInboxDbContext>(opts)],
            new FakeConstraintClassifier("PK_InboxMessages"));

        var msgCtx = CreateMiddlewareContext(unmappedServices, typeof(DummyConsumer), "ep-1", "mem", "invalid-schema-1");
        await Assert.ThrowsAsync<ArgumentException>(() => middleware.Invoke(msgCtx, () => Task.CompletedTask));
    }

    private static ServiceProvider BuildServices(TestInboxDbContext dbContext)
    {
        var sc = new ServiceCollection();
        sc.AddSingleton(dbContext);
        return sc.BuildServiceProvider();
    }

    private static InboxConsumeMiddleware<TDbContext> CreateMiddleware<TDbContext>(
        InboxDuplicateCheck duplicateCheck,
        IDbUniqueViolationClassifier? classifier = null,
        ILogger<InboxConsumeMiddleware<TDbContext>>? logger = null,
        InboxTestHooks? hooks = null)
        where TDbContext : DbContext
    {
        var opts = new AsterInboxOptions { DuplicateCheck = duplicateCheck };
        opts.Consumers.Add(typeof(DummyConsumer));
        var holder = new InboxOptionsHolder<TDbContext>(opts);
        return new InboxConsumeMiddleware<TDbContext>(
            [holder],
            classifier ?? new FakeConstraintClassifier("PK_InboxMessages"),
            logger,
            new FakeTimeProvider(new DateTimeOffset(2026, 12, 3, 12, 0, 0, TimeSpan.Zero)),
            hooks);
    }

    private static ConsumeMiddlewareContext CreateMiddlewareContext(
        IServiceProvider services,
        Type consumerType,
        string endpointName,
        string transportName,
        string messageId)
    {
        var env = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "unit.test.msg",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: ReadOnlyMemory<byte>.Empty);

        var consumeCtx = new FakeConsumeContext(env, CancellationToken.None);
        return new ConsumeMiddlewareContext(consumeCtx, consumerType, endpointName, transportName, services);
    }

    private sealed class DummyConsumer;

    private sealed class TestInboxDbContext(DbContextOptions<TestInboxDbContext> options) : DbContext(options)
    {
        public DbSet<DummyBusinessRow> BusinessRows => Set<DummyBusinessRow>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<DummyBusinessRow>(e =>
            {
                e.ToTable("BusinessRows", "test");
                e.HasKey(x => x.Id);
            });
            modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.SqlServer, excludeFromMigrations: true);
        }
    }

    private sealed class CustomSchemaTestInboxDbContext(DbContextOptions<CustomSchemaTestInboxDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.SqlServer, schema: "custom_msg", excludeFromMigrations: true);
        }
    }

    private sealed class CustomColumnTestInboxDbContext(DbContextOptions<CustomColumnTestInboxDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.SqlServer, excludeFromMigrations: true);
            modelBuilder.Entity<InboxMessage>(entity =>
            {
                entity.Property(e => e.ConsumerName).HasColumnName("consumer_col");
                entity.Property(e => e.TransportName).HasColumnName("transport_col");
                entity.Property(e => e.MessageId).HasColumnName("msg_id_col");
                entity.Property(e => e.MessageType).HasColumnName("msg_type_col");
                entity.Property(e => e.ProcessedAtUtc).HasColumnName("processed_at_col");
            });
        }
    }

    private sealed class UnmappedInboxDbContext(DbContextOptions<UnmappedInboxDbContext> options) : DbContext(options);

    private sealed class DummyBusinessRow
    {
        public Guid Id { get; set; }
    }

    private sealed class FakeConsumeContext(MessageEnvelope envelope, CancellationToken cancellationToken) : ConsumeContext
    {
        public override MessageEnvelope Envelope { get; } = envelope;
        public override CancellationToken CancellationToken { get; } = cancellationToken;
        public override IPublishEndpoint PublishEndpoint => throw new NotSupportedException();
        public override ISendEndpointProvider SendEndpointProvider => throw new NotSupportedException();
    }

    private sealed class FakeConstraintClassifier(string expectedConstraint) : IDbUniqueViolationClassifier
    {
        public bool IsUniqueViolation(DbUpdateException exception, string constraintName) =>
            string.Equals(constraintName, expectedConstraint, StringComparison.Ordinal)
            && exception.InnerException is FakeDbException fex
            && fex.Message.Contains(expectedConstraint, StringComparison.OrdinalIgnoreCase);
    }

    private sealed class FakeDbException(string message) : DbException(message);

    private sealed class TransientRetryTestException(string message) : Exception(message);

    private sealed class RetryOnceTransientStrategy(ExecutionStrategyDependencies dependencies)
        : ExecutionStrategy(dependencies, maxRetryCount: 2, maxRetryDelay: TimeSpan.FromMilliseconds(1))
    {
        protected override bool ShouldRetryOn(Exception exception) => exception is TransientRetryTestException;
    }

    private sealed class PostCommitRetryStrategy(ExecutionStrategyDependencies dependencies, Func<int> onAttempt)
        : ExecutionStrategy(dependencies, maxRetryCount: 2, maxRetryDelay: TimeSpan.FromMilliseconds(1))
    {
        private static readonly AsyncLocal<int> Depth = new();

        protected override bool ShouldRetryOn(Exception exception) => exception is TransientRetryTestException;

        public override async Task<TResult> ExecuteAsync<TState, TResult>(
            TState state,
            Func<DbContext, TState, CancellationToken, Task<TResult>> operation,
            Func<DbContext, TState, CancellationToken, Task<ExecutionResult<TResult>>>? verifySucceeded,
            CancellationToken cancellationToken = default)
        {
            if (Depth.Value > 0)
            {
                return await operation(Dependencies.CurrentContext.Context, state, cancellationToken);
            }

            return await base.ExecuteAsync(
                state,
                async (ctx, s, ct) =>
                {
                    Depth.Value++;
                    try
                    {
                        var attempt = onAttempt();
                        var res = await operation(ctx, s, ct);
                        if (attempt == 1)
                        {
                            throw new TransientRetryTestException("Simulated post-commit drop");
                        }

                        return res;
                    }
                    finally
                    {
                        Depth.Value--;
                    }
                },
                verifySucceeded,
                cancellationToken);
        }
    }

    private sealed class ListLogger<T> : ILogger<T>
    {
        public List<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Add((logLevel, eventId, formatter(state, exception)));
    }

    private sealed class FakeSqlConnection : DbConnection
    {
        private ConnectionState _state = ConnectionState.Closed;

        public int BeginTxCount { get; private set; }
        public int CommitTxCount { get; private set; }
        public int RollbackTxCount { get; private set; }
        public int NextNonQueryResult { get; set; } = 1;
        public object? NextScalarResult { get; set; } = 1;
        public Exception? NextNonQueryException { get; set; }
        public Func<DbCommand, int>? OnExecuteNonQuery { get; set; }
        public Func<DbCommand, object?>? OnExecuteScalar { get; set; }
        public List<(string CommandText, object?[] ParamValues)> ExecutedCommands { get; } = [];

        [AllowNull]
        public override string ConnectionString { get; set; } = "Server=127.0.0.1;Database=Fake;";
        public override string Database => "Fake";
        public override string DataSource => "127.0.0.1";
        public override string ServerVersion => "16.00.0000";
        public override ConnectionState State => _state;

        public override void ChangeDatabase(string databaseName) { }
        public override void Close() => _state = ConnectionState.Closed;
        public override void Open() => _state = ConnectionState.Open;
        public override Task OpenAsync(CancellationToken cancellationToken)
        {
            _state = ConnectionState.Open;
            return Task.CompletedTask;
        }

        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
        {
            BeginTxCount++;
            return new FakeDbTransaction(this, isolationLevel);
        }

        protected override DbCommand CreateDbCommand() => new FakeDbCommand(this);

        internal void RecordCommit() => CommitTxCount++;
        internal void RecordRollback() => RollbackTxCount++;
    }

    private sealed class FakeDbTransaction(FakeSqlConnection connection, IsolationLevel isolationLevel) : DbTransaction
    {
        private bool _completed;
        public override IsolationLevel IsolationLevel => isolationLevel;
        protected override DbConnection DbConnection => connection;

        public override void Commit()
        {
            if (!_completed)
            {
                _completed = true;
                connection.RecordCommit();
            }
        }

        public override void Rollback()
        {
            if (!_completed)
            {
                _completed = true;
                connection.RecordRollback();
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing && !_completed)
            {
                _completed = true;
                connection.RecordRollback();
            }

            base.Dispose(disposing);
        }
    }

    private sealed class FakeDbCommand(FakeSqlConnection connection) : DbCommand
    {
        private readonly FakeParameterCollection _parameters = new();

        [AllowNull]
        public override string CommandText { get; set; } = string.Empty;
        public override int CommandTimeout { get; set; } = 30;
        public override CommandType CommandType { get; set; } = CommandType.Text;
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }

        protected override DbConnection? DbConnection { get; set; } = connection;
        protected override DbParameterCollection DbParameterCollection => _parameters;
        protected override DbTransaction? DbTransaction { get; set; }

        public override void Cancel() { }
        public override void Prepare() { }

        public override int ExecuteNonQuery()
        {
            connection.ExecutedCommands.Add((CommandText, _parameters.Cast<DbParameter>().Select(p => p.Value).ToArray()));
            if (connection.NextNonQueryException is { } ex)
            {
                connection.NextNonQueryException = null;
                throw ex;
            }

            return connection.OnExecuteNonQuery is { } handler ? handler(this) : connection.NextNonQueryResult;
        }

        public override object? ExecuteScalar()
        {
            connection.ExecutedCommands.Add((CommandText, _parameters.Cast<DbParameter>().Select(p => p.Value).ToArray()));
            if (connection.NextNonQueryException is { } ex)
            {
                connection.NextNonQueryException = null;
                throw ex;
            }

            return connection.OnExecuteScalar is { } handler ? handler(this) : connection.NextScalarResult;
        }

        protected override DbParameter CreateDbParameter() => new FakeDbParameter();

        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
        {
            connection.ExecutedCommands.Add((CommandText, _parameters.Cast<DbParameter>().Select(p => p.Value).ToArray()));
            if (connection.NextNonQueryException is { } ex)
            {
                connection.NextNonQueryException = null;
                throw ex;
            }

            var scalar = connection.OnExecuteScalar is { } handler ? handler(this) : connection.NextScalarResult;
            return new FakeScalarDataReader(scalar);
        }
    }

    private sealed class FakeScalarDataReader(object? scalar) : DbDataReader
    {
        private bool _read;
        private readonly bool _hasRow = scalar is not null;

        public override int FieldCount => 1;
        public override bool HasRows => _hasRow;
        public override bool IsClosed => false;
        public override int RecordsAffected => -1;
        public override int Depth => 0;
        public override object this[int ordinal] => scalar!;
        public override object this[string name] => scalar!;

        public override bool Read()
        {
            if (!_hasRow || _read)
            {
                return false;
            }

            _read = true;
            return true;
        }

        public override bool NextResult() => false;
        public override bool GetBoolean(int ordinal) => Convert.ToBoolean(scalar, CultureInfo.InvariantCulture);
        public override byte GetByte(int ordinal) => Convert.ToByte(scalar, CultureInfo.InvariantCulture);
        public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
        public override char GetChar(int ordinal) => Convert.ToChar(scalar, CultureInfo.InvariantCulture);
        public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
        public override string GetDataTypeName(int ordinal) => "int";
        public override DateTime GetDateTime(int ordinal) => Convert.ToDateTime(scalar, CultureInfo.InvariantCulture);
        public override decimal GetDecimal(int ordinal) => Convert.ToDecimal(scalar, CultureInfo.InvariantCulture);
        public override double GetDouble(int ordinal) => Convert.ToDouble(scalar, CultureInfo.InvariantCulture);
        public override Type GetFieldType(int ordinal) => scalar?.GetType() ?? typeof(int);
        public override float GetFloat(int ordinal) => Convert.ToSingle(scalar, CultureInfo.InvariantCulture);
        public override Guid GetGuid(int ordinal) => (Guid)scalar!;
        public override short GetInt16(int ordinal) => Convert.ToInt16(scalar, CultureInfo.InvariantCulture);
        public override int GetInt32(int ordinal) => Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
        public override long GetInt64(int ordinal) => Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
        public override string GetName(int ordinal) => "Value";
        public override int GetOrdinal(string name) => 0;
        public override string GetString(int ordinal) => Convert.ToString(scalar, CultureInfo.InvariantCulture) ?? string.Empty;
        public override object GetValue(int ordinal) => scalar!;
        public override int GetValues(object[] values) { values[0] = scalar!; return 1; }
        public override bool IsDBNull(int ordinal) => scalar is null or DBNull;
        public override IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
    }

    private sealed class FakeDbParameter : DbParameter
    {
        public override DbType DbType { get; set; }
        public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
        public override bool IsNullable { get; set; }
        [AllowNull]
        public override string ParameterName { get; set; } = string.Empty;
        public override int Size { get; set; }
        [AllowNull]
        public override string SourceColumn { get; set; } = string.Empty;
        public override bool SourceColumnNullMapping { get; set; }
        public override object? Value { get; set; }
        public override void ResetDbType() { }
    }

    private sealed class FakeParameterCollection : DbParameterCollection
    {
        private readonly List<DbParameter> _items = [];
        public override int Count => _items.Count;
        public override object SyncRoot => ((ICollection)_items).SyncRoot;
        public override int Add(object value) { _items.Add((DbParameter)value); return _items.Count - 1; }
        public override void AddRange(Array values) { foreach (DbParameter v in values) _items.Add(v); }
        public override void Clear() => _items.Clear();
        public override bool Contains(object value) => _items.Contains((DbParameter)value);
        public override bool Contains(string value) => IndexOf(value) >= 0;
        public override void CopyTo(Array array, int index) => ((ICollection)_items).CopyTo(array, index);
        public override IEnumerator GetEnumerator() => _items.GetEnumerator();
        public override int IndexOf(object value) => _items.IndexOf((DbParameter)value);
        public override int IndexOf(string parameterName) => _items.FindIndex(p => string.Equals(p.ParameterName, parameterName, StringComparison.Ordinal));
        public override void Insert(int index, object value) => _items.Insert(index, (DbParameter)value);
        public override void Remove(object value) => _items.Remove((DbParameter)value);
        public override void RemoveAt(int index) => _items.RemoveAt(index);
        public override void RemoveAt(string parameterName) { var i = IndexOf(parameterName); if (i >= 0) _items.RemoveAt(i); }
        protected override DbParameter GetParameter(int index) => _items[index];
        protected override DbParameter GetParameter(string parameterName) => _items[IndexOf(parameterName)];
        protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
        protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOf(parameterName)] = value;
    }
}
