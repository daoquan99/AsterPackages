using System.Data.Common;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class Phase10ScaffoldAndOptionsTests
{
    [Fact]
    public void OutboxDispatcherOptions_MaxPublishConcurrency_DefaultsAndValidatesBounds()
    {
        var options = new OutboxDispatcherOptions();
        Assert.Equal(1, options.MaxPublishConcurrency);

        OutboxDispatcher.ValidateOptions(options);

        options.MaxPublishConcurrency = 256;
        OutboxDispatcher.ValidateOptions(options);

        options.MaxPublishConcurrency = 0;
        Assert.Throws<MessagingConfigurationException>(() => OutboxDispatcher.ValidateOptions(options));

        options.MaxPublishConcurrency = -1;
        Assert.Throws<MessagingConfigurationException>(() => OutboxDispatcher.ValidateOptions(options));

        options.MaxPublishConcurrency = 257;
        Assert.Throws<MessagingConfigurationException>(() => OutboxDispatcher.ValidateOptions(options));
    }

    [Fact]
    public void PersistenceAbstractions_And_Hooks_AreVisibleToEfCoreTests()
    {
        var hooks = new OutboxDispatcherTestHooks
        {
            BeforeBatchMark = _ => Task.CompletedTask,
            OnItemStarted = _ => { },
        };

        Assert.NotNull(hooks.BeforeBatchMark);
        Assert.NotNull(hooks.OnItemStarted);
        Assert.NotNull(typeof(IOutboxBatchStore));

        var leaseRef = new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid());
        Assert.NotEqual(Guid.Empty, leaseRef.DeliveryId);

        var inboxOpts = new AsterInboxOptions();
        Assert.Equal(InboxDuplicateCheck.InsertFirst, inboxOpts.DuplicateCheck);
        inboxOpts.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
        Assert.Equal(InboxDuplicateCheck.CheckFirst, inboxOpts.DuplicateCheck);
    }

    [Fact]
    public void ModelBuilder_LegacyOverload_EqualsSqlServerDialect()
    {
        using var legacyCtx = new LegacySqlServerDbContext(CreateDummySqlServerOptions<LegacySqlServerDbContext>());
        using var explicitCtx = new ExplicitSqlServerDbContext(CreateDummySqlServerOptions<ExplicitSqlServerDbContext>());
        using var pgCtx = new ExplicitPostgreSqlDbContext(CreateDummySqlServerOptions<ExplicitPostgreSqlDbContext>());

        var entityNames = new[]
        {
            typeof(OutboxMessage).FullName!,
            typeof(OutboxDelivery).FullName!,
            typeof(InboxMessage).FullName!,
            typeof(SagaStateEntity).FullName!,
        };

        foreach (var entityName in entityNames)
        {
            var legacyEntity = legacyCtx.Model.FindEntityType(entityName)!;
            var explicitEntity = explicitCtx.Model.FindEntityType(entityName)!;
            var pgEntity = pgCtx.Model.FindEntityType(entityName)!;

            Assert.Null(legacyEntity.FindAnnotation("Aster:StoreDialect"));
            Assert.Equal((int)AsterStoreDialect.SqlServer, explicitEntity.FindAnnotation("Aster:StoreDialect")?.Value);
            Assert.Equal((int)AsterStoreDialect.PostgreSql, pgEntity.FindAnnotation("Aster:StoreDialect")?.Value);

            Assert.Equal(explicitEntity.GetTableName(), legacyEntity.GetTableName());
            Assert.Equal(explicitEntity.GetSchema(), legacyEntity.GetSchema());

            var table = StoreObjectIdentifier.Table(explicitEntity.GetTableName()!, explicitEntity.GetSchema());

            var legacyProps = legacyEntity.GetProperties().OrderBy(p => p.Name, StringComparer.Ordinal).ToArray();
            var explicitProps = explicitEntity.GetProperties().OrderBy(p => p.Name, StringComparer.Ordinal).ToArray();
            Assert.Equal(explicitProps.Length, legacyProps.Length);

            for (var i = 0; i < explicitProps.Length; i++)
            {
                var lp = legacyProps[i];
                var ep = explicitProps[i];
                Assert.Equal(ep.Name, lp.Name);
                Assert.Equal(ep.GetColumnName(table), lp.GetColumnName(table));
                Assert.Equal(ep.GetColumnType(table), lp.GetColumnType(table));
                Assert.Equal(ep.GetMaxLength(), lp.GetMaxLength());
                Assert.Equal(ep.IsNullable, lp.IsNullable);
                Assert.Equal(ep.GetDefaultValueSql(table), lp.GetDefaultValueSql(table));
                Assert.Equal(ep.ValueGenerated, lp.ValueGenerated);
                Assert.Equal(ep.IsConcurrencyToken, lp.IsConcurrencyToken);
                Assert.Equal(ep.GetValueConverter()?.GetType(), lp.GetValueConverter()?.GetType());
            }

            var legacyIndexes = legacyEntity.GetIndexes().Select(FormatIndex).OrderBy(x => x, StringComparer.Ordinal).ToArray();
            var explicitIndexes = explicitEntity.GetIndexes().Select(FormatIndex).OrderBy(x => x, StringComparer.Ordinal).ToArray();
            Assert.Equal(explicitIndexes, legacyIndexes);

            var legacyKeys = legacyEntity.GetKeys().Select(FormatKey).OrderBy(x => x, StringComparer.Ordinal).ToArray();
            var explicitKeys = explicitEntity.GetKeys().Select(FormatKey).OrderBy(x => x, StringComparer.Ordinal).ToArray();
            Assert.Equal(explicitKeys, legacyKeys);
        }

        static string FormatIndex(IIndex idx) =>
            $"{idx.GetDatabaseName()}:{idx.IsUnique}:{idx.GetFilter()}:{string.Join(",", idx.Properties.Select(p => p.Name))}";

        static string FormatKey(IKey key) =>
            $"{key.IsPrimaryKey()}:{key.GetName()}:{string.Join(",", key.Properties.Select(p => p.Name))}";
    }

    [Fact]
    public void ModelBuilder_PostgreSqlDialect_ValidatesSchemaLengthAndColumnTypes()
    {
        var tooLongSchema = new string('s', 64);
        var modelBuilder = new ModelBuilder();
        Assert.Throws<ArgumentException>(() => modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, tooLongSchema));
        Assert.Throws<ArgumentException>(() => modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql, tooLongSchema));
        Assert.Throws<ArgumentException>(() => modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql, tooLongSchema));

        using var pgCtx = new ExplicitPostgreSqlDbContext(CreateDummySqlServerOptions<ExplicitPostgreSqlDbContext>());
        var outboxDelivery = pgCtx.Model.FindEntityType(typeof(OutboxDelivery))!;
        var table = StoreObjectIdentifier.Table("OutboxDeliveries", "messaging");
        var statusProp = outboxDelivery.FindProperty(nameof(OutboxDelivery.Status))!;
        Assert.Equal("smallint", statusProp.GetColumnType(table));
        Assert.Equal(typeof(short), statusProp.GetProviderClrType());
        Assert.Equal(typeof(short), statusProp.FindRelationalTypeMapping()?.Converter?.ProviderClrType);

        var sagaEntity = pgCtx.Model.FindEntityType(typeof(SagaStateEntity))!;
        var sagaTable = StoreObjectIdentifier.Table("SagaStates", "messaging");
        var versionProp = sagaEntity.FindProperty(nameof(SagaStateEntity.Version))!;
        Assert.Equal("bytea", versionProp.GetColumnType(sagaTable));
        Assert.True(versionProp.IsConcurrencyToken);
        Assert.Equal(ValueGenerated.Never, versionProp.ValueGenerated);
    }

    [Fact]
    public async Task SagaStore_PostgreSql_VersionRotatesEachSave()
    {
        var interceptor = new CapturingVersionSaveInterceptor();
        var options = new DbContextOptionsBuilder<ExplicitPostgreSqlDbContext>()
            .UseSqlServer("Server=127.0.0.1;Database=Dummy;Trusted_Connection=True;")
            .AddInterceptors(interceptor)
            .Options;

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2028, 5, 1, 0, 0, 0, TimeSpan.Zero));
        await using var db = new ExplicitPostgreSqlDbContext(options);
        var store = new EfCoreSagaStore<ExplicitPostgreSqlDbContext>(
            db,
            [new SagaStoreOptionsHolder<ExplicitPostgreSqlDbContext>(new AsterSagaStoreOptions())],
            timeProvider: fakeTime);

        var initial = new SagaInstance<TestSagaData>(
            "pg-unit-saga",
            "corr-pg-1",
            SagaStates.Initial,
            new TestSagaData { Step = 1 },
            completedAtUtc: null,
            concurrencyToken: null);

        await store.Insert(initial, CancellationToken.None);
        Assert.Single(interceptor.Saves);
        var v1 = interceptor.Saves[0].Current;
        Assert.NotNull(v1);
        Assert.Equal(16, v1!.Length);

        fakeTime.Advance(TimeSpan.FromSeconds(5));
        await store.Update(
            new SagaInstance<TestSagaData>(
                "pg-unit-saga",
                "corr-pg-1",
                "step-2",
                new TestSagaData { Step = 2 },
                completedAtUtc: null,
                concurrencyToken: v1),
            CancellationToken.None);

        Assert.Equal(2, interceptor.Saves.Count);
        var save2 = interceptor.Saves[1];
        Assert.Equal(v1, save2.Original);
        Assert.NotNull(save2.Current);
        Assert.Equal(16, save2.Current!.Length);
        Assert.False(v1.AsSpan().SequenceEqual(save2.Current));

        var v2 = save2.Current!;
        fakeTime.Advance(TimeSpan.FromSeconds(5));
        await store.Update(
            new SagaInstance<TestSagaData>(
                "pg-unit-saga",
                "corr-pg-1",
                SagaStates.Completed,
                new TestSagaData { Step = 3 },
                completedAtUtc: fakeTime.GetUtcNow(),
                concurrencyToken: v2),
            CancellationToken.None);

        Assert.Equal(3, interceptor.Saves.Count);
        var save3 = interceptor.Saves[2];
        Assert.Equal(v2, save3.Original);
        Assert.NotNull(save3.Current);
        Assert.Equal(16, save3.Current!.Length);
        Assert.False(v2.AsSpan().SequenceEqual(save3.Current));
        Assert.False(v1.AsSpan().SequenceEqual(save3.Current));
    }

    [Fact]
    public void EfCoreTransactionTestInterceptor_IsDbTransactionInterceptor_AndResetsCleanly()
    {
        var interceptor = new EfCoreTransactionTestInterceptor();
        Assert.IsAssignableFrom<DbTransactionInterceptor>(interceptor);
        Assert.Equal(0, interceptor.TransactionStartingCount);
        Assert.Equal(0, interceptor.TransactionStartedCount);

        interceptor.Reset();
        Assert.Equal(0, interceptor.TransactionStartingCount);
        Assert.Equal(0, interceptor.TransactionStartedCount);
    }

    private static DbContextOptions<TContext> CreateDummySqlServerOptions<TContext>()
        where TContext : DbContext =>
        new DbContextOptionsBuilder<TContext>()
            .UseSqlServer("Server=127.0.0.1;Database=Dummy;Trusted_Connection=True;")
            .Options;

    private sealed class LegacySqlServerDbContext(DbContextOptions<LegacySqlServerDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
            modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
            modelBuilder.ConfigureAsterSagaEntities(excludeFromMigrations: true);
        }
    }

    private sealed class ExplicitSqlServerDbContext(DbContextOptions<ExplicitSqlServerDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.SqlServer, excludeFromMigrations: true);
            modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.SqlServer, excludeFromMigrations: true);
            modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.SqlServer, excludeFromMigrations: true);
        }
    }

    private sealed class ExplicitPostgreSqlDbContext(DbContextOptions<ExplicitPostgreSqlDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
            modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
            modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        }
    }

    private sealed class TestSagaData
    {
        public int Step { get; set; }
    }

    private sealed class CapturingVersionSaveInterceptor : SaveChangesInterceptor
    {
        public List<(byte[]? Original, byte[]? Current)> Saves { get; } = [];

        public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            if (eventData.Context is not null)
            {
                eventData.Context.ChangeTracker.DetectChanges();
                foreach (var entry in eventData.Context.ChangeTracker.Entries<SagaStateEntity>())
                {
                    var original = entry.Property(x => x.Version).OriginalValue?.ToArray();
                    var current = entry.Entity.Version?.ToArray();
                    Saves.Add((original, current));
                }

                // SuppressWithResult skips StateManager commit, so accept changes explicitly to match real DB save lifecycle.
                eventData.Context.ChangeTracker.AcceptAllChanges();
            }

            return ValueTask.FromResult(InterceptionResult<int>.SuppressWithResult(1));
        }
    }
}
