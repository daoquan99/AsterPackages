using System.Globalization;
using System.Reflection;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.PostgreSql.IntegrationTests;

internal sealed class PostgreSqlConformanceDbContext(DbContextOptions<PostgreSqlConformanceDbContext> options)
    : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
    }
}

internal static class PostgreSqlConformanceDataHelper
{
    public static async Task SeedAsync(string connectionString, IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken)
    {
        if (seeds.Count == 0)
        {
            return;
        }

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);

        var insertedMessages = new HashSet<Guid>();
        foreach (var seed in seeds)
        {
            if (insertedMessages.Add(seed.OutboxMessageId))
            {
                await using var msgCmd = conn.CreateCommand();
                msgCmd.Transaction = tx;
                msgCmd.CommandText = """
                    INSERT INTO "messaging"."OutboxMessages"
                        ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc",
                         "CorrelationId", "CausationId", "TraceParent", "TenantId", "PartitionKey")
                    VALUES
                        (@id, @msgId, @msgType, @ver, @ct, @payload, @headers, @created,
                         @corr, @caus, @trace, @tenant, @pk);
                    """;
                msgCmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = seed.OutboxMessageId;
                msgCmd.Parameters.Add("@msgId", NpgsqlDbType.Varchar, 128).Value = seed.MessageId;
                msgCmd.Parameters.Add("@msgType", NpgsqlDbType.Varchar, 256).Value = seed.MessageType;
                msgCmd.Parameters.Add("@ver", NpgsqlDbType.Integer).Value = seed.SchemaVersion;
                msgCmd.Parameters.Add("@ct", NpgsqlDbType.Varchar, 128).Value = seed.ContentType;
                msgCmd.Parameters.Add("@payload", NpgsqlDbType.Text).Value = seed.Payload;
                msgCmd.Parameters.Add("@headers", NpgsqlDbType.Text).Value = seed.HeadersJson;
                msgCmd.Parameters.Add("@created", NpgsqlDbType.TimestampTz).Value = EnsureUtc(seed.CreatedAtUtc);
                msgCmd.Parameters.Add("@corr", NpgsqlDbType.Varchar, 128).Value = (object?)seed.CorrelationId ?? DBNull.Value;
                msgCmd.Parameters.Add("@caus", NpgsqlDbType.Varchar, 128).Value = (object?)seed.CausationId ?? DBNull.Value;
                msgCmd.Parameters.Add("@trace", NpgsqlDbType.Varchar, 256).Value = (object?)seed.TraceParent ?? DBNull.Value;
                msgCmd.Parameters.Add("@tenant", NpgsqlDbType.Varchar, 128).Value = (object?)seed.TenantId ?? DBNull.Value;
                msgCmd.Parameters.Add("@pk", NpgsqlDbType.Varchar, 256).Value = (object?)seed.PartitionKey ?? DBNull.Value;
                await msgCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var delCmd = conn.CreateCommand();
            delCmd.Transaction = tx;
            delCmd.CommandText = """
                INSERT INTO "messaging"."OutboxDeliveries"
                    ("Id", "OutboxMessageId", "TransportName", "Destination", "RoutingKey", "Status", "AttemptCount",
                     "NextAttemptAtUtc", "LeaseToken", "LeaseUntilUtc", "CreatedAtUtc", "PublishedAtUtc", "DeadLetteredAtUtc", "LastError")
                VALUES
                    (@id, @outboxId, @transport, @dest, @rk, @status, @attempt,
                     @next, @token, @leaseUntil, @created, @published, @deadLettered, @lastError);
                """;
            delCmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = seed.DeliveryId;
            delCmd.Parameters.Add("@outboxId", NpgsqlDbType.Uuid).Value = seed.OutboxMessageId;
            delCmd.Parameters.Add("@transport", NpgsqlDbType.Varchar, 128).Value = seed.TransportName;
            delCmd.Parameters.Add("@dest", NpgsqlDbType.Varchar, 512).Value = seed.Destination;
            delCmd.Parameters.Add("@rk", NpgsqlDbType.Varchar, 256).Value = (object?)seed.RoutingKey ?? DBNull.Value;
            delCmd.Parameters.Add("@status", NpgsqlDbType.Smallint).Value = (short)seed.Status;
            delCmd.Parameters.Add("@attempt", NpgsqlDbType.Integer).Value = seed.AttemptCount;
            delCmd.Parameters.Add("@next", NpgsqlDbType.TimestampTz).Value = EnsureUtc(seed.NextAttemptAtUtc);
            delCmd.Parameters.Add("@token", NpgsqlDbType.Uuid).Value = (object?)seed.LeaseToken ?? DBNull.Value;
            delCmd.Parameters.Add("@leaseUntil", NpgsqlDbType.TimestampTz).Value = seed.LeaseUntilUtc.HasValue ? EnsureUtc(seed.LeaseUntilUtc.Value) : DBNull.Value;
            delCmd.Parameters.Add("@created", NpgsqlDbType.TimestampTz).Value = EnsureUtc(seed.CreatedAtUtc);
            delCmd.Parameters.Add("@published", NpgsqlDbType.TimestampTz).Value = seed.PublishedAtUtc.HasValue ? EnsureUtc(seed.PublishedAtUtc.Value) : DBNull.Value;
            delCmd.Parameters.Add("@deadLettered", NpgsqlDbType.TimestampTz).Value = seed.DeadLetteredAtUtc.HasValue ? EnsureUtc(seed.DeadLetteredAtUtc.Value) : DBNull.Value;
            delCmd.Parameters.Add("@lastError", NpgsqlDbType.Varchar, 4000).Value = (object?)seed.LastError ?? DBNull.Value;
            await delCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
    }

    public static async Task<DeliverySnapshot?> ReadDeliveryAsync(
        string connectionString,
        Guid deliveryId,
        CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT "Id", "OutboxMessageId", "Status", "AttemptCount", "NextAttemptAtUtc", "LeaseToken", "LeaseUntilUtc",
                   "PublishedAtUtc", "DeadLetteredAtUtc", "LastError"
            FROM "messaging"."OutboxDeliveries"
            WHERE "Id" = @id;
            """;
        cmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = deliveryId;

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new DeliverySnapshot(
            Id: reader.GetGuid(0),
            OutboxMessageId: reader.GetGuid(1),
            Status: (OutboxDeliveryStatus)reader.GetInt16(2),
            AttemptCount: reader.GetInt32(3),
            NextAttemptAtUtc: reader.GetDateTime(4),
            LeaseToken: reader.IsDBNull(5) ? null : reader.GetGuid(5),
            LeaseUntilUtc: reader.IsDBNull(6) ? null : reader.GetDateTime(6),
            PublishedAtUtc: reader.IsDBNull(7) ? null : reader.GetDateTime(7),
            DeadLetteredAtUtc: reader.IsDBNull(8) ? null : reader.GetDateTime(8),
            LastError: reader.IsDBNull(9) ? null : reader.GetString(9));
    }

    public static async Task AdvanceDbClockAsync(
        string connectionString,
        TimeSpan delta,
        IReadOnlyCollection<Guid>? deliveryIds,
        CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();

        if (deliveryIds is { Count: > 0 })
        {
            cmd.CommandText = """
                UPDATE "messaging"."OutboxDeliveries"
                SET "NextAttemptAtUtc" = "NextAttemptAtUtc" - @delta,
                    "LeaseUntilUtc" = CASE WHEN "LeaseUntilUtc" IS NULL THEN NULL ELSE "LeaseUntilUtc" - @delta END
                WHERE "Id" = ANY(@ids);
                """;
            cmd.Parameters.Add("@ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid).Value = deliveryIds.ToArray();
        }
        else
        {
            cmd.CommandText = """
                UPDATE "messaging"."OutboxDeliveries"
                SET "NextAttemptAtUtc" = "NextAttemptAtUtc" - @delta,
                    "LeaseUntilUtc" = CASE WHEN "LeaseUntilUtc" IS NULL THEN NULL ELSE "LeaseUntilUtc" - @delta END;
                """;
        }

        cmd.Parameters.Add("@delta", NpgsqlDbType.Interval).Value = delta;
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public static ServiceProvider BuildStoreProvider(string connectionString)
    {
        var services = new ServiceCollection();
        services.AddAsterPostgreSqlOutboxStore(connectionString);
        return services.BuildServiceProvider();
    }

    private static DateTime EnsureUtc(DateTime dt) =>
        dt.Kind == DateTimeKind.Utc ? dt : dt.ToUniversalTime();
}

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlOutboxStoreConformanceTests(PostgreSqlContainerFixture fixture)
    : OutboxStoreConformanceTests, IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null)
        {
            await _sp.DisposeAsync();
        }

        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }

    protected override Task<IOutboxStore> CreateStoreAsync(CancellationToken cancellationToken = default)
    {
        _sp ??= PostgreSqlConformanceDataHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult(_sp.GetRequiredService<IOutboxStore>());
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);

    protected override Task AdvanceDbClockAsync(
        TimeSpan delta,
        IReadOnlyCollection<Guid>? deliveryIds = null,
        CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.AdvanceDbClockAsync(_db!.ConnectionString, delta, deliveryIds, cancellationToken);
}

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlOutboxBatchStoreConformanceTests(PostgreSqlContainerFixture fixture)
    : OutboxBatchStoreConformanceTests, IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null)
        {
            await _sp.DisposeAsync();
        }

        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }

    protected override Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(
        CancellationToken cancellationToken = default)
    {
        _sp ??= PostgreSqlConformanceDataHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult((
            _sp.GetRequiredService<IOutboxStore>(),
            _sp.GetRequiredService<IOutboxBatchStore>()));
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlOutboxAdminConformanceTests(PostgreSqlContainerFixture fixture)
    : OutboxAdminConformanceTests, IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null)
        {
            await _sp.DisposeAsync();
        }

        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }

    protected override Task<IOutboxAdmin> CreateStoreAsync(CancellationToken cancellationToken = default)
    {
        _sp ??= PostgreSqlConformanceDataHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult(_sp.GetRequiredService<IOutboxAdmin>());
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlCleanupStoreConformanceTests(PostgreSqlContainerFixture fixture)
    : CleanupStoreConformanceTests, IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null)
        {
            await _sp.DisposeAsync();
        }

        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }

    protected override Task<(IMessagingCleanupStore OutboxInboxCleanup, ISagaCleanupStore? SagaCleanup)> CreateStoreAsync(
        CancellationToken cancellationToken = default)
    {
        _sp ??= PostgreSqlConformanceDataHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult<(IMessagingCleanupStore, ISagaCleanupStore?)>((
            _sp.GetRequiredService<IMessagingCleanupStore>(),
            _sp.GetService<ISagaCleanupStore>()));
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlSagaStoreConformanceTests(PostgreSqlContainerFixture fixture)
    : SagaStoreConformanceTests, IAsyncLifetime
{
    private readonly List<AsyncServiceScope> _scopes = [];
    private readonly object _lock = new();
    private PostgreSqlTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

    public async Task DisposeAsync()
    {
        foreach (var scope in _scopes)
        {
            await scope.DisposeAsync();
        }

        if (_sp is not null)
        {
            await _sp.DisposeAsync();
        }

        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }

    protected override Task<ISagaStore> CreateStoreAsync(
        IReadOnlyCollection<Type> sagaTypes,
        CancellationToken cancellationToken = default)
    {
        lock (_lock)
        {
            if (_sp is null)
            {
                var services = new ServiceCollection();
                services.AddDbContext<PostgreSqlConformanceDbContext>(o => o.UseNpgsql(_db!.ConnectionString));
                services.AddAsterPostgreSqlOutboxStore(_db!.ConnectionString);
                services.AddAsterSagaStore<PostgreSqlConformanceDbContext>(o =>
                {
                    foreach (var t in sagaTypes)
                    {
                        o.Sagas.Add(t);
                    }
                });
                _sp = services.BuildServiceProvider();
            }

            var scope = _sp.CreateAsyncScope();
            _scopes.Add(scope);
            return Task.FromResult(scope.ServiceProvider.GetServices<ISagaStore>().Single());
        }
    }
}

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlInboxConformanceTests(PostgreSqlContainerFixture fixture)
    : InboxConformanceTests, IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

    public async Task DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }

    protected override Task<IHost> CreateConsumeHostAsync(
        Type consumerType,
        Action<IServiceCollection>? configureServices = null,
        CancellationToken cancellationToken = default)
    {
        var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PostgreSqlConformanceDbContext>(o => o.UseNpgsql(_db!.ConnectionString));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    typeof(AsterMessagingBuilder)
                        .GetMethod(nameof(AsterMessagingBuilder.AddConsumer), BindingFlags.Instance | BindingFlags.Public)!
                        .MakeGenericMethod(consumerType)
                        .Invoke(m, null);

                    Action<EndpointConfigurator> configureEndpoint = e => e.Name = "conformance-inbox";
                    typeof(AsterMessagingBuilder)
                        .GetMethod(nameof(AsterMessagingBuilder.ConfigureEndpoint), BindingFlags.Instance | BindingFlags.Public)!
                        .MakeGenericMethod(consumerType)
                        .Invoke(m, [configureEndpoint]);
                });
                services.AddAsterPostgreSqlOutboxStore(_db!.ConnectionString);
                services.AddAsterInbox<PostgreSqlConformanceDbContext>(o => o.Consumers.Add(consumerType));
                configureServices?.Invoke(services);
            })
            .Build();

        return Task.FromResult(host);
    }

    protected override async Task<int> ReadInboxCountAsync(
        string consumerName,
        string transportName,
        string messageId,
        CancellationToken cancellationToken = default)
    {
        await using var conn = new NpgsqlConnection(_db!.ConnectionString);
        await conn.OpenAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(*)
            FROM "messaging"."InboxMessages"
            WHERE "ConsumerName" = @c AND "TransportName" = @t AND "MessageId" = @m;
            """;
        cmd.Parameters.Add("@c", NpgsqlDbType.Varchar, 200).Value = consumerName;
        cmd.Parameters.Add("@t", NpgsqlDbType.Varchar, 128).Value = transportName;
        cmd.Parameters.Add("@m", NpgsqlDbType.Varchar, 128).Value = messageId;
        var count = await cmd.ExecuteScalarAsync(cancellationToken);
        return Convert.ToInt32(count, CultureInfo.InvariantCulture);
    }
}

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlDispatcherConcurrencyConformanceTests(PostgreSqlContainerFixture fixture)
    : DispatcherConcurrencyConformanceTests, IAsyncLifetime
{
    private PostgreSqlTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null)
        {
            await _sp.DisposeAsync();
        }

        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }

    protected override Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(
        CancellationToken cancellationToken = default)
    {
        _sp ??= PostgreSqlConformanceDataHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult((
            _sp.GetRequiredService<IOutboxStore>(),
            _sp.GetRequiredService<IOutboxBatchStore>()));
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        PostgreSqlConformanceDataHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}
