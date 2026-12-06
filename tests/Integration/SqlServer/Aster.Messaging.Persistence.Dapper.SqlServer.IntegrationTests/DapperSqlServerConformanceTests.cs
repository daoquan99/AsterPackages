using System.Data;
using System.Reflection;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.Dapper.SqlServer.IntegrationTests;

internal static class DapperSqlServerConformanceHelper
{
    public static async Task SeedAsync(string connectionString, IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken)
    {
        if (seeds.Count == 0)
        {
            return;
        }

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);
        await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(cancellationToken);

        var insertedMessages = new HashSet<Guid>();
        foreach (var seed in seeds)
        {
            if (insertedMessages.Add(seed.OutboxMessageId))
            {
                await using var msgCmd = conn.CreateCommand();
                msgCmd.Transaction = tx;
                msgCmd.CommandText = """
                    INSERT INTO [messaging].[OutboxMessages]
                        (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc,
                         CorrelationId, CausationId, TraceParent, TenantId, PartitionKey)
                    VALUES
                        (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc,
                         @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);
                    """;
                msgCmd.Parameters.Add("@Id", SqlDbType.UniqueIdentifier).Value = seed.OutboxMessageId;
                msgCmd.Parameters.Add("@MessageId", SqlDbType.NVarChar, 128).Value = seed.MessageId;
                msgCmd.Parameters.Add("@MessageType", SqlDbType.NVarChar, 256).Value = seed.MessageType;
                msgCmd.Parameters.Add("@SchemaVersion", SqlDbType.Int).Value = seed.SchemaVersion;
                msgCmd.Parameters.Add("@ContentType", SqlDbType.NVarChar, 128).Value = seed.ContentType;
                msgCmd.Parameters.Add("@Payload", SqlDbType.NVarChar, -1).Value = seed.Payload;
                msgCmd.Parameters.Add("@Headers", SqlDbType.NVarChar, -1).Value = seed.HeadersJson;
                msgCmd.Parameters.Add("@CreatedAtUtc", SqlDbType.DateTime2).Value = EnsureUtc(seed.CreatedAtUtc);
                msgCmd.Parameters.Add("@CorrelationId", SqlDbType.NVarChar, 128).Value = (object?)seed.CorrelationId ?? DBNull.Value;
                msgCmd.Parameters.Add("@CausationId", SqlDbType.NVarChar, 128).Value = (object?)seed.CausationId ?? DBNull.Value;
                msgCmd.Parameters.Add("@TraceParent", SqlDbType.NVarChar, 256).Value = (object?)seed.TraceParent ?? DBNull.Value;
                msgCmd.Parameters.Add("@TenantId", SqlDbType.NVarChar, 128).Value = (object?)seed.TenantId ?? DBNull.Value;
                msgCmd.Parameters.Add("@PartitionKey", SqlDbType.NVarChar, 256).Value = (object?)seed.PartitionKey ?? DBNull.Value;
                await msgCmd.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var delCmd = conn.CreateCommand();
            delCmd.Transaction = tx;
            delCmd.CommandText = """
                INSERT INTO [messaging].[OutboxDeliveries]
                    (Id, OutboxMessageId, TransportName, Destination, RoutingKey, Status, AttemptCount,
                     NextAttemptAtUtc, LeaseToken, LeaseUntilUtc, CreatedAtUtc, PublishedAtUtc, DeadLetteredAtUtc, LastError)
                VALUES
                    (@Id, @OutboxMessageId, @TransportName, @Destination, @RoutingKey, @Status, @AttemptCount,
                     @NextAttemptAtUtc, @LeaseToken, @LeaseUntilUtc, @CreatedAtUtc, @PublishedAtUtc, @DeadLetteredAtUtc, @LastError);
                """;
            delCmd.Parameters.Add("@Id", SqlDbType.UniqueIdentifier).Value = seed.DeliveryId;
            delCmd.Parameters.Add("@OutboxMessageId", SqlDbType.UniqueIdentifier).Value = seed.OutboxMessageId;
            delCmd.Parameters.Add("@TransportName", SqlDbType.NVarChar, 128).Value = seed.TransportName;
            delCmd.Parameters.Add("@Destination", SqlDbType.NVarChar, 512).Value = seed.Destination;
            delCmd.Parameters.Add("@RoutingKey", SqlDbType.NVarChar, 256).Value = (object?)seed.RoutingKey ?? DBNull.Value;
            delCmd.Parameters.Add("@Status", SqlDbType.TinyInt).Value = (byte)seed.Status;
            delCmd.Parameters.Add("@AttemptCount", SqlDbType.Int).Value = seed.AttemptCount;
            delCmd.Parameters.Add("@NextAttemptAtUtc", SqlDbType.DateTime2).Value = EnsureUtc(seed.NextAttemptAtUtc);
            delCmd.Parameters.Add("@LeaseToken", SqlDbType.UniqueIdentifier).Value = (object?)seed.LeaseToken ?? DBNull.Value;
            delCmd.Parameters.Add("@LeaseUntilUtc", SqlDbType.DateTime2).Value = seed.LeaseUntilUtc.HasValue ? EnsureUtc(seed.LeaseUntilUtc.Value) : DBNull.Value;
            delCmd.Parameters.Add("@CreatedAtUtc", SqlDbType.DateTime2).Value = EnsureUtc(seed.CreatedAtUtc);
            delCmd.Parameters.Add("@PublishedAtUtc", SqlDbType.DateTime2).Value = seed.PublishedAtUtc.HasValue ? EnsureUtc(seed.PublishedAtUtc.Value) : DBNull.Value;
            delCmd.Parameters.Add("@DeadLetteredAtUtc", SqlDbType.DateTime2).Value = seed.DeadLetteredAtUtc.HasValue ? EnsureUtc(seed.DeadLetteredAtUtc.Value) : DBNull.Value;
            delCmd.Parameters.Add("@LastError", SqlDbType.NVarChar, 4000).Value = (object?)seed.LastError ?? DBNull.Value;
            await delCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        await tx.CommitAsync(cancellationToken);
    }

    public static async Task<DeliverySnapshot?> ReadDeliveryAsync(
        string connectionString,
        Guid deliveryId,
        CancellationToken cancellationToken)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT Id, OutboxMessageId, Status, AttemptCount, NextAttemptAtUtc, LeaseToken, LeaseUntilUtc,
                   PublishedAtUtc, DeadLetteredAtUtc, LastError
            FROM [messaging].[OutboxDeliveries]
            WHERE Id = @id;
            """;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new DeliverySnapshot(
            Id: reader.GetGuid(0),
            OutboxMessageId: reader.GetGuid(1),
            Status: (OutboxDeliveryStatus)reader.GetByte(2),
            AttemptCount: reader.GetInt32(3),
            NextAttemptAtUtc: DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            LeaseToken: reader.IsDBNull(5) ? null : reader.GetGuid(5),
            LeaseUntilUtc: reader.IsDBNull(6) ? null : DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc),
            PublishedAtUtc: reader.IsDBNull(7) ? null : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc),
            DeadLetteredAtUtc: reader.IsDBNull(8) ? null : DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc),
            LastError: reader.IsDBNull(9) ? null : reader.GetString(9));
    }

    public static async Task AdvanceDbClockAsync(
        string connectionString,
        TimeSpan delta,
        IReadOnlyCollection<Guid>? deliveryIds,
        CancellationToken cancellationToken)
    {
        var shiftMs = -(long)delta.TotalMilliseconds;
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();

        if (deliveryIds is { Count: > 0 })
        {
            var idList = deliveryIds.ToArray();
            var paramNames = new string[idList.Length];
            for (var i = 0; i < idList.Length; i++)
            {
                paramNames[i] = $"@p{i}";
                cmd.Parameters.Add(paramNames[i], SqlDbType.UniqueIdentifier).Value = idList[i];
            }

            cmd.CommandText = $"""
                UPDATE [messaging].[OutboxDeliveries]
                SET NextAttemptAtUtc = DATEADD(millisecond, @ms, NextAttemptAtUtc),
                    LeaseUntilUtc = CASE WHEN LeaseUntilUtc IS NULL THEN NULL ELSE DATEADD(millisecond, @ms, LeaseUntilUtc) END
                WHERE Id IN ({string.Join(", ", paramNames)});
                """;
        }
        else
        {
            cmd.CommandText = """
                UPDATE [messaging].[OutboxDeliveries]
                SET NextAttemptAtUtc = DATEADD(millisecond, @ms, NextAttemptAtUtc),
                    LeaseUntilUtc = CASE WHEN LeaseUntilUtc IS NULL THEN NULL ELSE DATEADD(millisecond, @ms, LeaseUntilUtc) END;
                """;
        }

        cmd.Parameters.Add("@ms", SqlDbType.BigInt).Value = shiftMs;
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public static ServiceProvider BuildStoreProvider(string connectionString)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
        services.AddAsterDapperSqlServer(connectionString, o => o.DefaultTransport = "mem");
        return services.BuildServiceProvider();
    }

    private static DateTime EnsureUtc(DateTime dt) =>
        dt.Kind == DateTimeKind.Utc ? dt : dt.ToUniversalTime();
}

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerOutboxStoreConformanceTests(DapperSqlServerContainerFixture fixture)
    : OutboxStoreConformanceTests, IAsyncLifetime
{
    private DapperSqlServerTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null) await _sp.DisposeAsync();
        if (_db is not null) await _db.DisposeAsync();
    }

    protected override Task<IOutboxStore> CreateStoreAsync(CancellationToken cancellationToken = default)
    {
        _sp ??= DapperSqlServerConformanceHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult(_sp.GetRequiredService<IOutboxStore>());
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);

    protected override Task AdvanceDbClockAsync(TimeSpan delta, IReadOnlyCollection<Guid>? deliveryIds = null, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.AdvanceDbClockAsync(_db!.ConnectionString, delta, deliveryIds, cancellationToken);
}

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerOutboxBatchStoreConformanceTests(DapperSqlServerContainerFixture fixture)
    : OutboxBatchStoreConformanceTests, IAsyncLifetime
{
    private DapperSqlServerTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null) await _sp.DisposeAsync();
        if (_db is not null) await _db.DisposeAsync();
    }

    protected override Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(CancellationToken cancellationToken = default)
    {
        _sp ??= DapperSqlServerConformanceHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult((_sp.GetRequiredService<IOutboxStore>(), _sp.GetRequiredService<IOutboxBatchStore>()));
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerOutboxAdminConformanceTests(DapperSqlServerContainerFixture fixture)
    : OutboxAdminConformanceTests, IAsyncLifetime
{
    private DapperSqlServerTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null) await _sp.DisposeAsync();
        if (_db is not null) await _db.DisposeAsync();
    }

    protected override Task<IOutboxAdmin> CreateStoreAsync(CancellationToken cancellationToken = default)
    {
        _sp ??= DapperSqlServerConformanceHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult(_sp.GetRequiredService<IOutboxAdmin>());
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerCleanupStoreConformanceTests(DapperSqlServerContainerFixture fixture)
    : CleanupStoreConformanceTests, IAsyncLifetime
{
    private DapperSqlServerTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null) await _sp.DisposeAsync();
        if (_db is not null) await _db.DisposeAsync();
    }

    protected override Task<(IMessagingCleanupStore OutboxInboxCleanup, ISagaCleanupStore? SagaCleanup)> CreateStoreAsync(
        CancellationToken cancellationToken = default)
    {
        _sp ??= DapperSqlServerConformanceHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult<(IMessagingCleanupStore, ISagaCleanupStore?)>((
            _sp.GetRequiredService<IMessagingCleanupStore>(),
            _sp.GetService<ISagaCleanupStore>()));
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerSagaStoreConformanceTests(DapperSqlServerContainerFixture fixture)
    : SagaStoreConformanceTests, IAsyncLifetime
{
    private readonly List<AsyncServiceScope> _scopes = [];
    private readonly object _lock = new();
    private DapperSqlServerTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

    public async Task DisposeAsync()
    {
        foreach (var scope in _scopes) await scope.DisposeAsync();
        if (_sp is not null) await _sp.DisposeAsync();
        if (_db is not null) await _db.DisposeAsync();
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
                services.AddLogging();
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterDapperSqlServer(_db!.ConnectionString, o => o.DefaultTransport = "mem");
                services.AddAsterDapperSagaStore(o =>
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

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerInboxConformanceTests(DapperSqlServerContainerFixture fixture)
    : InboxConformanceTests, IAsyncLifetime
{
    private DapperSqlServerTestDatabase? _db;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

    public async Task DisposeAsync()
    {
        if (_db is not null) await _db.DisposeAsync();
    }

    protected override Task<IHost> CreateConsumeHostAsync(
        Type consumerType,
        Action<IServiceCollection>? configureServices = null,
        CancellationToken cancellationToken = default)
    {
        var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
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
                services.AddAsterDapperSqlServer(_db!.ConnectionString, o => o.DefaultTransport = "mem");
                services.AddAsterDapperInbox(o => o.Consumers.Add(consumerType));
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
        await using var conn = new SqlConnection(_db!.ConnectionString);
        await conn.OpenAsync(cancellationToken);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(*)
            FROM [messaging].[InboxMessages]
            WHERE ConsumerName = @c AND TransportName = @t AND MessageId = @m;
            """;
        cmd.Parameters.Add("@c", SqlDbType.NVarChar, 200).Value = consumerName;
        cmd.Parameters.Add("@t", SqlDbType.NVarChar, 128).Value = transportName;
        cmd.Parameters.Add("@m", SqlDbType.NVarChar, 128).Value = messageId;
        var count = await cmd.ExecuteScalarAsync(cancellationToken);
        return Convert.ToInt32(count, System.Globalization.CultureInfo.InvariantCulture);
    }
}

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerDispatcherConcurrencyConformanceTests(DapperSqlServerContainerFixture fixture)
    : DispatcherConcurrencyConformanceTests, IAsyncLifetime
{
    private DapperSqlServerTestDatabase? _db;
    private ServiceProvider? _sp;

    public async Task InitializeAsync() =>
        _db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

    public async Task DisposeAsync()
    {
        if (_sp is not null) await _sp.DisposeAsync();
        if (_db is not null) await _db.DisposeAsync();
    }

    protected override Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(CancellationToken cancellationToken = default)
    {
        _sp ??= DapperSqlServerConformanceHelper.BuildStoreProvider(_db!.ConnectionString);
        return Task.FromResult((_sp.GetRequiredService<IOutboxStore>(), _sp.GetRequiredService<IOutboxBatchStore>()));
    }

    protected override Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.SeedAsync(_db!.ConnectionString, seeds, cancellationToken);

    protected override Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default) =>
        DapperSqlServerConformanceHelper.ReadDeliveryAsync(_db!.ConnectionString, deliveryId, cancellationToken);
}
