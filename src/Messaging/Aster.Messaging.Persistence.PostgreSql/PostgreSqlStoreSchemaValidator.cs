using System.Globalization;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Aster.Messaging.Persistence.PostgreSql;

internal sealed class PostgreSqlStoreSchemaValidator : IHostedService
{
    private const string NpgsqlEfProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";
    private const string StoreDialectAnnotationName = "Aster:StoreDialect";
    private static readonly TimeSpan ValidationProbeTimeout = TimeSpan.FromSeconds(10);

    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<PostgreSqlStoreSchemaValidator> _logger;
    private readonly string _storeSchema;
    private readonly string _storeConnectionString;
    private readonly bool _storeRequestedIncludeErrorDetail;
    private readonly IReadOnlyCollection<Type> _moduleDbContextTypes;
    private readonly IReadOnlySet<Type> _outboxDbContextTypes;

    public PostgreSqlStoreSchemaValidator(
        IServiceProvider serviceProvider,
        ILogger<PostgreSqlStoreSchemaValidator> logger,
        string storeSchema,
        string storeConnectionString,
        bool storeRequestedIncludeErrorDetail,
        IReadOnlyCollection<Type> moduleDbContextTypes,
        IReadOnlySet<Type> outboxDbContextTypes)
    {
        _serviceProvider = serviceProvider;
        _logger = logger;
        _storeSchema = storeSchema;
        _storeConnectionString = storeConnectionString;
        _storeRequestedIncludeErrorDetail = storeRequestedIncludeErrorDetail;
        _moduleDbContextTypes = moduleDbContextTypes;
        _outboxDbContextTypes = outboxDbContextTypes;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (_storeRequestedIncludeErrorDetail)
        {
            PostgreSqlLog.IncludeErrorDetailForcedFalse(_logger, "PostgreSqlOutboxStore");
        }

        var errors = new List<string>();
        DatabaseIdentity? storeIdentity = null;
        var hasNormalizedStore = PostgreSqlSchemaValidation.TryNormalizeTarget(
            _storeConnectionString,
            out var storeHost,
            out var storePort,
            out var storeDatabase);

        var scope = _serviceProvider.CreateAsyncScope();
        await using (scope.ConfigureAwait(false))
        {
            foreach (var contextType in _moduleDbContextTypes)
            {
                if (scope.ServiceProvider.GetService(contextType) is not DbContext db)
                {
                    if (_outboxDbContextTypes.Contains(contextType))
                    {
                        errors.Add($"Outbox DbContext '{contextType.Name}' is not registered in the service provider.");
                    }

                    continue;
                }

                CheckModelDialectAndSchema(db, contextType, errors);

                if (db.Database.IsRelational()
                    && string.Equals(db.Database.ProviderName, NpgsqlEfProviderName, StringComparison.Ordinal))
                {
                    var contextConnStr = db.Database.GetConnectionString();
                    if (!PostgreSqlSchemaValidation.IsIncludeErrorDetailExplicitlyFalse(contextConnStr))
                    {
                        PostgreSqlLog.IncludeErrorDetailForcedFalse(_logger, contextType.Name);
                    }
                }

                if (_outboxDbContextTypes.Contains(contextType))
                {
                    storeIdentity = await CheckOutboxDatabaseTargetAsync(
                        db,
                        contextType,
                        hasNormalizedStore,
                        storeHost,
                        storePort,
                        storeDatabase,
                        storeIdentity,
                        errors,
                        cancellationToken).ConfigureAwait(false);
                }
            }
        }

        if (errors.Count == 0)
        {
            await CheckMigrationsAppliedAsync(errors, cancellationToken).ConfigureAwait(false);
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private void CheckModelDialectAndSchema(DbContext db, Type contextType, List<string> errors)
    {
        var entityTypes = new[]
        {
            typeof(OutboxMessage),
            typeof(OutboxDelivery),
            typeof(InboxMessage),
            typeof(SagaStateEntity),
        };

        var dialectErrorAdded = false;
        foreach (var clrType in entityTypes)
        {
            var efEntity = db.Model.FindEntityType(clrType);
            if (efEntity is null)
            {
                continue;
            }

            if (efEntity.FindAnnotation(StoreDialectAnnotationName)?.Value is not int rawDialect
                || rawDialect != (int)AsterStoreDialect.PostgreSql)
            {
                if (!dialectErrorAdded)
                {
                    errors.Add($"DbContext '{contextType.Name}' must configure entities with AsterStoreDialect.PostgreSql.");
                    dialectErrorAdded = true;
                }

                continue;
            }

            var mappedSchema = efEntity.GetSchema();
            if (!string.Equals(mappedSchema, _storeSchema, StringComparison.Ordinal))
            {
                errors.Add(
                    $"Schema mismatch for '{clrType.Name}' on '{contextType.Name}': mapped schema '{mappedSchema}' does not match PostgreSQL store schema '{_storeSchema}'.");
            }
        }
    }

    private async Task<DatabaseIdentity?> CheckOutboxDatabaseTargetAsync(
        DbContext db,
        Type contextType,
        bool hasNormalizedStore,
        string storeHost,
        int storePort,
        string storeDatabase,
        DatabaseIdentity? cachedStoreIdentity,
        List<string> errors,
        CancellationToken cancellationToken)
    {
        if (!string.Equals(db.Database.ProviderName, NpgsqlEfProviderName, StringComparison.Ordinal))
        {
            PostgreSqlLog.DatabaseTargetMismatch(_logger, contextType.Name);
            errors.Add($"Outbox DbContext '{contextType.Name}' must use '{NpgsqlEfProviderName}' when paired with the PostgreSQL outbox store.");
            return cachedStoreIdentity;
        }

        var ctxConnectionString = db.Database.GetConnectionString();
        if (!PostgreSqlSchemaValidation.TryNormalizeTarget(ctxConnectionString ?? string.Empty, out var ctxHost, out var ctxPort, out var ctxDb))
        {
            PostgreSqlLog.DatabaseTargetMismatch(_logger, contextType.Name);
            errors.Add($"Outbox DbContext '{contextType.Name}' does not have a valid PostgreSQL connection string.");
            return cachedStoreIdentity;
        }

        if (hasNormalizedStore
            && string.Equals(storeHost, ctxHost, StringComparison.OrdinalIgnoreCase)
            && storePort == ctxPort
            && string.Equals(storeDatabase, ctxDb, StringComparison.Ordinal))
        {
            return cachedStoreIdentity;
        }

        // Static normalized target strings differ; fail closed after verifying live database identity with a 10s timeout.
        try
        {
            var ctxSafeConn = PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(
                ctxConnectionString!,
                disableEnlist: true,
                out _);

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(ValidationProbeTimeout);

            cachedStoreIdentity ??= await ProbeDatabaseIdentityAsync(_storeConnectionString, timeoutCts.Token).ConfigureAwait(false);
            var ctxIdentity = await ProbeDatabaseIdentityAsync(ctxSafeConn, timeoutCts.Token).ConfigureAwait(false);

            if (!cachedStoreIdentity.Equals(ctxIdentity))
            {
                PostgreSqlLog.DatabaseTargetMismatch(_logger, contextType.Name);
                errors.Add($"Outbox DbContext '{contextType.Name}' database target does not match the configured PostgreSQL messaging store.");
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            // Fail closed without exposing server hostnames, database names, credentials, or PostgresException.Detail.
            PostgreSqlLog.DatabaseTargetMismatch(_logger, contextType.Name);
            errors.Add($"Outbox DbContext '{contextType.Name}' database target could not be verified against the PostgreSQL messaging store.");
        }

        return cachedStoreIdentity;
    }

    private async Task CheckMigrationsAppliedAsync(List<string> errors, CancellationToken cancellationToken)
    {
        try
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(ValidationProbeTimeout);

            var migrationsAssembly = typeof(AsterPostgreSqlMessagingSchemaDbContext).Assembly.GetName().Name;
            var options = new DbContextOptionsBuilder<AsterPostgreSqlMessagingSchemaDbContext>()
                .UseNpgsql(
                    _storeConnectionString,
                    sql => sql.MigrationsHistoryTable("__EFMigrationsHistory", _storeSchema)
                        .MigrationsAssembly(migrationsAssembly))
                .Options;

            var schemaDb = new AsterPostgreSqlMessagingSchemaDbContext(options);
            await using (schemaDb.ConfigureAwait(false))
            {
                var allMigrations = schemaDb.Database.GetMigrations().ToArray();
                if (allMigrations.Length == 0)
                {
                    PostgreSqlLog.MigrationNotApplied(_logger, _storeSchema);
                    errors.Add($"PostgreSQL messaging schema in '{_storeSchema}' has no migrations defined; please run AsterPostgreSqlMessagingSchemaMigrator.");
                    return;
                }

                var lastMigration = allMigrations[^1];
                var applied = await schemaDb.Database.GetAppliedMigrationsAsync(timeoutCts.Token).ConfigureAwait(false);
                if (!applied.Contains(lastMigration, StringComparer.Ordinal))
                {
                    PostgreSqlLog.MigrationNotApplied(_logger, _storeSchema);
                    errors.Add($"PostgreSQL messaging schema in '{_storeSchema}' has pending migrations; please run AsterPostgreSqlMessagingSchemaMigrator before starting the host.");
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            PostgreSqlLog.MigrationNotApplied(_logger, _storeSchema);
            errors.Add($"Unable to verify PostgreSQL messaging schema migrations in '{_storeSchema}'; please run AsterPostgreSqlMessagingSchemaMigrator.");
        }
    }

    private static async Task<DatabaseIdentity> ProbeDatabaseIdentityAsync(string connectionString, CancellationToken cancellationToken)
    {
        var conn = new NpgsqlConnection(connectionString);
        await using (conn.ConfigureAwait(false))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            var cmd = conn.CreateCommand();
            await using (cmd.ConfigureAwait(false))
            {
                cmd.CommandText = """
                    SELECT
                        current_database(),
                        (SELECT oid::bigint FROM pg_database WHERE datname = current_database()),
                        pg_postmaster_start_time();
                    """;

                var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        throw new InvalidOperationException("PostgreSQL identity probe returned no rows.");
                    }

                    var dbName = reader.GetString(0);
                    var oid = reader.GetInt64(1);
                    var postmasterStart = reader.GetFieldValue<DateTimeOffset>(2);
                    return new DatabaseIdentity(dbName, oid, postmasterStart.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture));
                }
            }
        }
    }

    private readonly record struct DatabaseIdentity(string DatabaseName, long DatabaseOid, string PostmasterStartUnixMs);
}
