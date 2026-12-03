using System.Data;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed class SqlServerStoreSchemaValidator : IHostedService
{
    private static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(10);

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly string _storeSchema;
    private readonly string _storeConnectionString;
    private readonly string _normalizedStoreDataSource;
    private readonly string _storeInitialCatalog;
    private readonly IReadOnlyList<Type> _moduleDbContextTypes;
    private readonly IReadOnlySet<Type> _outboxDbContextTypes;

    public SqlServerStoreSchemaValidator(
        IServiceScopeFactory scopeFactory,
        string storeSchema,
        string storeConnectionString,
        IReadOnlyList<Type> moduleDbContextTypes,
        IReadOnlySet<Type> outboxDbContextTypes)
    {
        _scopeFactory = scopeFactory;
        _storeSchema = storeSchema;
        _storeConnectionString = storeConnectionString;
        var builder = new SqlConnectionStringBuilder(storeConnectionString);
        _normalizedStoreDataSource = NormalizeDataSource(builder.DataSource);
        _storeInitialCatalog = (builder.InitialCatalog ?? string.Empty).Trim();
        _moduleDbContextTypes = moduleDbContextTypes;
        _outboxDbContextTypes = outboxDbContextTypes;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (_moduleDbContextTypes.Count == 0)
        {
            return;
        }

        var errors = new List<string>();
        using var scope = _scopeFactory.CreateScope();

        foreach (var contextType in _moduleDbContextTypes)
        {
            if (scope.ServiceProvider.GetService(contextType) is not DbContext db)
            {
                continue;
            }

            CheckEntitySchema(db, contextType, typeof(OutboxMessage), errors);
            CheckEntitySchema(db, contextType, typeof(OutboxDelivery), errors);
            CheckEntitySchema(db, contextType, typeof(InboxMessage), errors);

            if (_outboxDbContextTypes.Contains(contextType))
            {
                await CheckDatabaseTargetAsync(db, contextType, errors, cancellationToken).ConfigureAwait(false);
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private void CheckEntitySchema(DbContext db, Type contextType, Type entityType, List<string> errors)
    {
        const string storeDialectAnnotationName = "Aster:StoreDialect";
        var efEntity = db.Model.FindEntityType(entityType);
        if (efEntity is null)
        {
            return;
        }

        if (efEntity.FindAnnotation(storeDialectAnnotationName)?.Value is int rawDialect
            && rawDialect != (int)AsterStoreDialect.SqlServer)
        {
            errors.Add(
                $"Dialect mismatch for '{entityType.Name}' on '{contextType.Name}': configured with '{(AsterStoreDialect)rawDialect}' instead of '{nameof(AsterStoreDialect)}.{nameof(AsterStoreDialect.SqlServer)}'.");
        }

        if (!string.Equals(efEntity.GetSchema(), _storeSchema, StringComparison.Ordinal))
        {
            errors.Add(
                $"Schema mismatch for '{entityType.Name}' on '{contextType.Name}': mapped schema '{efEntity.GetSchema()}' does not match SQL Server outbox store schema '{_storeSchema}'.");
        }
    }

    private async Task CheckDatabaseTargetAsync(
        DbContext db,
        Type contextType,
        List<string> errors,
        CancellationToken cancellationToken)
    {
        if (!db.Database.IsRelational())
        {
            return;
        }

        var contextConnectionString = db.Database.GetConnectionString();
        if (string.IsNullOrWhiteSpace(contextConnectionString))
        {
            errors.Add(
                $"Outbox DbContext '{contextType.Name}' does not have a SQL Server connection string configured to match the SQL Server outbox store.");
            return;
        }

        SqlConnectionStringBuilder ctxBuilder;
        try
        {
            ctxBuilder = new SqlConnectionStringBuilder(contextConnectionString);
        }
        catch (Exception)
        {
            // Never expose connection string or credentials in exception messages.
            errors.Add(
                $"Outbox DbContext '{contextType.Name}' has an invalid SQL Server connection string.");
            return;
        }

        var normalizedCtxDataSource = NormalizeDataSource(ctxBuilder.DataSource);
        var ctxInitialCatalog = (ctxBuilder.InitialCatalog ?? string.Empty).Trim();

        if (string.Equals(_normalizedStoreDataSource, normalizedCtxDataSource, StringComparison.OrdinalIgnoreCase)
            && string.Equals(_storeInitialCatalog, ctxInitialCatalog, StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        // Normalized strings differ: probe both targets asynchronously (fail-closed, 10s timeout, no SQL details leaked).
        using var timeoutCts = new CancellationTokenSource(ProbeTimeout);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        (string ServerName, string DatabaseName) storeTarget;
        (string ServerName, string DatabaseName) ctxTarget;
        try
        {
            storeTarget = await ProbeDatabaseTargetAsync(_storeConnectionString, linkedCts.Token).ConfigureAwait(false);
            ctxTarget = await ProbeDatabaseTargetAsync(contextConnectionString, linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            errors.Add(
                $"ASTER Messaging could not verify that the outbox DbContext '{contextType.Name}' and the SQL Server outbox store target the same database (connection failed).");
            return;
        }

        if (!string.Equals(storeTarget.ServerName, ctxTarget.ServerName, StringComparison.OrdinalIgnoreCase)
            || !string.Equals(storeTarget.DatabaseName, ctxTarget.DatabaseName, StringComparison.OrdinalIgnoreCase))
        {
            // Never include connection string, server name, database name, or credentials in the error message.
            errors.Add(
                $"Outbox DbContext '{contextType.Name}' targets a different SQL Server DataSource or InitialCatalog than the configured SQL Server outbox store.");
        }
    }

    private static async Task<(string ServerName, string DatabaseName)> ProbeDatabaseTargetAsync(
        string connectionString,
        CancellationToken cancellationToken)
    {
        var conn = new SqlConnection(connectionString);
        await using (conn.ConfigureAwait(false))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            var cmd = conn.CreateCommand();
            await using (cmd.ConfigureAwait(false))
            {
                cmd.CommandText = "SELECT CAST(SERVERPROPERTY('ServerName') AS nvarchar(256)), DB_NAME();";
                cmd.CommandType = CommandType.Text;
                var reader = await cmd.ExecuteReaderAsync(CommandBehavior.SingleRow, cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false)
                        || reader.IsDBNull(0)
                        || reader.IsDBNull(1))
                    {
                        throw new InvalidOperationException("Database target probe returned incomplete metadata.");
                    }

                    return (reader.GetString(0), reader.GetString(1));
                }
            }
        }
    }

    internal static string NormalizeDataSource(string? dataSource)
    {
        if (string.IsNullOrWhiteSpace(dataSource))
        {
            return string.Empty;
        }

        var value = dataSource.Trim();
        if (value.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase))
        {
            value = value[4..].Trim();
        }

        string hostAndInstance;
        var portSuffix = string.Empty;
        var commaIndex = value.IndexOf(',', StringComparison.Ordinal);
        if (commaIndex >= 0)
        {
            hostAndInstance = value[..commaIndex].Trim();
            var portPart = value[(commaIndex + 1)..].Trim();
            if (!string.Equals(portPart, "1433", StringComparison.Ordinal))
            {
                portSuffix = "," + portPart;
            }
        }
        else
        {
            hostAndInstance = value;
        }

        var slashIndex = hostAndInstance.IndexOf('\\', StringComparison.Ordinal);
        var host = slashIndex >= 0 ? hostAndInstance[..slashIndex].Trim() : hostAndInstance;
        var instance = slashIndex >= 0 ? hostAndInstance[slashIndex..].Trim() : string.Empty;

        if (IsLocalAlias(host))
        {
            host = "(local)";
        }

        return host + instance + portSuffix;
    }

    private static bool IsLocalAlias(string host) =>
        string.Equals(host, ".", StringComparison.Ordinal)
        || string.Equals(host, "(local)", StringComparison.OrdinalIgnoreCase)
        || string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase)
        || string.Equals(host, "127.0.0.1", StringComparison.Ordinal)
        || string.Equals(host, "::1", StringComparison.Ordinal)
        || string.Equals(host, "[::1]", StringComparison.Ordinal);
}
