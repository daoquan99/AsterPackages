using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed class SqlServerStoreSchemaValidator : IHostedService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly string _storeSchema;
    private readonly string _storeDataSource;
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
        var builder = new SqlConnectionStringBuilder(storeConnectionString);
        _storeDataSource = (builder.DataSource ?? string.Empty).Trim();
        _storeInitialCatalog = (builder.InitialCatalog ?? string.Empty).Trim();
        _moduleDbContextTypes = moduleDbContextTypes;
        _outboxDbContextTypes = outboxDbContextTypes;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (_moduleDbContextTypes.Count == 0)
        {
            return Task.CompletedTask;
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
                CheckDatabaseTarget(db, contextType, errors);
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private void CheckEntitySchema(DbContext db, Type contextType, Type entityType, List<string> errors)
    {
        var efEntity = db.Model.FindEntityType(entityType);
        if (efEntity is not null && !string.Equals(efEntity.GetSchema(), _storeSchema, StringComparison.Ordinal))
        {
            errors.Add(
                $"Schema mismatch for '{entityType.Name}' on '{contextType.Name}': mapped schema '{efEntity.GetSchema()}' does not match SQL Server outbox store schema '{_storeSchema}'.");
        }
    }

    private void CheckDatabaseTarget(DbContext db, Type contextType, List<string> errors)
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

        var ctxDataSource = (ctxBuilder.DataSource ?? string.Empty).Trim();
        var ctxInitialCatalog = (ctxBuilder.InitialCatalog ?? string.Empty).Trim();

        if (!string.Equals(_storeDataSource, ctxDataSource, StringComparison.OrdinalIgnoreCase)
            || !string.Equals(_storeInitialCatalog, ctxInitialCatalog, StringComparison.OrdinalIgnoreCase))
        {
            // Never include connection string, server name, database name, or credentials in the error message.
            errors.Add(
                $"Outbox DbContext '{contextType.Name}' targets a different SQL Server DataSource or InitialCatalog than the configured SQL Server outbox store.");
        }
    }
}
