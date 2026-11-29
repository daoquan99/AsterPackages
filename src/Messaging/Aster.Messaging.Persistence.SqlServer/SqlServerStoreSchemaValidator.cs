using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed class SqlServerStoreSchemaValidator : IHostedService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly string _storeSchema;
    private readonly IReadOnlyList<Type> _moduleDbContextTypes;

    public SqlServerStoreSchemaValidator(
        IServiceScopeFactory scopeFactory,
        string storeSchema,
        IReadOnlyList<Type> moduleDbContextTypes)
    {
        _scopeFactory = scopeFactory;
        _storeSchema = storeSchema;
        _moduleDbContextTypes = moduleDbContextTypes;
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
}
