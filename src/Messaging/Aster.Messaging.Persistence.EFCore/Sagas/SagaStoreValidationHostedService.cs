using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal sealed record SagaStoreRegistrationDescriptor(Type DbContextType, string Schema, IReadOnlyList<Type> Sagas);

internal static partial class SagaPersistenceLog
{
    [LoggerMessage(
        EventId = 3404,
        Level = LogLevel.Warning,
        Message = "EF Core saga store on DbContext '{DbContextType}' manages saga '{SagaType}' without a matching AddAsterInbox registration on the same DbContext; saga state updates will not share an inbox transaction.")]
    public static partial void SagaStoreWithoutInbox(ILogger logger, string dbContextType, string sagaType);
}

internal sealed class SagaStoreValidationHostedService : IHostedService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IEnumerable<SagaStoreRegistrationDescriptor> _sagaRegistrations;
    private readonly IEnumerable<InboxRegistrationDescriptor> _inboxRegistrations;
    private readonly ILogger<SagaStoreValidationHostedService> _logger;

    public SagaStoreValidationHostedService(
        IServiceScopeFactory scopeFactory,
        IEnumerable<SagaStoreRegistrationDescriptor> sagaRegistrations,
        IEnumerable<InboxRegistrationDescriptor> inboxRegistrations,
        ILogger<SagaStoreValidationHostedService>? logger = null)
    {
        _scopeFactory = scopeFactory;
        _sagaRegistrations = sagaRegistrations;
        _inboxRegistrations = inboxRegistrations;
        _logger = logger ?? NullLogger<SagaStoreValidationHostedService>.Instance;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        var errors = new List<string>();
        var inboxDbContextsByConsumer = new Dictionary<Type, HashSet<Type>>();

        foreach (var inboxReg in _inboxRegistrations)
        {
            foreach (var consumer in inboxReg.Consumers)
            {
                if (!inboxDbContextsByConsumer.TryGetValue(consumer, out var contexts))
                {
                    contexts = new HashSet<Type>();
                    inboxDbContextsByConsumer[consumer] = contexts;
                }

                contexts.Add(inboxReg.DbContextType);
            }
        }

        using var scope = _scopeFactory.CreateScope();
        var seenSagas = new Dictionary<Type, Type>();
        var missingInboxWarnings = new List<(string DbContextName, string SagaTypeName)>();

        foreach (var reg in _sagaRegistrations)
        {
            if (reg.Sagas.Count == 0)
            {
                errors.Add(
                    $"AddAsterSagaStore<{reg.DbContextType.Name}> requires at least one saga type in AsterSagaStoreOptions.Sagas.");
            }

            foreach (var sagaType in reg.Sagas)
            {
                if (sagaType is null)
                {
                    errors.Add(
                        $"AddAsterSagaStore<{reg.DbContextType.Name}> contains a null saga type entry.");
                    continue;
                }

                if (!seenSagas.TryAdd(sagaType, reg.DbContextType))
                {
                    errors.Add(
                        $"Saga '{sagaType.FullName}' is registered in multiple AddAsterSagaStore calls ('{seenSagas[sagaType].Name}' and '{reg.DbContextType.Name}').");
                }

                if (inboxDbContextsByConsumer.TryGetValue(sagaType, out var inboxDbContexts))
                {
                    foreach (var inboxDbContextType in inboxDbContexts)
                    {
                        if (inboxDbContextType != reg.DbContextType)
                        {
                            errors.Add(
                                $"Saga '{sagaType.FullName}' is configured with AddAsterSagaStore<{reg.DbContextType.Name}>, but its inbox is configured on a different DbContext ('{inboxDbContextType.Name}'). Saga state and inbox must share the same DbContext.");
                        }
                    }
                }
                else
                {
                    missingInboxWarnings.Add((reg.DbContextType.Name, sagaType.FullName ?? sagaType.Name));
                }
            }

            if (scope.ServiceProvider.GetService(reg.DbContextType) is not DbContext resolved)
            {
                errors.Add($"DbContext '{reg.DbContextType.Name}' configured for AddAsterSagaStore is not registered in DI.");
            }
            else
            {
                var sagaEntity = resolved.Model.FindEntityType(typeof(SagaStateEntity));
                if (sagaEntity is null)
                {
                    errors.Add(
                        $"DbContext '{reg.DbContextType.Name}' is configured for AddAsterSagaStore, but SagaStateEntity is not mapped. Call ConfigureAsterSagaEntities() in OnModelCreating.");
                }
                else if (!string.Equals(sagaEntity.GetSchema(), reg.Schema, StringComparison.Ordinal))
                {
                    errors.Add(
                        $"SagaStateEntity schema mismatch on '{reg.DbContextType.Name}': mapped schema '{sagaEntity.GetSchema()}' does not match AsterSagaStoreOptions.Schema '{reg.Schema}'.");
                }
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }

        foreach (var (dbContextName, sagaTypeName) in missingInboxWarnings)
        {
            SagaPersistenceLog.SagaStoreWithoutInbox(_logger, dbContextName, sagaTypeName);
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
