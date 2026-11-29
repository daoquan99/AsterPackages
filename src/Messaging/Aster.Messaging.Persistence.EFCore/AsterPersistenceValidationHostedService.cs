using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal sealed record OutboxRegistrationDescriptor(Type DbContextType, string Schema);

internal sealed record InboxRegistrationDescriptor(Type DbContextType, string Schema, IReadOnlyList<Type> Consumers);

internal sealed class AsterPersistenceValidationHostedService : IHostedService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IEnumerable<OutboxRegistrationDescriptor> _outboxRegistrations;
    private readonly IEnumerable<InboxRegistrationDescriptor> _inboxRegistrations;
    private readonly IMessagingTopology? _topology;

    public AsterPersistenceValidationHostedService(
        IServiceScopeFactory scopeFactory,
        IEnumerable<OutboxRegistrationDescriptor> outboxRegistrations,
        IEnumerable<InboxRegistrationDescriptor> inboxRegistrations,
        IMessagingTopology? topology = null)
    {
        _scopeFactory = scopeFactory;
        _outboxRegistrations = outboxRegistrations;
        _inboxRegistrations = inboxRegistrations;
        _topology = topology;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        var errors = new List<string>();

        using var scope = _scopeFactory.CreateScope();

        // 1. Validate Outbox registrations: if entities are mapped, schema must match configured option.
        foreach (var reg in _outboxRegistrations)
        {
            if (scope.ServiceProvider.GetService(reg.DbContextType) is DbContext db)
            {
                var msgEntity = db.Model.FindEntityType(typeof(OutboxMessage));
                if (msgEntity is not null && !string.Equals(msgEntity.GetSchema(), reg.Schema, StringComparison.Ordinal))
                {
                    errors.Add(
                        $"OutboxMessage schema mismatch on '{reg.DbContextType.Name}': mapped schema '{msgEntity.GetSchema()}' does not match AsterOutboxOptions.Schema '{reg.Schema}'.");
                }

                var delEntity = db.Model.FindEntityType(typeof(OutboxDelivery));
                if (delEntity is not null && !string.Equals(delEntity.GetSchema(), reg.Schema, StringComparison.Ordinal))
                {
                    errors.Add(
                        $"OutboxDelivery schema mismatch on '{reg.DbContextType.Name}': mapped schema '{delEntity.GetSchema()}' does not match AsterOutboxOptions.Schema '{reg.Schema}'.");
                }
            }
        }

        // 2. Validate Inbox registrations: no duplicate consumer across AddAsterInbox calls,
        //    DbContext must map InboxMessage with matching schema, and endpoint ConsumerName <= 200 chars.
        var seenConsumers = new Dictionary<Type, Type>();
        foreach (var reg in _inboxRegistrations)
        {
            foreach (var consumer in reg.Consumers)
            {
                if (!seenConsumers.TryAdd(consumer, reg.DbContextType))
                {
                    errors.Add(
                        $"Consumer '{consumer.FullName}' is registered in multiple AddAsterInbox calls ('{seenConsumers[consumer].Name}' and '{reg.DbContextType.Name}').");
                }
            }

            if (reg.Consumers.Count > 0)
            {
                var resolved = scope.ServiceProvider.GetService(reg.DbContextType) as DbContext;
                if (resolved is null)
                {
                    errors.Add($"DbContext '{reg.DbContextType.Name}' configured for AddAsterInbox is not registered in DI.");
                }
                else
                {
                    var inboxEntity = resolved.Model.FindEntityType(typeof(InboxMessage));
                    if (inboxEntity is null)
                    {
                        errors.Add(
                            $"DbContext '{reg.DbContextType.Name}' has inbox consumers configured, but InboxMessage is not mapped. Call ConfigureAsterInboxEntities() in OnModelCreating.");
                    }
                    else if (!string.Equals(inboxEntity.GetSchema(), reg.Schema, StringComparison.Ordinal))
                    {
                        errors.Add(
                            $"InboxMessage schema mismatch on '{reg.DbContextType.Name}': mapped schema '{inboxEntity.GetSchema()}' does not match AsterInboxOptions.Schema '{reg.Schema}'.");
                    }
                }

                if (_topology is not null)
                {
                    foreach (var (endpointKey, consumerType) in _topology.EndpointConsumers)
                    {
                        if (!reg.Consumers.Contains(consumerType))
                        {
                            continue;
                        }

                        var slash = endpointKey.IndexOf('/', StringComparison.Ordinal);
                        var endpointName = slash >= 0 ? endpointKey[(slash + 1)..] : endpointKey;
                        if (endpointName.Length > PersistenceSchemaValidation.MaxConsumerNameLength)
                        {
                            errors.Add(
                                $"Endpoint name '{endpointName}' for inbox consumer '{consumerType.FullName}' exceeds maximum ConsumerName length of {PersistenceSchemaValidation.MaxConsumerNameLength} characters.");
                        }
                    }
                }
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
