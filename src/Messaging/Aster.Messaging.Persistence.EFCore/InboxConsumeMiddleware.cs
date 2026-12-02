using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal sealed class InboxTestHooks
{
    public Func<Task>? BeforeCommit { get; set; }

    public Func<Task>? AfterCommit { get; set; }
}

internal sealed class InboxOptionsHolder<TDbContext>
    where TDbContext : DbContext
{
    public InboxOptionsHolder(AsterInboxOptions options)
    {
        Schema = options.Schema;
        Consumers = new HashSet<Type>(options.Consumers);
        DuplicateCheck = options.DuplicateCheck;
    }

    public string Schema { get; }

    public HashSet<Type> Consumers { get; }

    public InboxDuplicateCheck DuplicateCheck { get; }
}

internal sealed class InboxConsumeMiddleware<TDbContext> : IConsumeMiddleware
    where TDbContext : DbContext
{
    private readonly Dictionary<Type, InboxDuplicateCheck> _consumers;
    private readonly IDbUniqueViolationClassifier _uniqueViolationClassifier;
    private readonly ILogger<InboxConsumeMiddleware<TDbContext>> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly InboxTestHooks? _testHooks;

    public InboxConsumeMiddleware(
        IEnumerable<InboxOptionsHolder<TDbContext>> optionsHolders,
        IDbUniqueViolationClassifier uniqueViolationClassifier,
        ILogger<InboxConsumeMiddleware<TDbContext>>? logger = null,
        TimeProvider? timeProvider = null,
        InboxTestHooks? testHooks = null)
    {
        ArgumentNullException.ThrowIfNull(optionsHolders);
        ArgumentNullException.ThrowIfNull(uniqueViolationClassifier);

        _consumers = new Dictionary<Type, InboxDuplicateCheck>();
        foreach (var holder in optionsHolders)
        {
            foreach (var consumer in holder.Consumers)
            {
                _consumers.TryAdd(consumer, holder.DuplicateCheck);
            }
        }

        _uniqueViolationClassifier = uniqueViolationClassifier;
        _logger = logger ?? NullLogger<InboxConsumeMiddleware<TDbContext>>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _testHooks = testHooks;
    }

    internal Func<Task>? BeforeCommit { get; set; }

    internal Func<Task>? AfterCommit { get; set; }

    public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        if (!_consumers.TryGetValue(context.ConsumerType, out var duplicateCheck))
        {
            await next().ConfigureAwait(false);
            return;
        }

        var dbContext = context.Services.GetRequiredService<TDbContext>();
        var ct = context.ConsumeContext.CancellationToken;

        if (duplicateCheck == InboxDuplicateCheck.CheckFirst)
        {
            var messageId = context.ConsumeContext.Envelope.MessageId;
            var alreadyProcessed = await dbContext.Set<InboxMessage>()
                .AsNoTracking()
                .AnyAsync(
                    m => m.ConsumerName == context.EndpointName
                        && m.TransportName == context.TransportName
                        && m.MessageId == messageId,
                    ct)
                .ConfigureAwait(false);

            if (alreadyProcessed)
            {
                PersistenceLog.InboxDuplicateSuppressed(
                    _logger,
                    messageId,
                    context.ConsumeContext.Envelope.MessageType,
                    context.EndpointName,
                    context.TransportName);
                return;
            }
        }

        var strategy = dbContext.Database.CreateExecutionStrategy();
        var suppressedDuplicate = false;

        await strategy.ExecuteAsync(async () =>
        {
            // Clear any tracked state from a previous failed attempt before starting a new retryable attempt.
            dbContext.ChangeTracker.Clear();
            suppressedDuplicate = false;

            var transaction = await dbContext.Database.BeginTransactionAsync(ct).ConfigureAwait(false);
            await using (transaction.ConfigureAwait(false))
            {
                var inboxMessage = new InboxMessage
                {
                    ConsumerName = context.EndpointName,
                    TransportName = context.TransportName,
                    MessageId = context.ConsumeContext.Envelope.MessageId,
                    MessageType = context.ConsumeContext.Envelope.MessageType,
                    ProcessedAtUtc = _timeProvider.GetUtcNow().UtcDateTime,
                };

                dbContext.Add(inboxMessage);

                var trackedCount = dbContext.ChangeTracker.Entries().Count();
                if (trackedCount != 1)
                {
                    throw new InvalidOperationException(
                        $"Expected exactly one tracked InboxMessage entry before inbox insert, found {trackedCount}.");
                }

                try
                {
                    await dbContext.SaveChangesAsync(ct).ConfigureAwait(false);
                }
                catch (DbUpdateException ex) when (IsInboxDuplicate(ex))
                {
                    await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                    dbContext.ChangeTracker.Clear();
                    suppressedDuplicate = true;
                    PersistenceLog.InboxDuplicateSuppressed(
                        _logger,
                        inboxMessage.MessageId,
                        inboxMessage.MessageType,
                        inboxMessage.ConsumerName,
                        inboxMessage.TransportName);
                    return;
                }

                await next().ConfigureAwait(false);

                await dbContext.SaveChangesAsync(ct).ConfigureAwait(false);

                var beforeCommit = BeforeCommit ?? _testHooks?.BeforeCommit;
                if (beforeCommit is not null)
                {
                    await beforeCommit().ConfigureAwait(false);
                }

                // Never cancel commit mid-flight once work is ready to commit.
                await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }).ConfigureAwait(false);

        if (!suppressedDuplicate)
        {
            var afterCommit = AfterCommit ?? _testHooks?.AfterCommit;
            if (afterCommit is not null)
            {
                await afterCommit().ConfigureAwait(false);
            }
        }
    }

    private bool IsInboxDuplicate(DbUpdateException ex) =>
        ex.Entries.Count == 1
        && ex.Entries[0].Entity is InboxMessage
        && _uniqueViolationClassifier.IsUniqueViolation(ex, PersistenceSchemaValidation.InboxPrimaryKeyName);
}
