using System.Collections.Frozen;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.Dapper;

internal sealed class DapperInboxConsumeMiddleware : IConsumeMiddleware
{
    private readonly IServiceProvider _serviceProvider;
    private readonly IDapperPersistenceProvider _provider;
    private readonly AsterDapperMessagingOptions _messagingOptions;
    private readonly AsterDapperInboxOptions _inboxOptions;
    private readonly FrozenSet<Type> _consumers;
    private readonly DapperConsumeSession _scopedSession;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DapperInboxConsumeMiddleware> _logger;

    public DapperInboxConsumeMiddleware(
        IServiceProvider serviceProvider,
        IDapperPersistenceProvider provider,
        IOptions<AsterDapperMessagingOptions> messagingOptions,
        IOptions<AsterDapperInboxOptions> inboxOptions,
        IDapperConsumeSession consumeSession,
        TimeProvider timeProvider,
        ILogger<DapperInboxConsumeMiddleware> logger)
    {
        _serviceProvider = serviceProvider;
        _provider = provider;
        _messagingOptions = messagingOptions.Value;
        _inboxOptions = inboxOptions.Value;
        _consumers = _inboxOptions.Consumers.ToFrozenSet();
        _scopedSession = consumeSession as DapperConsumeSession
            ?? throw new InvalidOperationException("IDapperConsumeSession must be the Dapper internal session implementation.");
        _timeProvider = timeProvider;
        _logger = logger;
    }

    public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        if (!_consumers.Contains(context.ConsumerType))
        {
            await next().ConfigureAwait(false);
            return;
        }

        var ct = context.ConsumeContext.CancellationToken;
        ct.ThrowIfCancellationRequested();

        var envelope = context.ConsumeContext.Envelope;
        var consumerName = ResolveConsumerName(context.ConsumerType);
        var record = new InboxInsertRecord(
            consumerName,
            context.TransportName,
            envelope.MessageId,
            envelope.MessageType,
            _timeProvider.GetUtcNow().UtcDateTime);

        await using var connection = _provider.CreateConnection(_serviceProvider, _messagingOptions, _logger);
        await connection.OpenAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(ct).ConfigureAwait(false);

        using var sessionScope = DapperConsumeSessionAmbient.Push(
            new DapperConsumeSessionState(connection, transaction),
            _scopedSession);

        var nextInvoked = false;
        try
        {
            if (_inboxOptions.DuplicateCheck == InboxDuplicateCheck.CheckFirst)
            {
                var exists = await _provider.ExistsInboxAsync(
                    connection,
                    transaction,
                    _messagingOptions.Schema,
                    record.ConsumerName,
                    record.TransportName,
                    record.MessageId,
                    _messagingOptions.CommandTimeout,
                    ct).ConfigureAwait(false);

                if (exists)
                {
                    await RollbackQuietlyAsync(transaction).ConfigureAwait(false);
                    DapperLog.InboxDuplicateSkipped(_logger, record.MessageId, record.TransportName, record.ConsumerName);
                    return;
                }

                nextInvoked = true;
                await next().ConfigureAwait(false);

                var inserted = await _provider.TryInsertInboxFirstAsync(
                    connection,
                    transaction,
                    _messagingOptions.Schema,
                    record,
                    _messagingOptions.CommandTimeout,
                    ct).ConfigureAwait(false);

                if (!inserted)
                {
                    await RollbackQuietlyAsync(transaction).ConfigureAwait(false);
                    DapperLog.InboxDuplicateSkipped(_logger, record.MessageId, record.TransportName, record.ConsumerName);
                    return;
                }
            }
            else
            {
                var inserted = await _provider.TryInsertInboxFirstAsync(
                    connection,
                    transaction,
                    _messagingOptions.Schema,
                    record,
                    _messagingOptions.CommandTimeout,
                    ct).ConfigureAwait(false);

                if (!inserted)
                {
                    await RollbackQuietlyAsync(transaction).ConfigureAwait(false);
                    DapperLog.InboxDuplicateSkipped(_logger, record.MessageId, record.TransportName, record.ConsumerName);
                    return;
                }

                nextInvoked = true;
                await next().ConfigureAwait(false);
            }

            await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            _ = nextInvoked;
            await RollbackQuietlyAsync(transaction).ConfigureAwait(false);
            throw;
        }
    }

    private static string ResolveConsumerName(Type consumerType)
    {
        var name = consumerType.FullName ?? consumerType.Name;
        return name.Length <= 200 ? name : name[..200];
    }

    private static async Task RollbackQuietlyAsync(System.Data.Common.DbTransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Ignore rollback exceptions when the transaction or connection has already aborted.
        }
    }
}
