using System.Collections.Frozen;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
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
        TimeProvider? timeProvider = null,
        ILogger<DapperInboxConsumeMiddleware>? logger = null)
    {
        _serviceProvider = serviceProvider;
        _provider = provider;
        _messagingOptions = messagingOptions.Value;
        _inboxOptions = inboxOptions.Value;
        _consumers = _inboxOptions.Consumers.ToFrozenSet();
        _scopedSession = consumeSession as DapperConsumeSession
            ?? throw new InvalidOperationException("IDapperConsumeSession must be the Dapper internal session implementation.");
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger<DapperInboxConsumeMiddleware>.Instance;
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
        DapperSchemaValidation.ValidateRequiredMaxLength(context.EndpointName, DapperSchemaValidation.MaxConsumerNameLength, nameof(context.EndpointName));
        DapperSchemaValidation.ValidateRequiredMaxLength(context.TransportName, DapperSchemaValidation.MaxTransportNameLength, nameof(context.TransportName));
        DapperSchemaValidation.ValidateRequiredMaxLength(envelope.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(envelope.MessageId));
        DapperSchemaValidation.ValidateRequiredMaxLength(envelope.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(envelope.MessageType));

        var record = new InboxInsertRecord(
            context.EndpointName,
            context.TransportName,
            envelope.MessageId,
            envelope.MessageType,
            _timeProvider.GetUtcNow().UtcDateTime);

        var connection = _provider.CreateConnection(_serviceProvider, _messagingOptions, _logger);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(ct).ConfigureAwait(false);

            if (_inboxOptions.DuplicateCheck == InboxDuplicateCheck.CheckFirst)
            {
                var exists = await _provider.ExistsInboxAsync(
                    connection,
                    transaction: null,
                    _messagingOptions.Schema,
                    record.ConsumerName,
                    record.TransportName,
                    record.MessageId,
                    _messagingOptions.CommandTimeout,
                    ct).ConfigureAwait(false);

                if (exists)
                {
                    DapperLog.InboxDuplicateSkipped(_logger, record.MessageId, record.TransportName, record.ConsumerName);
                    return;
                }
            }

            var transaction = await connection.BeginTransactionAsync(ct).ConfigureAwait(false);
            await using (transaction.ConfigureAwait(false))
            {
                using var sessionScope = DapperConsumeSessionAmbient.Push(
                    new DapperConsumeSessionState(connection, transaction),
                    _scopedSession);

                try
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

                    await next().ConfigureAwait(false);

                    await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    await RollbackQuietlyAsync(transaction).ConfigureAwait(false);
                    throw;
                }
            }
        }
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
