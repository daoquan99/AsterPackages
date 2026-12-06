using System.Data;
using System.Data.Common;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.Dapper;

internal sealed class DapperOutboxPublisher(
    IDapperPersistenceProvider provider,
    IOptions<AsterDapperMessagingOptions> optionsAccessor,
    IMessageEnvelopeFactory envelopeFactory,
    TimeProvider timeProvider,
    ILogger<DapperOutboxPublisher> logger,
    IMessagingTopology? topology = null)
    : IDapperOutboxPublisher, IDapperOutboxBatchPublisher
{
    private const int MaxBatchMessages = 1_000;
    private const int MaxNotBeforeDays = 365;
    private const int MaxDestinationLength = 512;

    private readonly AsterDapperMessagingOptions _options = optionsAccessor.Value;

    public Task EnqueueAsync<TMessage>(TMessage message) where TMessage : notnull =>
        EnqueueAsync(message, null, CancellationToken.None);

    public Task EnqueueAsync<TMessage>(TMessage message, CancellationToken cancellationToken) where TMessage : notnull =>
        EnqueueAsync(message, null, cancellationToken);

    public Task EnqueueAsync<TMessage>(
        TMessage message,
        DapperOutboxPublishOptions? options,
        CancellationToken cancellationToken) where TMessage : notnull
    {
        var session = RequireAmbientSession();
        return EnqueueAsync(session.Connection, session.Transaction, message, options, cancellationToken);
    }

    public Task EnqueueAsync<TMessage>(DbTransaction transaction, TMessage message) where TMessage : notnull =>
        EnqueueAsync(transaction, message, null, CancellationToken.None);

    public Task EnqueueAsync<TMessage>(
        DbTransaction transaction,
        TMessage message,
        CancellationToken cancellationToken) where TMessage : notnull =>
        EnqueueAsync(transaction, message, null, cancellationToken);

    public Task EnqueueAsync<TMessage>(
        DbTransaction transaction,
        TMessage message,
        DapperOutboxPublishOptions? options) where TMessage : notnull =>
        EnqueueAsync(transaction, message, options, CancellationToken.None);

    public Task EnqueueAsync<TMessage>(
        DbTransaction transaction,
        TMessage message,
        DapperOutboxPublishOptions? options,
        CancellationToken cancellationToken) where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection
            ?? throw new InvalidOperationException("The supplied DbTransaction is no longer attached to an open DbConnection.");
        return EnqueueAsync(connection, transaction, message, options, cancellationToken);
    }

    public async Task EnqueueAsync<TMessage>(
        DbConnection connection,
        DbTransaction transaction,
        TMessage message,
        DapperOutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default) where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        ValidateConnectionAndTransaction(connection, transaction);

        var utcNow = timeProvider.GetUtcNow().UtcDateTime;
        var built = BuildValidatedEntry(message, options, utcNow);

        await provider.EnqueueSingleAsync(
            connection,
            transaction,
            _options.Schema,
            built.Message,
            built.Deliveries,
            _options.CommandTimeout,
            cancellationToken).ConfigureAwait(false);
    }

    public Task EnqueueBatchAsync<TMessage>(IReadOnlyList<TMessage> messages) where TMessage : notnull =>
        EnqueueBatchAsync(messages, null, CancellationToken.None);

    public Task EnqueueBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        CancellationToken cancellationToken) where TMessage : notnull =>
        EnqueueBatchAsync(messages, null, cancellationToken);

    public Task EnqueueBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options,
        CancellationToken cancellationToken) where TMessage : notnull
    {
        var session = RequireAmbientSession();
        return EnqueueBatchAsync(session.Connection, session.Transaction, messages, options, cancellationToken);
    }

    public Task EnqueueBatchAsync<TMessage>(DbTransaction transaction, IReadOnlyList<TMessage> messages)
        where TMessage : notnull =>
        EnqueueBatchAsync(transaction, messages, null, CancellationToken.None);

    public Task EnqueueBatchAsync<TMessage>(
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        CancellationToken cancellationToken) where TMessage : notnull =>
        EnqueueBatchAsync(transaction, messages, null, cancellationToken);

    public Task EnqueueBatchAsync<TMessage>(
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options) where TMessage : notnull =>
        EnqueueBatchAsync(transaction, messages, options, CancellationToken.None);

    public Task EnqueueBatchAsync<TMessage>(
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options,
        CancellationToken cancellationToken) where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection
            ?? throw new InvalidOperationException("The supplied DbTransaction is no longer attached to an open DbConnection.");
        return EnqueueBatchAsync(connection, transaction, messages, options, cancellationToken);
    }

    public async Task EnqueueBatchAsync<TMessage>(
        DbConnection connection,
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default) where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(messages);
        cancellationToken.ThrowIfCancellationRequested();

        if (messages.Count is 0 or > MaxBatchMessages)
        {
            throw new ArgumentOutOfRangeException(
                nameof(messages),
                messages.Count,
                $"Outbox batch enqueue requires between 1 and {MaxBatchMessages} messages.");
        }

        ValidateConnectionAndTransaction(connection, transaction);

        var utcNow = timeProvider.GetUtcNow().UtcDateTime;
        var builtMessages = new List<OutboxMessageRecord>(messages.Count);
        var builtDeliveries = new List<OutboxDeliveryRecord>(messages.Count);
        var seenMessageIds = new HashSet<string>(StringComparer.Ordinal);

        for (var i = 0; i < messages.Count; i++)
        {
            var msg = messages[i];
            if (msg is null)
            {
                throw new ArgumentException($"Message at index {i} cannot be null.", nameof(messages));
            }

            var itemOptions = options?.Invoke(msg);
            var entry = BuildValidatedEntry(msg, itemOptions, utcNow);

            if (!seenMessageIds.Add(entry.Message.MessageId))
            {
                throw new ArgumentException(
                    $"Duplicate MessageId '{entry.Message.MessageId}' at batch index {i}. All messages in a batch must have distinct identifiers.",
                    nameof(messages));
            }

            builtMessages.Add(entry.Message);
            builtDeliveries.AddRange(entry.Deliveries);
        }

        if (builtDeliveries.Count >= _options.BulkInsertThreshold)
        {
            if (AreUniformScheduling(builtDeliveries))
            {
                await provider.BulkInsertBatchAsync(
                    connection,
                    transaction,
                    _options.Schema,
                    builtMessages,
                    builtDeliveries,
                    _options.CommandTimeout,
                    cancellationToken).ConfigureAwait(false);
                DapperLog.BulkInsertCompleted(logger, provider.ProviderName, builtMessages.Count, builtDeliveries.Count);
                return;
            }

            DapperLog.BulkInsertFallback(logger, provider.ProviderName, builtDeliveries.Count, "deliveries have mixed NotBefore scheduling");
        }

        await provider.EnqueueBatchMultiRowAsync(
            connection,
            transaction,
            _options.Schema,
            builtMessages,
            builtDeliveries,
            _options.CommandTimeout,
            cancellationToken).ConfigureAwait(false);
    }

    private (OutboxMessageRecord Message, IReadOnlyList<OutboxDeliveryRecord> Deliveries) BuildValidatedEntry<TMessage>(
        TMessage message,
        DapperOutboxPublishOptions? publishOptions,
        DateTime utcNow) where TMessage : notnull
    {
        var maxNotBefore = new DateTimeOffset(utcNow, TimeSpan.Zero).AddDays(MaxNotBeforeDays);
        if (publishOptions?.NotBefore is { } notBefore && notBefore > maxNotBefore)
        {
            throw new ArgumentOutOfRangeException(
                nameof(publishOptions),
                notBefore,
                $"NotBefore cannot exceed {MaxNotBeforeDays} days from now.");
        }

        var envelope = envelopeFactory.Create(message, publishOptions);
        var transports = ResolveTransports(publishOptions);
        var (destination, routingKey) = ResolveDestination(envelope, publishOptions);

        var messageEntityId = DapperGuidGenerator.NewSequentialId(timeProvider);
        var messageCreatedUtc = envelope.CreatedAtUtc.UtcDateTime;
        var nextAttemptUtc = publishOptions?.NotBefore?.UtcDateTime ?? utcNow;
        if (nextAttemptUtc < utcNow)
        {
            nextAttemptUtc = utcNow;
        }

        var msgRecord = new OutboxMessageRecord(
            messageEntityId,
            envelope.MessageId,
            envelope.MessageType,
            envelope.SchemaVersion,
            envelope.ContentType,
            messageCreatedUtc,
            envelope.CorrelationId,
            envelope.CausationId,
            envelope.TraceParent,
            envelope.TenantId,
            envelope.PartitionKey,
            DapperEnvelopeMapper.SerializeHeaders(envelope.Headers),
            DapperEnvelopeMapper.EncodePayload(envelope.Body));

        var deliveries = new OutboxDeliveryRecord[transports.Count];
        for (var i = 0; i < transports.Count; i++)
        {
            deliveries[i] = new OutboxDeliveryRecord(
                DapperGuidGenerator.NewSequentialId(timeProvider),
                messageEntityId,
                transports[i],
                destination,
                routingKey,
                (byte)OutboxDeliveryStatus.Pending,
                0,
                nextAttemptUtc,
                utcNow,
                publishOptions?.NotBefore);
        }

        return (msgRecord, deliveries);
    }

    private IReadOnlyList<string> ResolveTransports(DapperOutboxPublishOptions? publishOptions)
    {
        if (publishOptions is not null && publishOptions.Transports.Count > 0)
        {
            var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var list = new List<string>(publishOptions.Transports.Count);
            foreach (var raw in publishOptions.Transports)
            {
                if (string.IsNullOrWhiteSpace(raw) || raw.Length > 128)
                {
                    throw new ArgumentException("Transport name must be 1 to 128 non-whitespace characters.", nameof(publishOptions));
                }

                ValidateKnownTransport(raw);
                if (seen.Add(raw))
                {
                    list.Add(raw);
                }
            }

            if (publishOptions.SendTo is not null && list.Count > 1)
            {
                throw new ArgumentException("Point-to-point SendTo cannot target more than one transport.", nameof(publishOptions));
            }

            return list;
        }

        var fallback = _options.DefaultTransport ?? topology?.DefaultTransport;
        if (string.IsNullOrWhiteSpace(fallback))
        {
            throw new InvalidOperationException(
                "No target transport was specified in DapperOutboxPublishOptions.Transports, AsterDapperMessagingOptions.DefaultTransport, or IMessagingTopology.DefaultTransport.");
        }

        ValidateKnownTransport(fallback);
        return [fallback];
    }

    private void ValidateKnownTransport(string transportName)
    {
        if (topology is null)
        {
            return;
        }

        for (var i = 0; i < topology.Transports.Count; i++)
        {
            if (string.Equals(topology.Transports[i], transportName, StringComparison.OrdinalIgnoreCase))
            {
                return;
            }
        }

        throw new UnroutableMessageException($"Transport '{transportName}' is not registered in the messaging topology.");
    }

    private static (string Destination, string? RoutingKey) ResolveDestination(MessageEnvelope envelope, DapperOutboxPublishOptions? publishOptions)
    {
        if (publishOptions?.SendTo is { } sendTo)
        {
            if (string.IsNullOrWhiteSpace(sendTo))
            {
                throw new ArgumentException("DapperOutboxPublishOptions.SendTo cannot be empty or whitespace.", nameof(publishOptions));
            }

            var destination = OutboxDestinations.SendPrefix + sendTo;
            if (destination.Length > MaxDestinationLength)
            {
                throw new ArgumentException($"SendTo destination exceeds maximum length of {MaxDestinationLength}.", nameof(publishOptions));
            }

            return (destination, null);
        }

        var pubDest = OutboxDestinations.PublishPrefix + envelope.MessageType;
        if (pubDest.Length > MaxDestinationLength)
        {
            throw new ArgumentException($"Publish destination exceeds maximum length of {MaxDestinationLength}.", nameof(publishOptions));
        }

        return (pubDest, envelope.PartitionKey);
    }

    private static DapperConsumeSessionState RequireAmbientSession()
    {
        return DapperConsumeSessionAmbient.Current
            ?? throw new InvalidOperationException(
                "No active Dapper consume session exists in this scope. Supply a DbTransaction/DbConnection explicitly or invoke inside a registered inbox consumer.");
    }

    private static void ValidateConnectionAndTransaction(DbConnection connection, DbTransaction transaction)
    {
        if (connection.State != ConnectionState.Open)
        {
            throw new InvalidOperationException("The supplied DbConnection must be open before enqueuing to the outbox.");
        }

        if (transaction.Connection is not null && !ReferenceEquals(transaction.Connection, connection))
        {
            throw new ArgumentException("The supplied DbTransaction does not belong to the supplied DbConnection.", nameof(transaction));
        }
    }

    private static bool AreUniformScheduling(List<OutboxDeliveryRecord> deliveries)
    {
        if (deliveries.Count <= 1)
        {
            return true;
        }

        var first = deliveries[0].NotBefore;
        for (var i = 1; i < deliveries.Count; i++)
        {
            if (deliveries[i].NotBefore != first)
            {
                return false;
            }
        }

        return true;
    }
}
