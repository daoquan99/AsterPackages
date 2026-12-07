using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using Aster.Messaging.Transport;
using Aster.Messaging.Persistence;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.Dapper;

internal sealed class DapperOutboxPublisher(
    IDapperPersistenceProvider provider,
    IOptions<AsterDapperMessagingOptions> optionsAccessor,
    IMessageEnvelopeFactory envelopeFactory,
    TimeProvider timeProvider,
    ILogger<DapperOutboxPublisher> logger,
    IMessagingTopology? topology = null,
    IOutboxIdGenerator? idGenerator = null)
    : IDapperOutboxPublisher, IDapperOutboxBatchPublisher
{
    private const int MaxBatchMessages = 1_000;
    private const int MaxNotBeforeDays = 365;
    private const int MaxDestinationCacheSize = 1024;

    private readonly AsterDapperMessagingOptions _options = optionsAccessor.Value;
    private readonly IOutboxIdGenerator _idGenerator = ResolveIdGenerator(provider, idGenerator);
    private readonly ConcurrentDictionary<(string MessageType, int SchemaVersion), string> _publishDestCache = new();
    private CachedPublishDestination? _lastPublishDest;

    private sealed record CachedPublishDestination(string MessageType, int SchemaVersion, string Destination);

    /// <summary>
    /// Resolves the outbox ID generator using <see cref="IDapperPersistenceProvider.ProviderName"/> as the single
    /// source of truth (<c>"SqlServer"</c> vs <c>"PostgreSql"</c>); <paramref name="explicitGenerator"/> serves only
    /// as a fallback for custom/unrecognized providers in unit tests.
    /// </summary>
    private static IOutboxIdGenerator ResolveIdGenerator(
        IDapperPersistenceProvider provider,
        IOutboxIdGenerator? explicitGenerator)
    {
        if (string.Equals(provider.ProviderName, "SqlServer", StringComparison.OrdinalIgnoreCase))
        {
            return SqlServerOutboxIdGenerator.Shared;
        }

        if (string.Equals(provider.ProviderName, "PostgreSql", StringComparison.OrdinalIgnoreCase))
        {
            return UuidV7DapperOutboxIdGenerator.Instance;
        }

        return explicitGenerator ?? UuidV7DapperOutboxIdGenerator.Instance;
    }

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

    public Task EnqueueAsync<TMessage>(
        DbConnection connection,
        DbTransaction transaction,
        TMessage message,
        DapperOutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default) where TMessage : notnull
    {
        try
        {
            ArgumentNullException.ThrowIfNull(connection);
            ArgumentNullException.ThrowIfNull(transaction);
            ArgumentNullException.ThrowIfNull(message);
            cancellationToken.ThrowIfCancellationRequested();

            ValidateConnectionAndTransaction(connection, transaction);

            var nowOffset = timeProvider.GetUtcNow();
            if (options is null || options.Transports.Count <= 1)
            {
                var single = BuildValidatedSingleEntry(message, options, nowOffset);
                return provider.EnqueueSingleDeliveryAsync(
                    connection,
                    transaction,
                    _options.Schema,
                    single.Message,
                    single.Delivery,
                    _options.CommandTimeout,
                    cancellationToken);
            }

            var deliveryOrdinal = 0;
            var built = BuildValidatedEntry(message, options, nowOffset, isBatch: false, ref deliveryOrdinal);
            return provider.EnqueueSingleAsync(
                connection,
                transaction,
                _options.Schema,
                built.Message,
                built.Deliveries,
                _options.CommandTimeout,
                cancellationToken);
        }
        catch (OperationCanceledException oce)
        {
            var token = oce.CancellationToken.IsCancellationRequested
                ? oce.CancellationToken
                : cancellationToken;
            return token.IsCancellationRequested ? Task.FromCanceled(token) : Task.FromException(oce);
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }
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

        var nowOffset = timeProvider.GetUtcNow();
        var deliveryOrdinal = 0;
        var builtMessages = new List<OutboxMessageRecord>(messages.Count);
        var builtDeliveries = new List<OutboxDeliveryRecord>(messages.Count);
        var seenMessageIds = new HashSet<string>(StringComparer.Ordinal);

        for (var i = 0; i < messages.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var msg = messages[i];
            if (msg is null)
            {
                throw new ArgumentNullException(nameof(messages), $"Message at index {i} cannot be null.");
            }

            var itemOptions = options?.Invoke(msg);
            var entry = BuildValidatedEntry(msg, itemOptions, nowOffset, isBatch: true, ref deliveryOrdinal);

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
            if (!provider.SupportsBulkInsert(connection, transaction))
            {
                DapperLog.BulkInsertFallback(
                    logger,
                    provider.ProviderName,
                    builtDeliveries.Count,
                    "connection/transaction wrapper does not expose native provider bulk insert");
            }
            else if (AreUniformScheduling(builtDeliveries))
            {
                var usedBulk = await provider.BulkInsertBatchAsync(
                    connection,
                    transaction,
                    _options.Schema,
                    builtMessages,
                    builtDeliveries,
                    _options.CommandTimeout,
                    cancellationToken).ConfigureAwait(false);
                if (usedBulk)
                {
                    DapperLog.BulkInsertCompleted(logger, provider.ProviderName, builtMessages.Count, builtDeliveries.Count);
                }
                else
                {
                    DapperLog.BulkInsertFallback(
                        logger,
                        provider.ProviderName,
                        builtDeliveries.Count,
                        "provider bulk delivery ordering limit exceeded");
                }

                return;
            }
            else
            {
                DapperLog.BulkInsertFallback(logger, provider.ProviderName, builtDeliveries.Count, "deliveries have mixed NotBefore scheduling");
            }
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

    private (OutboxMessageRecord Message, OutboxDeliveryRecord Delivery) BuildValidatedSingleEntry<TMessage>(
        TMessage message,
        DapperOutboxPublishOptions? publishOptions,
        DateTimeOffset nowOffset) where TMessage : notnull
    {
        var (msgRecord, destination, scheduledNextAttemptAtUtc) = BuildValidatedMessageCore(message, publishOptions, nowOffset);
        var transport = ResolveSingleTransport(publishOptions);
        var deliveryId = _idGenerator.NewId(nowOffset);
        var delivery = new OutboxDeliveryRecord(
            deliveryId,
            msgRecord.Id,
            transport,
            destination,
            null,
            (byte)OutboxDeliveryStatus.Pending,
            0,
            scheduledNextAttemptAtUtc);
        return (msgRecord, delivery);
    }

    private (OutboxMessageRecord Message, string Destination, DateTime? ScheduledNextAttemptAtUtc) BuildValidatedMessageCore<TMessage>(
        TMessage message,
        DapperOutboxPublishOptions? publishOptions,
        DateTimeOffset nowOffset) where TMessage : notnull
    {
        var utcNow = nowOffset.UtcDateTime;
        DateTime? scheduledNextAttemptAtUtc = null;
        if (publishOptions?.NotBefore is { } notBefore)
        {
            var notBeforeUtc = notBefore.ToUniversalTime();
            var maxNotBefore = new DateTimeOffset(utcNow, TimeSpan.Zero).AddDays(MaxNotBeforeDays);
            if (notBeforeUtc > maxNotBefore)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(publishOptions),
                    notBefore,
                    $"NotBefore cannot exceed {MaxNotBeforeDays} days from now.");
            }

            if (notBeforeUtc.UtcDateTime > utcNow)
            {
                scheduledNextAttemptAtUtc = notBeforeUtc.UtcDateTime;
            }
        }

        string? validatedSendTo = null;
        if (publishOptions?.SendTo is { } sendTo)
        {
            if (string.IsNullOrWhiteSpace(sendTo))
            {
                throw new ArgumentException("DapperOutboxPublishOptions.SendTo cannot be empty or whitespace.", nameof(publishOptions));
            }

            validatedSendTo = new EndpointAddress(sendTo).Name;
        }

        var envelope = envelopeFactory.Create(message, publishOptions);
        if (!DapperSchemaValidation.IsJsonContentType(envelope.ContentType))
        {
            throw new NotSupportedException(
                $"Dapper outbox persistence requires a JSON content type; serializer produced '{envelope.ContentType}'.");
        }

        DapperSchemaValidation.ValidateRequiredMaxLength(envelope.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(envelope.MessageId));
        DapperSchemaValidation.ValidateRequiredMaxLength(envelope.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(envelope.MessageType));
        DapperSchemaValidation.ValidateRequiredMaxLength(envelope.ContentType, DapperSchemaValidation.MaxContentTypeLength, nameof(envelope.ContentType));
        DapperSchemaValidation.ValidateOptionalMaxLength(envelope.CorrelationId, DapperSchemaValidation.MaxCorrelationIdLength, nameof(envelope.CorrelationId));
        DapperSchemaValidation.ValidateOptionalMaxLength(envelope.CausationId, DapperSchemaValidation.MaxCausationIdLength, nameof(envelope.CausationId));
        DapperSchemaValidation.ValidateOptionalMaxLength(envelope.TraceParent, DapperSchemaValidation.MaxTraceParentLength, nameof(envelope.TraceParent));
        DapperSchemaValidation.ValidateOptionalMaxLength(envelope.TenantId, DapperSchemaValidation.MaxTenantIdLength, nameof(envelope.TenantId));
        DapperSchemaValidation.ValidateOptionalMaxLength(envelope.PartitionKey, DapperSchemaValidation.MaxPartitionKeyLength, nameof(envelope.PartitionKey));

        var destination = ResolveDestination(envelope, validatedSendTo, publishOptions);
        var messageEntityId = _idGenerator.NewId(nowOffset);
        var messageCreatedUtc = envelope.CreatedAtUtc.UtcDateTime;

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

        return (msgRecord, destination, scheduledNextAttemptAtUtc);
    }

    private (OutboxMessageRecord Message, IReadOnlyList<OutboxDeliveryRecord> Deliveries) BuildValidatedEntry<TMessage>(
        TMessage message,
        DapperOutboxPublishOptions? publishOptions,
        DateTimeOffset nowOffset,
        bool isBatch,
        ref int deliveryOrdinal) where TMessage : notnull
    {
        var (msgRecord, destination, scheduledNextAttemptAtUtc) = BuildValidatedMessageCore(message, publishOptions, nowOffset);
        var transports = ResolveTransports(publishOptions);
        var deliveries = new OutboxDeliveryRecord[transports.Count];
        for (var i = 0; i < transports.Count; i++)
        {
            var deliveryId = isBatch
                ? _idGenerator.NewBatchId(nowOffset, deliveryOrdinal++)
                : _idGenerator.NewId(nowOffset);

            deliveries[i] = new OutboxDeliveryRecord(
                deliveryId,
                msgRecord.Id,
                transports[i],
                destination,
                null,
                (byte)OutboxDeliveryStatus.Pending,
                0,
                scheduledNextAttemptAtUtc);
        }

        return (msgRecord, deliveries);
    }

    private string ResolveSingleTransport(DapperOutboxPublishOptions? publishOptions)
    {
        if (publishOptions is not null && publishOptions.Transports.Count == 1)
        {
            var raw = publishOptions.Transports[0];
            if (string.IsNullOrWhiteSpace(raw) || raw.Length > 128)
            {
                throw new ArgumentException("Transport name must be 1 to 128 non-whitespace characters.", nameof(publishOptions));
            }

            return ValidateAndNormalizeTransport(raw);
        }

        var fallback = _options.DefaultTransport ?? topology?.DefaultTransport;
        if (string.IsNullOrWhiteSpace(fallback))
        {
            throw new InvalidOperationException(
                "No target transport was specified in DapperOutboxPublishOptions.Transports, AsterDapperMessagingOptions.DefaultTransport, or IMessagingTopology.DefaultTransport.");
        }

        return ValidateAndNormalizeTransport(fallback);
    }

    private List<string> ResolveTransports(DapperOutboxPublishOptions? publishOptions)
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

                var canonical = ValidateAndNormalizeTransport(raw);
                if (seen.Add(canonical))
                {
                    list.Add(canonical);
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

        var canonicalFallback = ValidateAndNormalizeTransport(fallback);
        return [canonicalFallback];
    }

    private string ValidateAndNormalizeTransport(string transportName)
    {
        if (topology is null)
        {
            return transportName;
        }

        for (var i = 0; i < topology.Transports.Count; i++)
        {
            if (string.Equals(topology.Transports[i], transportName, StringComparison.OrdinalIgnoreCase))
            {
                return topology.Transports[i];
            }
        }

        throw new UnroutableMessageException($"Transport '{transportName}' is not registered in the messaging topology.");
    }

    private string ResolveDestination(MessageEnvelope envelope, string? validatedSendTo, DapperOutboxPublishOptions? publishOptions)
    {
        if (validatedSendTo is not null)
        {
            var destination = OutboxDestinations.SendPrefix + validatedSendTo;
            if (destination.Length > DapperSchemaValidation.MaxDestinationLength)
            {
                throw new ArgumentException($"SendTo destination exceeds maximum length of {DapperSchemaValidation.MaxDestinationLength}.", nameof(publishOptions));
            }

            return destination;
        }

        var messageType = envelope.MessageType;
        var schemaVersion = envelope.SchemaVersion;
        var last = Volatile.Read(ref _lastPublishDest);
        if (last is not null && last.SchemaVersion == schemaVersion && string.Equals(last.MessageType, messageType, StringComparison.Ordinal))
        {
            return last.Destination;
        }

        var key = (messageType, schemaVersion);
        if (_publishDestCache.TryGetValue(key, out var cached))
        {
            Volatile.Write(ref _lastPublishDest, new CachedPublishDestination(messageType, schemaVersion, cached));
            return cached;
        }

        var pubDest = $"{OutboxDestinations.PublishPrefix}{messageType}/v{schemaVersion}";
        if (pubDest.Length > DapperSchemaValidation.MaxDestinationLength)
        {
            throw new ArgumentException($"Publish destination exceeds maximum length of {DapperSchemaValidation.MaxDestinationLength}.", nameof(publishOptions));
        }

        if (_publishDestCache.Count < MaxDestinationCacheSize)
        {
            _publishDestCache.TryAdd(key, pubDest);
        }

        Volatile.Write(ref _lastPublishDest, new CachedPublishDestination(messageType, schemaVersion, pubDest));
        return pubDest;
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

        if (transaction.Connection is null)
        {
            throw new InvalidOperationException("The supplied DbTransaction is no longer attached to an open DbConnection.");
        }

        if (!ReferenceEquals(transaction.Connection, connection))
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

        var firstScheduled = deliveries[0].ScheduledNextAttemptAtUtc.HasValue;
        for (var i = 1; i < deliveries.Count; i++)
        {
            if (deliveries[i].ScheduledNextAttemptAtUtc.HasValue != firstScheduled)
            {
                return false;
            }
        }

        return true;
    }
}
