using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
using Aster.Messaging.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Enqueues outgoing messages into the transactional outbox associated with <typeparamref name="TDbContext"/>
/// without calling <see cref="DbContext.SaveChangesAsync(CancellationToken)"/>.
/// Business entities and outbox rows commit atomically when the caller saves <typeparamref name="TDbContext"/>.
/// </summary>
/// <typeparam name="TDbContext">The module <see cref="DbContext"/> type owning the transaction.</typeparam>
[SuppressMessage("Microsoft.Design", "RS0026:Do not add multiple overloads with optional parameters", Justification = "Both overloads with optional options/cancellationToken are specified in tech-design-p4-p5 §3.2 and §6.1.")]
public interface IOutboxPublisher<TDbContext>
    where TDbContext : DbContext
{
    /// <summary>
    /// Stages an <see cref="OutboxMessage"/> and one <see cref="OutboxDelivery"/> per target transport onto the
    /// scoped <typeparamref name="TDbContext"/> without saving changes.
    /// </summary>
    /// <typeparam name="TMessage">The message CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="message">The message instance to enqueue.</param>
    /// <param name="options">Optional outbox publish options, headers, metadata, target transports, and point-to-point destination.</param>
    /// <param name="cancellationToken">A token to observe before and during batch validation.</param>
    /// <returns>A completed task once the outbox entities have been added to the context change tracker.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A target transport is unknown, <see cref="OutboxPublishOptions.SendTo"/> is invalid, or envelope validation fails.</exception>
    /// <exception cref="InvalidOperationException">No target transport is configured or outbox entities are not mapped on <typeparamref name="TDbContext"/>.</exception>
    /// <exception cref="NotSupportedException">The configured serializer produces a non-JSON content type.</exception>
    Task EnqueueAsync<TMessage>(
        TMessage message,
        OutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;

    /// <summary>
    /// Stages an <see cref="OutboxMessage"/> and one <see cref="OutboxDelivery"/> per target transport onto the
    /// explicitly supplied <paramref name="dbContext"/> without saving changes.
    /// </summary>
    /// <typeparam name="TMessage">The message CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="dbContext">The target <typeparamref name="TDbContext"/> instance to stage outbox entities onto.</param>
    /// <param name="message">The message instance to enqueue.</param>
    /// <param name="options">Optional outbox publish options, headers, metadata, target transports, and point-to-point destination.</param>
    /// <param name="cancellationToken">A token to observe before and during batch validation.</param>
    /// <returns>A completed task once the outbox entities have been added to <paramref name="dbContext"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="dbContext"/> or <paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">A target transport is unknown, <see cref="OutboxPublishOptions.SendTo"/> is invalid, or envelope validation fails.</exception>
    /// <exception cref="InvalidOperationException">No target transport is configured or outbox entities are not mapped on <typeparamref name="TDbContext"/>.</exception>
    /// <exception cref="NotSupportedException">The configured serializer produces a non-JSON content type.</exception>
    Task EnqueueAsync<TMessage>(
        TDbContext dbContext,
        TMessage message,
        OutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Capability interface for batch-enqueuing outgoing messages into the transactional outbox associated with
/// <typeparamref name="TDbContext"/> without calling <see cref="DbContext.SaveChangesAsync(CancellationToken)"/>.
/// Business entities and outbox rows commit atomically when the caller saves <typeparamref name="TDbContext"/>.
/// Intra-batch delivery ordering is preserved only within a single outbox claim on stores whose claim ordering
/// breaks timestamp ties deterministically.
/// </summary>
/// <typeparam name="TDbContext">The module <see cref="DbContext"/> type owning the transaction.</typeparam>
[SuppressMessage("Microsoft.Design", "RS0026:Do not add multiple overloads with optional parameters", Justification = "Both overloads mirror IOutboxPublisher<TDbContext> with optional options/cancellationToken per ADR-036.")]
public interface IOutboxBatchPublisher<TDbContext>
    where TDbContext : DbContext
{
    /// <summary>
    /// Validates all <paramref name="messages"/> and stages an <see cref="OutboxMessage"/> and one
    /// <see cref="OutboxDelivery"/> per target transport for each message onto the scoped
    /// <typeparamref name="TDbContext"/> without saving changes.
    /// Business entities and outbox rows commit atomically when the caller saves <typeparamref name="TDbContext"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="messages">The messages to enqueue (1 to 1000).</param>
    /// <param name="options">Optional callback evaluated once per message in order to supply outbox routing, scheduling, and envelope metadata.</param>
    /// <param name="cancellationToken">A token to observe before and during batch validation.</param>
    /// <returns>A completed task once all outbox entities have been added to the context change tracker.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="messages"/> or any element in <paramref name="messages"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="messages"/> count is 0 or greater than 1000, or <see cref="OutboxPublishOptions.NotBefore"/> exceeds 365 days in the future.</exception>
    /// <exception cref="ArgumentException">A target transport is unknown, <see cref="OutboxPublishOptions.SendTo"/> is invalid, a duplicate <see cref="MessageOptions.MessageId"/> appears in the batch, or envelope validation fails.</exception>
    /// <exception cref="InvalidOperationException">No target transport is configured or outbox entities are not mapped on <typeparamref name="TDbContext"/>.</exception>
    /// <exception cref="NotSupportedException">The configured serializer produces a non-JSON content type.</exception>
    Task EnqueueBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, OutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;

    /// <summary>
    /// Validates all <paramref name="messages"/> and stages an <see cref="OutboxMessage"/> and one
    /// <see cref="OutboxDelivery"/> per target transport for each message onto the explicitly supplied
    /// <paramref name="dbContext"/> without saving changes.
    /// Business entities and outbox rows commit atomically when the caller saves <paramref name="dbContext"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="dbContext">The target <typeparamref name="TDbContext"/> instance to stage outbox entities onto.</param>
    /// <param name="messages">The messages to enqueue (1 to 1000).</param>
    /// <param name="options">Optional callback evaluated once per message in order to supply outbox routing, scheduling, and envelope metadata.</param>
    /// <param name="cancellationToken">A token to observe before and during batch validation.</param>
    /// <returns>A completed task once all outbox entities have been added to <paramref name="dbContext"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="dbContext"/>, <paramref name="messages"/>, or any element in <paramref name="messages"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="messages"/> count is 0 or greater than 1000, or <see cref="OutboxPublishOptions.NotBefore"/> exceeds 365 days in the future.</exception>
    /// <exception cref="ArgumentException">A target transport is unknown, <see cref="OutboxPublishOptions.SendTo"/> is invalid, a duplicate <see cref="MessageOptions.MessageId"/> appears in the batch, or envelope validation fails.</exception>
    /// <exception cref="InvalidOperationException">No target transport is configured or outbox entities are not mapped on <typeparamref name="TDbContext"/>.</exception>
    /// <exception cref="NotSupportedException">The configured serializer produces a non-JSON content type.</exception>
    Task EnqueueBatchAsync<TMessage>(
        TDbContext dbContext,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, OutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

internal sealed class OutboxOptionsHolder<TDbContext>
    where TDbContext : DbContext
{
    public OutboxOptionsHolder(AsterOutboxOptions options)
    {
        Options = options;
    }

    public AsterOutboxOptions Options { get; }
}

internal sealed class OutboxPublisher<TDbContext> : IOutboxPublisher<TDbContext>, IOutboxBatchPublisher<TDbContext>
    where TDbContext : DbContext
{
    internal const int MaxBatchMessages = 1000;

    private readonly IServiceProvider _serviceProvider;
    private readonly IMessageEnvelopeFactory _envelopeFactory;
    private readonly IMessagingTopology _topology;
    private readonly AsterOutboxOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly IOutboxIdGenerator? _explicitIdGenerator;
    private readonly Dictionary<string, string> _canonicalTransports;

    public OutboxPublisher(
        IServiceProvider serviceProvider,
        IMessageEnvelopeFactory envelopeFactory,
        IMessagingTopology topology,
        OutboxOptionsHolder<TDbContext> optionsHolder,
        TimeProvider? timeProvider = null,
        IOutboxIdGenerator? idGenerator = null)
    {
        _serviceProvider = serviceProvider;
        _envelopeFactory = envelopeFactory;
        _topology = topology;
        _options = optionsHolder.Options;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _explicitIdGenerator = idGenerator ?? serviceProvider.GetService<IOutboxIdGenerator>();
        _canonicalTransports = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var transport in topology.Transports)
        {
            _canonicalTransports[transport] = transport;
        }
    }

    public Task EnqueueAsync<TMessage>(
        TMessage message,
        OutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        var dbContext = _serviceProvider.GetRequiredService<TDbContext>();
        return EnqueueAsync(dbContext, message, options, cancellationToken);
    }

    public Task EnqueueAsync<TMessage>(
        TDbContext dbContext,
        TMessage message,
        OutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        EnsureOutboxMapped(dbContext);

        var nowUtc = _timeProvider.GetUtcNow();
        var idGenerator = ResolveIdGenerator(dbContext);
        var ordinal = 0;
        var outboxMessage = BuildOutboxMessage(message, options, nowUtc, isBatch: false, idGenerator, ref ordinal);
        dbContext.Add(outboxMessage);
        return Task.CompletedTask;
    }

    public Task EnqueueBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, OutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count is 0 or > MaxBatchMessages)
        {
            throw new ArgumentOutOfRangeException(
                nameof(messages),
                messages.Count,
                $"EnqueueBatchAsync accepts between 1 and {MaxBatchMessages} messages.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        var dbContext = _serviceProvider.GetRequiredService<TDbContext>();
        return EnqueueBatchAsync(dbContext, messages, options, cancellationToken);
    }

    public Task EnqueueBatchAsync<TMessage>(
        TDbContext dbContext,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, OutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count is 0 or > MaxBatchMessages)
        {
            throw new ArgumentOutOfRangeException(
                nameof(messages),
                messages.Count,
                $"EnqueueBatchAsync accepts between 1 and {MaxBatchMessages} messages.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        EnsureOutboxMapped(dbContext);

        var count = messages.Count;
        var outboxMessages = new List<OutboxMessage>(count);
        var nowUtc = _timeProvider.GetUtcNow();
        var idGenerator = ResolveIdGenerator(dbContext);
        var deliveryOrdinal = 0;
        HashSet<string>? seenMessageIds = null;

        for (var i = 0; i < count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var message = messages[i];
            if (message is null)
            {
                throw new ArgumentNullException(nameof(messages), $"Message at index {i} is null.");
            }

            var itemOptions = options?.Invoke(message);
            var outboxMessage = BuildOutboxMessage(message, itemOptions, nowUtc, isBatch: true, idGenerator, ref deliveryOrdinal);

            if (seenMessageIds is null && itemOptions?.MessageId is not null)
            {
                seenMessageIds = new HashSet<string>(count, StringComparer.Ordinal);
                for (var j = 0; j < i; j++)
                {
                    seenMessageIds.Add(outboxMessages[j].MessageId);
                }
            }

            if (seenMessageIds is not null && !seenMessageIds.Add(outboxMessage.MessageId))
            {
                throw new ArgumentException($"Duplicate MessageId '{outboxMessage.MessageId}' in batch.", nameof(messages));
            }

            outboxMessages.Add(outboxMessage);
        }

        // Stage all entities only after every item in the batch succeeds validation.
        dbContext.Set<OutboxMessage>().AddRange(outboxMessages);
        return Task.CompletedTask;
    }

    private static void EnsureOutboxMapped(TDbContext dbContext)
    {
        if (dbContext.Model.FindEntityType(typeof(OutboxMessage)) is null
            || dbContext.Model.FindEntityType(typeof(OutboxDelivery)) is null)
        {
            throw new InvalidOperationException(
                $"Outbox entity not mapped on '{typeof(TDbContext).Name}'. Call {nameof(AsterMessagingModelBuilderExtensions.ConfigureAsterOutboxEntities)}() in OnModelCreating.");
        }
    }

    /// <summary>
    /// Resolves the outbox ID generator: checks <see cref="AsterOutboxOptions.IdGeneratorOverride"/> first (test/harness
    /// override), then resolves via model dialect / EF provider name as the single source of truth (falling back to
    /// <c>_explicitIdGenerator</c> only when the provider cannot be identified).
    /// </summary>
    private IOutboxIdGenerator ResolveIdGenerator(TDbContext dbContext)
    {
        if (_options.IdGeneratorOverride is { } overrideGenerator)
        {
            return overrideGenerator;
        }

        var dialectValue = dbContext.Model
            .FindEntityType(typeof(OutboxMessage))
            ?.FindAnnotation(AsterMessagingModelBuilderExtensions.StoreDialectAnnotationName)
            ?.Value;
        if (dialectValue is int dialectInt)
        {
            return dialectInt == (int)AsterStoreDialect.SqlServer
                ? SqlServerOutboxIdGenerator.Shared
                : UuidV7EfOutboxIdGenerator.Instance;
        }

        var providerName = dbContext.Database.ProviderName;
        if (!string.IsNullOrEmpty(providerName))
        {
            if (providerName.Contains("SqlServer", StringComparison.OrdinalIgnoreCase))
            {
                return SqlServerOutboxIdGenerator.Shared;
            }

            if (providerName.Contains("Npgsql", StringComparison.OrdinalIgnoreCase))
            {
                return UuidV7EfOutboxIdGenerator.Instance;
            }
        }

        return _explicitIdGenerator ?? UuidV7EfOutboxIdGenerator.Instance;
    }

    private OutboxMessage BuildOutboxMessage<TMessage>(
        TMessage message,
        OutboxPublishOptions? options,
        DateTimeOffset nowUtc,
        bool isBatch,
        IOutboxIdGenerator idGenerator,
        ref int deliveryOrdinal)
        where TMessage : notnull
    {
        var targetTransports = ResolveAndNormalizeTransports(options);

        string? validatedSendTo = null;
        if (options?.SendTo is not null)
        {
            validatedSendTo = new EndpointAddress(options.SendTo).Name;
        }

        DateTime? scheduledNextAttemptAtUtc = null;
        if (options?.NotBefore is { } notBefore)
        {
            var notBeforeUtc = notBefore.ToUniversalTime();
            if (notBeforeUtc > nowUtc.AddDays(365))
            {
                throw new ArgumentOutOfRangeException(
                    nameof(options),
                    notBefore,
                    "OutboxPublishOptions.NotBefore cannot be more than 365 days in the future.");
            }

            if (notBeforeUtc > nowUtc)
            {
                scheduledNextAttemptAtUtc = notBeforeUtc.UtcDateTime;
            }
        }

        var envelope = _envelopeFactory.Create(message, options);

        if (!IsJsonContentType(envelope.ContentType))
        {
            throw new NotSupportedException(
                $"Outbox persistence requires a JSON content type; serializer produced '{envelope.ContentType}'.");
        }

        var destination = validatedSendTo is not null
            ? OutboxDestinations.SendPrefix + validatedSendTo
            : $"{OutboxDestinations.PublishPrefix}{envelope.MessageType}/v{envelope.SchemaVersion}";

        var payload = Encoding.UTF8.GetString(envelope.Body.Span);
        var headersJson = envelope.Headers.Count == 0
            ? "{}"
            : JsonSerializer.Serialize(envelope.Headers);

        var outboxMessageId = idGenerator.NewId(nowUtc);
        var outboxMessage = new OutboxMessage
        {
            Id = outboxMessageId,
            MessageId = envelope.MessageId,
            MessageType = envelope.MessageType,
            SchemaVersion = envelope.SchemaVersion,
            ContentType = envelope.ContentType,
            Payload = payload,
            Headers = headersJson,
            CreatedAtUtc = envelope.CreatedAtUtc.UtcDateTime,
            CorrelationId = envelope.CorrelationId,
            CausationId = envelope.CausationId,
            TraceParent = envelope.TraceParent,
            TenantId = envelope.TenantId,
            PartitionKey = envelope.PartitionKey,
        };

        foreach (var transportName in targetTransports)
        {
            var deliveryId = isBatch
                ? idGenerator.NewBatchId(nowUtc, deliveryOrdinal++)
                : idGenerator.NewId(nowUtc);

            outboxMessage.Deliveries.Add(new OutboxDelivery
            {
                Id = deliveryId,
                OutboxMessageId = outboxMessageId,
                TransportName = transportName,
                Destination = destination,
                RoutingKey = null,
                Status = OutboxDeliveryStatus.Pending,
                AttemptCount = 0,
                // Leave NextAttemptAtUtc at default(DateTime) for immediate delivery so SQL Server
                // DEFAULT SYSUTCDATETIME() populates it from the DB clock; future NotBefore overrides it.
                NextAttemptAtUtc = scheduledNextAttemptAtUtc ?? default,
            });
        }

        return outboxMessage;
    }

    private List<string> ResolveAndNormalizeTransports(OutboxPublishOptions? options)
    {
        IReadOnlyList<string> requested;
        if (options is not null && options.Transports.Count > 0)
        {
            requested = (IReadOnlyList<string>)options.Transports;
        }
        else if (!string.IsNullOrWhiteSpace(_options.DefaultTransport))
        {
            requested = [_options.DefaultTransport];
        }
        else
        {
            throw new InvalidOperationException(
                "No target transport specified for outbox enqueue. Configure AsterOutboxOptions.DefaultTransport or specify OutboxPublishOptions.Transports.");
        }

        var normalized = new List<string>(requested.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var raw in requested)
        {
            if (string.IsNullOrWhiteSpace(raw) || !_canonicalTransports.TryGetValue(raw, out var canonical))
            {
                throw new ArgumentException(
                    $"Transport '{raw}' is not registered in the messaging topology.",
                    nameof(options));
            }

            if (seen.Add(canonical))
            {
                normalized.Add(canonical);
            }
        }

        return normalized;
    }

    private static bool IsJsonContentType(string contentType)
    {
        if (string.IsNullOrWhiteSpace(contentType))
        {
            return false;
        }

        var semi = contentType.IndexOf(';', StringComparison.Ordinal);
        var mediaType = (semi >= 0 ? contentType[..semi] : contentType).Trim();
        return mediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase)
            || (mediaType.StartsWith("application/", StringComparison.OrdinalIgnoreCase)
                && mediaType.EndsWith("+json", StringComparison.OrdinalIgnoreCase));
    }
}
