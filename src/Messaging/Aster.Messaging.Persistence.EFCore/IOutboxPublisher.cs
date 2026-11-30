using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json;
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
    /// <param name="cancellationToken">A token to observe before staging entities.</param>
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
    /// <param name="cancellationToken">A token to observe before staging entities.</param>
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

internal sealed class OutboxOptionsHolder<TDbContext>
    where TDbContext : DbContext
{
    public OutboxOptionsHolder(AsterOutboxOptions options)
    {
        Options = options;
    }

    public AsterOutboxOptions Options { get; }
}

internal sealed class OutboxPublisher<TDbContext> : IOutboxPublisher<TDbContext>
    where TDbContext : DbContext
{
    private readonly IServiceProvider _serviceProvider;
    private readonly IMessageEnvelopeFactory _envelopeFactory;
    private readonly IMessagingTopology _topology;
    private readonly AsterOutboxOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<string, string> _canonicalTransports;

    public OutboxPublisher(
        IServiceProvider serviceProvider,
        IMessageEnvelopeFactory envelopeFactory,
        IMessagingTopology topology,
        OutboxOptionsHolder<TDbContext> optionsHolder,
        TimeProvider? timeProvider = null)
    {
        _serviceProvider = serviceProvider;
        _envelopeFactory = envelopeFactory;
        _topology = topology;
        _options = optionsHolder.Options;
        _timeProvider = timeProvider ?? TimeProvider.System;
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

        if (dbContext.Model.FindEntityType(typeof(OutboxMessage)) is null
            || dbContext.Model.FindEntityType(typeof(OutboxDelivery)) is null)
        {
            throw new InvalidOperationException(
                $"Outbox entity not mapped on '{typeof(TDbContext).Name}'. Call {nameof(AsterMessagingModelBuilderExtensions.ConfigureAsterOutboxEntities)}() in OnModelCreating.");
        }

        var targetTransports = ResolveAndNormalizeTransports(options);

        string? validatedSendTo = null;
        if (options?.SendTo is not null)
        {
            validatedSendTo = new EndpointAddress(options.SendTo).Name;
        }

        DateTime? scheduledNextAttemptAtUtc = null;
        if (options?.NotBefore is { } notBefore)
        {
            var nowUtc = _timeProvider.GetUtcNow();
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

        var outboxMessageId = PersistenceSchemaValidation.NewSequentialGuid();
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
            outboxMessage.Deliveries.Add(new OutboxDelivery
            {
                Id = PersistenceSchemaValidation.NewSequentialGuid(),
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

        dbContext.Add(outboxMessage);
        return Task.CompletedTask;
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
