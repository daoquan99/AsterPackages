using System.Collections.Concurrent;
using System.Globalization;
using System.IO;
using System.Net.Sockets;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ;

public sealed partial class RabbitMqTransport
{
    private const string RedeliveryExchange = "aster.redelivery";
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _adminGates = new(StringComparer.Ordinal);
    private int _temporaryEndpointCount;
    private int _attachedReplyConsumerCount;

    internal Func<Task>? BeforeAdminGetForTesting { get; set; }
    internal Func<Task>? BeforeAdminConfirmedCopyForTesting { get; set; }
    internal Func<IChannel, Task>? BeforeAdminAckForTesting { get; set; }

    internal void ReplyConsumerAttachmentChanged(int delta) => Interlocked.Add(ref _attachedReplyConsumerCount, delta);

    TransportHealth ITransportHealthProbe.GetHealth()
    {
        lock (_gate)
        {
            if (_state is TransportState.Created or TransportState.Starting)
            {
                return new(TransportHealthStatus.Unhealthy, "transport-not-started");
            }

            if (_state == TransportState.Faulted)
            {
                return new(TransportHealthStatus.Unhealthy, "transport-faulted");
            }

            if (_state is TransportState.Stopping or TransportState.Stopped or TransportState.Disposed)
            {
                return new(TransportHealthStatus.Unhealthy, "transport-stopped");
            }

            if (_connection is not { IsOpen: true }
                || (_separateConsumerConnection && _consumerConnection is not { IsOpen: true }))
            {
                return new(TransportHealthStatus.Degraded, "transport-recovering");
            }

            if (_publishConnectionBlocked)
            {
                return new(TransportHealthStatus.Degraded, "publish-connection-blocked");
            }

            if (Volatile.Read(ref _pausedDurableConsumerCount) > 0)
            {
                return new(TransportHealthStatus.Degraded, "durable-consumer-paused");
            }

            if (Volatile.Read(ref _attachedReplyConsumerCount) < _temporaryEndpointCount)
            {
                return new(TransportHealthStatus.Degraded, "reply-endpoint-detached");
            }

            return new(TransportHealthStatus.Healthy, "healthy");
        }
    }

    private static string RetryQueueName(string endpoint, TimeSpan delay) =>
        endpoint + ".retry." + ((long)delay.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);

    private void ValidateRetryTopologyLocked(EndpointDefinition endpoint)
    {
        if (endpoint.RedeliveryIntervals.Count > 10 || (endpoint.Temporary && endpoint.RedeliveryIntervals.Count != 0))
        {
            throw new MessagingConfigurationException(["Invalid RabbitMQ redelivery intervals."]);
        }

        var previous = TimeSpan.Zero;
        foreach (var delay in endpoint.RedeliveryIntervals)
        {
            if (delay < TimeSpan.FromSeconds(1) || delay > TimeSpan.FromDays(1)
                || delay <= previous || delay.Ticks % TimeSpan.TicksPerMillisecond != 0
                || Encoding.UTF8.GetByteCount(RetryQueueName(endpoint.Name, delay)) > 255)
            {
                throw new MessagingConfigurationException(["Invalid RabbitMQ retry queue interval or name."]);
            }

            previous = delay;
        }

        var names = QueueNames(endpoint).ToHashSet(StringComparer.Ordinal);
        foreach (var record in _endpoints.Values)
        {
            if (record.Definition.Name == endpoint.Name)
            {
                if (record.Definition.Temporary != endpoint.Temporary
                    || !record.Definition.RedeliveryIntervals.SequenceEqual(endpoint.RedeliveryIntervals))
                {
                    throw new MessagingConfigurationException(["RabbitMQ endpoint was provisioned with different redelivery options."]);
                }
                continue;
            }

            if (QueueNames(record.Definition).Any(names.Contains))
            {
                throw new MessagingConfigurationException(["RabbitMQ endpoint queue names conflict."]);
            }
        }
    }

    private static IEnumerable<string> QueueNames(EndpointDefinition endpoint)
    {
        yield return endpoint.Name;
        if (!endpoint.Temporary)
        {
            yield return endpoint.Name + RabbitMqValidation.DeadLetterSuffix;
        }
        foreach (var interval in endpoint.RedeliveryIntervals)
        {
            yield return RetryQueueName(endpoint.Name, interval);
        }
    }

    private static async Task DeclareTemporaryEndpointAsync(IChannel channel, EndpointDefinition endpoint, CancellationToken ct)
    {
        await channel.QueueDeclareAsync(endpoint.Name, durable: false, exclusive: true, autoDelete: true,
            arguments: new Dictionary<string, object?> { ["x-queue-type"] = "classic" }, cancellationToken: ct).ConfigureAwait(false);
    }

    internal async Task RedeclareReplyEndpointAsync(EndpointDefinition endpoint, IChannel channel, CancellationToken ct)
    {
        if (TestHooks?.BeforeReplyEndpointRedeclare is { } before)
        {
            await before().ConfigureAwait(false);
        }

        try
        {
            await DeclareTemporaryEndpointAsync(channel, endpoint, ct).ConfigureAwait(false);
            _declaredEndpoints.TryAdd(endpoint.Name, 0);
        }
        catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.PreconditionFailed)
        {
            throw new MessagingConfigurationException(
                [$"RabbitMQ topology declaration failed with PRECONDITION_FAILED (406) for endpoint '{endpoint.Name}'. An existing queue has incompatible arguments."]);
        }
    }

    private static async Task DeclareRetryQueuesAsync(IChannel channel, EndpointDefinition endpoint, CancellationToken ct)
    {
        if (endpoint.RedeliveryIntervals.Count == 0)
        {
            return;
        }
        await channel.ExchangeDeclareAsync(RedeliveryExchange, ExchangeType.Direct, durable: true,
            autoDelete: false, cancellationToken: ct).ConfigureAwait(false);
        await channel.QueueBindAsync(endpoint.Name, RedeliveryExchange, endpoint.Name, cancellationToken: ct).ConfigureAwait(false);
        foreach (var delay in endpoint.RedeliveryIntervals)
        {
            var arguments = new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum",
                ["x-message-ttl"] = (long)delay.TotalMilliseconds,
                ["x-dead-letter-exchange"] = RedeliveryExchange,
                ["x-dead-letter-routing-key"] = endpoint.Name,
                ["x-dead-letter-strategy"] = "at-least-once",
                ["x-overflow"] = "reject-publish",
            };
            await channel.QueueDeclareAsync(RetryQueueName(endpoint.Name, delay), durable: true, exclusive: false,
                autoDelete: false, arguments: arguments, cancellationToken: ct).ConfigureAwait(false);
        }
    }

    async Task ITransportRedeliveryScheduler.ScheduleRedelivery(TransportMessage message, TimeSpan delay, int redeliveryCount, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (redeliveryCount is < 0 or > 1000)
        {
            throw new ArgumentOutOfRangeException(nameof(redeliveryCount));
        }
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            EnsureOperationalLocked();
            if (message.TransportName != _transportName || !_endpoints.TryGetValue(message.EndpointName, out var endpoint)
                || !endpoint.Definition.RedeliveryIntervals.Contains(delay))
            {
                throw new ArgumentException("Redelivery must target a provisioned endpoint interval.", nameof(message));
            }
        }
        var properties = RabbitMqEnvelopeMapper.ToBasicProperties(message.Envelope);
        properties.Headers![AsterHeaders.RedeliveryCount] = redeliveryCount.ToString(CultureInfo.InvariantCulture);
        if (message.ReplyTo is not null) properties.Headers[AsterHeaders.ReplyTo] = message.ReplyTo;
        if (message.InReplyTo is not null) properties.Headers[AsterHeaders.InReplyTo] = message.InReplyTo;
        EnterInFlightPublish();
        try
        {
            await PublishConfirmedCopyAsync("", RetryQueueName(message.EndpointName, delay), properties, message.Envelope.Body, cancellationToken).ConfigureAwait(false);
        }
        finally { ExitInFlightPublish(); }
    }

    async Task<IReadOnlyList<DeadLetterMessageInfo>> IDeadLetterQueueAdmin.Inspect(string endpointName, int maxMessages, CancellationToken cancellationToken)
    {
        var result = new List<DeadLetterMessageInfo>();
        await AdminCoreAsync(endpointName, maxMessages, result, cancellationToken).ConfigureAwait(false);
        return result;
    }

    Task<int> IDeadLetterQueueAdmin.Requeue(string endpointName, int maxMessages, CancellationToken cancellationToken) =>
        AdminCoreAsync(endpointName, maxMessages, null, cancellationToken);

    private async Task<int> AdminCoreAsync(string endpointName, int maxMessages, List<DeadLetterMessageInfo>? metadata, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(endpointName);
        if (maxMessages is < 1 or > 10000) throw new ArgumentOutOfRangeException(nameof(maxMessages));
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            EnsureOperationalLocked();
            if (!_endpoints.TryGetValue(endpointName, out var record) || record.Definition.Temporary)
                throw new ArgumentException("Unknown administrative endpoint.", nameof(endpointName));
        }
        var gate = _adminGates.GetOrAdd(endpointName, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(ct).ConfigureAwait(false);
        var entered = false;
        try
        {
            EnterInFlightPublish();
            entered = true;
            var connection = TryGetOpenConnection() ?? throw CreatePublishUnavailableException("RabbitMQ transport is not connected.");
            if (IsPublishConnectionBlocked)
            {
                throw CreatePublishBlockedException();
            }
            IChannel channel;
            try
            {
                channel = await connection.CreateChannelAsync(cancellationToken: ct).ConfigureAwait(false);
            }
            catch (OperationInterruptedException ex)
            {
                throw MapAdminBrokerException(ex, connection);
            }
            catch (ChannelAllocationException)
            {
                if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                throw CreatePublishUnavailableException("RabbitMQ channel could not be allocated.");
            }
            catch (ObjectDisposedException) when (IsStoppingOrStopped())
            {
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }
            catch (Exception ex) when (ex is IOException or SocketException or BrokerUnreachableException or ConnectFailureException)
            {
                if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                throw CreatePublishUnavailableException($"RabbitMQ transport failure ({ex.GetType().Name}).");
            }

            await using var channelLifetime = channel.ConfigureAwait(false);
            var queue = endpointName + RabbitMqValidation.DeadLetterSuffix;
            QueueDeclareOk snapshot;
            try
            {
                snapshot = await channel.QueueDeclarePassiveAsync(queue, ct).ConfigureAwait(false);
            }
            catch (OperationInterruptedException ex)
            {
                throw MapAdminBrokerException(ex, connection);
            }
            catch (Exception ex) when (ex is IOException or SocketException)
            {
                if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                throw CreatePublishUnavailableException($"RabbitMQ transport I/O failure ({ex.GetType().Name}).");
            }

            var limit = (int)Math.Min((uint)maxMessages, snapshot.MessageCount);
            var completed = 0;
            for (var i = 0; i < limit; i++)
            {
                ct.ThrowIfCancellationRequested();
                if (IsStoppingOrStopped())
                {
                    if (completed == 0) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                    break;
                }

                BasicGetResult? original;
                try
                {
                    if (BeforeAdminGetForTesting is { } beforeGet)
                    {
                        await beforeGet().ConfigureAwait(false);
                    }

                    original = await channel.BasicGetAsync(queue, autoAck: false, ct).ConfigureAwait(false);
                }
                catch (OperationInterruptedException ex)
                {
                    throw MapAdminBrokerException(ex, connection);
                }
                catch (Exception ex) when (ex is IOException or SocketException)
                {
                    if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                    throw new TransportUnavailableException($"RabbitMQ transport I/O failure ({ex.GetType().Name}).");
                }

                if (original is null) break;

                // Once a message is held unacknowledged, the copy/ack sequence finishes with CancellationToken.None,
                // bounded by PublishTimeout: caller cancellation must not close the channel mid-rotation.
                var info = metadata is not null ? ReadDeadLetterInfo(original.BasicProperties) : null;
                var properties = CopyBasicProperties(original.BasicProperties, stripDeadLetterHeaders: metadata is null);
                try
                {
                    if (BeforeAdminConfirmedCopyForTesting is { } beforeCopy)
                    {
                        await beforeCopy().ConfigureAwait(false);
                    }

                    await PublishConfirmedCopyAsync("", metadata is null ? endpointName : queue, properties, original.Body, CancellationToken.None).ConfigureAwait(false);
                }
                catch (MessagingException ex) when (ex is not TransportUnavailableException)
                {
                    if (metadata is not null)
                    {
                        // Inspect republishes to the DLQ itself: no second rotation. The get channel is closed on disposal
                        // and the broker returns the original (never BasicNack(requeue:true), §R2 N1).
                        throw new MessagingException("Dead-letter inspect failed (unroutable or not confirmed).");
                    }

                    // RabbitMQ 4.x quorum delivery-limit defaults to 20. Never nack/requeue a DLQ message (§R2 N1):
                    // rotate a confirmed copy to the DLQ tail, so repeated administrative failures do not consume that limit.
                    try
                    {
                        await PublishConfirmedCopyAsync("", queue, CopyBasicProperties(original.BasicProperties, stripDeadLetterHeaders: false),
                            original.Body, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (MessagingException rotEx) when (rotEx is not TransportUnavailableException)
                    {
                        // The get channel is closed on disposal, leaving the original unacknowledged. No retry loop.
                        throw new MessagingException("Requeue failed and the dead-letter message could not be rotated; it was left for the broker to return to the dead-letter queue.");
                    }

                    await AckAdminOriginalAsync(channel, original.DeliveryTag).ConfigureAwait(false);
                    if (completed != 0) return completed;
                    throw new MessagingException("Requeue failed (unroutable or not confirmed).");
                }

                await AckAdminOriginalAsync(channel, original.DeliveryTag).ConfigureAwait(false);
                if (info is not null) metadata!.Add(info);
                completed++;
            }
            return completed;
        }
        finally
        {
            if (entered) ExitInFlightPublish();
            gate.Release();
        }
    }

    private Exception MapAdminBrokerException(OperationInterruptedException ex, IConnection? connection)
    {
        if (IsStoppingOrStopped()) return new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
        if (IsChannelLevelRefusal(ex, connection))
            return new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
        return CreatePublishUnavailableException("RabbitMQ channel or connection is closed.");
    }

    private async Task AckAdminOriginalAsync(IChannel channel, ulong deliveryTag)
    {
        using var timeout = new CancellationTokenSource(_publishTimeout);
        try
        {
            if (BeforeAdminAckForTesting is { } beforeAck)
            {
                await beforeAck(channel).ConfigureAwait(false);
            }

            await channel.BasicAckAsync(deliveryTag, multiple: false, timeout.Token).ConfigureAwait(false);
        }
        catch (ObjectDisposedException) when (IsStoppingOrStopped())
        {
            throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
        }
        catch (Exception ex) when (ex is OperationInterruptedException or IOException or SocketException or OperationCanceledException)
        {
            // The confirmed copy already exists; the unacknowledged original returns to the DLQ when the channel closes,
            // so the message may now exist twice (at-least-once, A15).
            if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            throw CreatePublishUnavailableException(
                "A confirmed copy was published but the original dead-letter message could not be acknowledged; it may be duplicated.");
        }
    }

    /// <summary>
    /// Allow-list copy (as <see cref="RabbitMqEnvelopeMapper.CreateDeadLetterProperties"/>): never carries broker-validated
    /// or behavioural properties of the original publisher (user-id, expiration, app-id, priority, reply-to, ...).
    /// </summary>
    private static BasicProperties CopyBasicProperties(IReadOnlyBasicProperties source, bool stripDeadLetterHeaders)
    {
        Dictionary<string, object?>? headers = null;
        if (source.Headers is not null)
        {
            headers = new Dictionary<string, object?>(source.Headers.Count, StringComparer.Ordinal);
            foreach (var kvp in source.Headers)
            {
                if (!string.IsNullOrEmpty(kvp.Key) && (!stripDeadLetterHeaders || !IsDeadLetterHeader(kvp.Key)))
                {
                    headers[kvp.Key] = kvp.Value;
                }
            }
        }

        var copy = new BasicProperties
        {
            MessageId = source.MessageId,
            CorrelationId = source.CorrelationId,
            ContentType = source.ContentType,
            Type = source.Type,
            DeliveryMode = DeliveryModes.Persistent,
            Headers = headers,
        };
        if (source.IsTimestampPresent())
        {
            copy.Timestamp = source.Timestamp;
        }

        return copy;
    }

    private static bool IsDeadLetterHeader(string key) => key.StartsWith("x-", StringComparison.OrdinalIgnoreCase)
        || key.StartsWith("aster-dead-letter-", StringComparison.OrdinalIgnoreCase)
        || key.Equals(AsterHeaders.RedeliveryCount, StringComparison.OrdinalIgnoreCase)
        || key.Equals(AsterHeaders.ExceptionType, StringComparison.OrdinalIgnoreCase)
        || key.Equals(AsterHeaders.OriginalEndpoint, StringComparison.OrdinalIgnoreCase);

    private static DeadLetterMessageInfo ReadDeadLetterInfo(IReadOnlyBasicProperties properties)
    {
        string? Read(string key) => properties.Headers?.TryGetValue(key, out var value) == true
            ? value switch
            {
                string s => s,
                byte[] b => Encoding.UTF8.GetString(b),
                ReadOnlyMemory<byte> m => Encoding.UTF8.GetString(m.Span),
                _ => null,
            }
            : null;
        _ = int.TryParse(Read(RabbitMqEnvelopeMapper.HeaderSchemaVersion), NumberStyles.None, CultureInfo.InvariantCulture, out var version);
        DateTimeOffset created = default;
        if (!DateTimeOffset.TryParse(Read(RabbitMqEnvelopeMapper.HeaderCreatedAt), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out created)
            && properties.IsTimestampPresent())
        {
            var unix = properties.Timestamp.UnixTime;
            if (unix >= DateTimeOffset.MinValue.ToUnixTimeSeconds() && unix <= DateTimeOffset.MaxValue.ToUnixTimeSeconds())
            {
                created = DateTimeOffset.FromUnixTimeSeconds(unix);
            }
        }
        return new(properties.MessageId ?? "", properties.Type ?? "", version, Read(AsterHeaders.DeadLetterReason),
            Read(AsterHeaders.ExceptionType), created, properties.CorrelationId);
    }

    internal static bool IsChannelLevelRefusal(ShutdownEventArgs? reason, IConnection? connection) =>
        connection is { IsOpen: true } && reason is
        { Initiator: ShutdownInitiator.Peer, ReplyCode: 403 or 404 or 406 };

    internal static bool IsChannelLevelRefusal(OperationInterruptedException exception, IConnection? connection) =>
        IsChannelLevelRefusal(exception.ShutdownReason, connection);

    internal bool IsChannelLevelRefusalForPublish(
        ShutdownEventArgs? reason,
        IConnection? connection,
        bool basicPublishInvoked,
        string? exchangeName,
        bool isRetryAttempt0)
    {
        if (!IsChannelLevelRefusal(reason, connection))
        {
            return false;
        }

        var vhost = Volatile.Read(ref _virtualHost);
        if (!basicPublishInvoked)
        {
            // Frame never left for the broker: keep pre-dispatch retries working as before at attempt 0,
            // and on attempt >= 1 fail unavailable if the shutdown explicitly blamed another exchange.
            return isRetryAttempt0 || !IsChannelLevelRefusalForDifferentExchange(reason!, exchangeName, vhost);
        }

        return IsChannelLevelRefusalMatchingTargetExchange(reason!, exchangeName, vhost);
    }

    internal static bool IsChannelLevelRefusalMatchingTargetExchange(
        ShutdownEventArgs reason,
        string? exchangeName,
        string? virtualHost)
    {
        var replyText = reason.ReplyText;
        if (string.IsNullOrEmpty(replyText))
        {
            return false;
        }

        if (reason.ReplyCode == Constants.NotFound)
        {
            if (string.IsNullOrEmpty(exchangeName))
            {
                // Default exchange "" always exists; a 404 no-exchange shutdown cannot originate from a Send/default-exchange publish.
                return false;
            }

            return MatchesExchangeResourceTail(replyText.AsSpan(), "NOT_FOUND - no exchange '", exchangeName, virtualHost, allowRefusedSuffix: false);
        }

        if (reason.ReplyCode == Constants.AccessRefused)
        {
            return MatchesAccessRefusedExchange(replyText, exchangeName, virtualHost);
        }

        return false;
    }

    internal static bool IsChannelLevelRefusalForDifferentExchange(
        ShutdownEventArgs reason,
        string? exchangeName,
        string? virtualHost)
    {
        var replyText = reason.ReplyText;
        if (string.IsNullOrEmpty(replyText))
        {
            return false;
        }

        if (reason.ReplyCode == Constants.NotFound)
        {
            if (!replyText.StartsWith("NOT_FOUND - no exchange '", StringComparison.Ordinal))
            {
                return false;
            }

            return !IsChannelLevelRefusalMatchingTargetExchange(reason, exchangeName, virtualHost);
        }

        if (reason.ReplyCode == Constants.AccessRefused
            && (replyText.StartsWith("ACCESS_REFUSED - write access to exchange '", StringComparison.Ordinal)
                || replyText.StartsWith("ACCESS_REFUSED - access to exchange '", StringComparison.Ordinal)
                || replyText.StartsWith("ACCESS_REFUSED - cannot publish to internal exchange '", StringComparison.Ordinal)
                || (replyText.Contains("' in exchange '", StringComparison.Ordinal)
                    && (replyText.StartsWith("ACCESS_REFUSED - write access to topic '", StringComparison.Ordinal)
                        || replyText.StartsWith("ACCESS_REFUSED - access to topic '", StringComparison.Ordinal)))))
        {
            return !IsChannelLevelRefusalMatchingTargetExchange(reason, exchangeName, virtualHost);
        }

        return false;
    }

    private static bool MatchesAccessRefusedExchange(string replyText, string? exchangeName, string? virtualHost)
    {
        if (string.IsNullOrEmpty(exchangeName))
        {
            // RabbitMQ authorizes default-exchange publishes against resource name "amq.default".
            return MatchesAccessRefusedNamedExchange(replyText, "amq.default", virtualHost)
                || MatchesAccessRefusedNamedExchange(replyText, string.Empty, virtualHost);
        }

        return MatchesAccessRefusedNamedExchange(replyText, exchangeName, virtualHost);
    }

    private static bool MatchesAccessRefusedNamedExchange(string replyText, string targetExchange, string? virtualHost)
    {
        var span = replyText.AsSpan();
        if (MatchesExchangeResourceTail(span, "ACCESS_REFUSED - write access to exchange '", targetExchange, virtualHost, allowRefusedSuffix: true)
            || MatchesExchangeResourceTail(span, "ACCESS_REFUSED - access to exchange '", targetExchange, virtualHost, allowRefusedSuffix: true)
            || MatchesExchangeResourceTail(span, "ACCESS_REFUSED - cannot publish to internal exchange '", targetExchange, virtualHost, allowRefusedSuffix: false))
        {
            return true;
        }

        if (span.StartsWith("ACCESS_REFUSED - write access to topic '", StringComparison.Ordinal)
            || span.StartsWith("ACCESS_REFUSED - access to topic '", StringComparison.Ordinal))
        {
            var markerIdx = span.IndexOf("' in exchange '", StringComparison.Ordinal);
            if (markerIdx >= 0)
            {
                var afterMarker = span.Slice(markerIdx + "' in exchange '".Length);
                return MatchesExchangeResourceTail(afterMarker, ReadOnlySpan<char>.Empty, targetExchange, virtualHost, allowRefusedSuffix: true);
            }
        }

        return false;
    }

    private static bool MatchesExchangeResourceTail(
        ReadOnlySpan<char> replyText,
        ReadOnlySpan<char> prefix,
        string targetExchange,
        string? virtualHost,
        bool allowRefusedSuffix)
    {
        if (!replyText.StartsWith(prefix, StringComparison.Ordinal))
        {
            return false;
        }

        var afterPrefix = replyText.Slice(prefix.Length);
        if (!afterPrefix.StartsWith(targetExchange, StringComparison.Ordinal))
        {
            return false;
        }

        var afterExchange = afterPrefix.Slice(targetExchange.Length);
        if (afterExchange.IsEmpty || afterExchange[0] != '\'')
        {
            return false;
        }

        var tail = afterExchange.Slice(1);
        if (tail.IsEmpty)
        {
            return true;
        }

        if (allowRefusedSuffix && tail.StartsWith(" refused", StringComparison.Ordinal))
        {
            return true;
        }

        const string VhostPrefix = " in vhost '";
        if (!tail.StartsWith(VhostPrefix, StringComparison.Ordinal) || virtualHost is null)
        {
            return false;
        }

        var afterVhostPrefix = tail.Slice(VhostPrefix.Length);
        if (!afterVhostPrefix.StartsWith(virtualHost, StringComparison.Ordinal))
        {
            return false;
        }

        var afterVhost = afterVhostPrefix.Slice(virtualHost.Length);
        if (afterVhost.IsEmpty || afterVhost[0] != '\'')
        {
            return false;
        }

        var endTail = afterVhost.Slice(1);
        return endTail.IsEmpty || (allowRefusedSuffix && endTail.StartsWith(" refused", StringComparison.Ordinal));
    }

    /// <summary>
    /// Mandatory + confirmed publish on the bounded dead-letter channel pool (<see cref="DeadLetterChannelCount"/> slots)
    /// backed by the publisher/admin connection (kept separate from the consumer connection so publish flow control
    /// never blocks consumer acknowledgements). Shared by consumer dead-lettering, delayed redelivery and DLQ admin,
    /// preserving at-least-once delivery with one channel-reset retry (§2.9 #1).
    /// </summary>
    private async Task PublishConfirmedCopyAsync(string exchange, string destination, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken ct)
    {
        using var timeout = CreatePublishTimeoutCtsOrThrow("dead-letter or redelivery publish", ct, out var blockedToken, allowWhenStopping: true);

        PublisherChannelSlot[] slots;
        lock (_gate)
        {
            slots = _deadLetterSlots;
        }

        var slot = SelectIdleFirstSlot(slots, ref _nextDeadLetterSlot, "dead-letter");
        properties.DeliveryMode = DeliveryModes.Persistent;
        var token = timeout.Token;
        var permitAcquired = false;
        var enteredBrokerSection = false;
        IChannel? channel = null;

        try
        {
            if (IsDisposeRequested() && !ct.IsCancellationRequested)
            {
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }

            token.ThrowIfCancellationRequested();
            if (!slot.InFlightGate.Wait(0, CancellationToken.None))
            {
                await slot.InFlightGate.WaitAsync(token).ConfigureAwait(false);
            }

            permitAcquired = true;

            for (var attempt = 0; ; attempt++)
            {
                enteredBrokerSection = false;
                channel = null;
                ChannelSessionState? channelState = null;
                CancellationTokenSource? attemptCts = null;
                var basicPublishInvoked = false;
                var writeGateHeld = false;
                try
                {
                    token.ThrowIfCancellationRequested();
                    if (!slot.WriteGate.Wait(0, CancellationToken.None))
                    {
                        await slot.WriteGate.WaitAsync(token).ConfigureAwait(false);
                    }

                    writeGateHeld = true;

                    Task publishTask;
                    try
                    {
                        token.ThrowIfCancellationRequested();

                        using var guard = slot.Guard.Enter();
                        channel = await slot.GetOrCreateChannelLockedAsync(
                            this,
                            onBeforeBrokerCreateChannel: () => enteredBrokerSection = true,
                            cancellationToken: token).ConfigureAwait(false);
                        channelState = slot.TryAcquireChannelState(channel);
                        if (channelState is null || !channel.IsOpen || channelState.IsShutdownRequested)
                        {
                            throw new AlreadyClosedException(
                                TryGetCloseReasonSafe(channel, channelState)
                                ?? new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "RabbitMQ channel closed before dead-letter dispatch."));
                        }

                        attemptCts = CancellationTokenSource.CreateLinkedTokenSource(token, channelState.ShutdownCts.Token);
                        var attemptToken = attemptCts.Token;

                        token.ThrowIfCancellationRequested();
                        enteredBrokerSection = true;
                        basicPublishInvoked = true;
                        publishTask = channel.BasicPublishAsync(exchange, destination, mandatory: true, properties, body, attemptToken).AsTask();
                    }
                    catch (Exception ex) when (ex is not PublishException)
                    {
                        if (channel is not null && (ex is not OperationCanceledException || enteredBrokerSection || !channel.IsOpen))
                        {
                            await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                        }

                        throw;
                    }
                    finally
                    {
                        if (writeGateHeld)
                        {
                            slot.ReleaseWriteGate();
                        }
                    }

                    await publishTask.ConfigureAwait(false);
                    return;
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested
                    && !IsDisposeRequested()
                    && !blockedToken.IsCancellationRequested
                    && !timeout.IsCancellationRequested
                    && channelState is { IsShutdownRequested: true })
                {
                    var (shouldRetry, mappedEx) = await HandleChannelShutdownCancellationAsync(
                        slot,
                        channel,
                        channelState,
                        attempt,
                        isSend: true,
                        basicPublishInvoked: basicPublishInvoked,
                        exchangeName: exchange).ConfigureAwait(false);
                    if (shouldRetry)
                    {
                        continue;
                    }

                    throw mappedEx!;
                }
                catch (OperationInterruptedException ex)
                {
                    var connection = TryGetOpenConnection();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    if (IsStoppingOrStopped())
                    {
                        throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                    }

                    var refusal = IsChannelLevelRefusal(ex, connection);
                    var refusalForPublish = IsChannelLevelRefusalForPublish(
                        ex.ShutdownReason,
                        connection,
                        basicPublishInvoked,
                        exchange,
                        isRetryAttempt0: attempt == 0);
                    if (ex.ShutdownReason is { Initiator: not ShutdownInitiator.Application } && !refusal)
                    {
                        _declaredExchanges.Clear();
                    }

                    if (attempt == 0 && ((!basicPublishInvoked && ex is AlreadyClosedException) || refusalForPublish))
                    {
                        continue;
                    }

                    if (refusalForPublish)
                    {
                        throw new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                    }

                    throw CreatePublishUnavailableException("RabbitMQ channel or connection is closed.");
                }
                finally
                {
                    attemptCts?.Dispose();
                    channelState?.ReleaseRef();
                }
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested && IsDisposeRequested())
        {
            if (enteredBrokerSection)
            {
                await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
            }

            throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested && blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
        {
            if (enteredBrokerSection)
            {
                await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
            }

            throw CreatePublishBlockedException();
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            if (enteredBrokerSection)
            {
                // An abandoned confirm leaves the channel state unknown: never reuse it.
                await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
            }

            if (IsPublishConnectionBlocked)
            {
                throw CreatePublishBlockedException();
            }

            throw CreatePublishTimeoutException(recordConfirmTimeout: enteredBrokerSection);
        }
        catch (OperationCanceledException)
        {
            if (enteredBrokerSection)
            {
                await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
            }

            throw;
        }
        catch (PublishException)
        {
            throw new MessagingException("RabbitMQ message copy was unroutable or not confirmed.");
        }
        catch (ChannelAllocationException)
        {
            if (IsStoppingOrStopped())
            {
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }

            throw CreatePublishUnavailableException("RabbitMQ channel could not be allocated.");
        }
        catch (ObjectDisposedException) when (IsDisposeRequested() || IsStoppingOrStopped())
        {
            throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
        }
        catch (ObjectDisposedException ex)
        {
            if (enteredBrokerSection)
            {
                await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
            }

            _declaredExchanges.Clear();
            throw CreatePublishUnavailableException($"RabbitMQ transport channel was disposed ({ex.GetType().Name}).");
        }
        catch (Exception ex) when (ex is IOException or SocketException or BrokerUnreachableException or ConnectFailureException)
        {
            if (enteredBrokerSection)
            {
                await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
            }

            if (IsStoppingOrStopped())
            {
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }

            throw CreatePublishUnavailableException($"RabbitMQ transport failure ({ex.GetType().Name}).");
        }
        finally
        {
            if (permitAcquired)
            {
                slot.ReleaseInFlightPermit();
            }
        }
    }
}
