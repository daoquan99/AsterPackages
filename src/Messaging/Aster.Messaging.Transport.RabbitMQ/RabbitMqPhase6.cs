using System.Collections.Concurrent;
using System.Globalization;
using System.IO;
using System.Net.Sockets;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ;

public sealed partial class RabbitMqTransport
{
    private const string RedeliveryExchange = "aster.redelivery";
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _adminGates = new(StringComparer.Ordinal);
    private int _temporaryEndpointCount;
    private int _attachedReplyConsumerCount;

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

            if (_connection is not { IsOpen: true })
            {
                return new(TransportHealthStatus.Degraded, "transport-recovering");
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
            var connection = TryGetOpenConnection() ?? throw new TransportUnavailableException("RabbitMQ transport is not connected.");
            IChannel channel;
            try
            {
                channel = await connection.CreateChannelAsync(cancellationToken: ct).ConfigureAwait(false);
            }
            catch (OperationInterruptedException ex)
            {
                throw MapAdminBrokerException(ex, connection);
            }
            catch (Exception ex) when (ex is IOException or SocketException or BrokerUnreachableException or ConnectFailureException)
            {
                if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                throw new TransportUnavailableException($"RabbitMQ transport failure ({ex.GetType().Name}).");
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
                throw new TransportUnavailableException($"RabbitMQ transport I/O failure ({ex.GetType().Name}).");
            }

            var limit = (int)Math.Min((uint)maxMessages, snapshot.MessageCount);
            var completed = 0;
            for (var i = 0; i < limit; i++)
            {
                ct.ThrowIfCancellationRequested();
                BasicGetResult? original;
                try
                {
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
                var properties = CopyBasicProperties(original.BasicProperties);
                DeadLetterMessageInfo? info = null;
                try
                {
                    if (metadata is not null)
                    {
                        info = ReadDeadLetterInfo(original.BasicProperties);
                    }
                    else if (properties.Headers is not null)
                    {
                        foreach (var key in properties.Headers.Keys.Where(IsDeadLetterHeader).ToArray()) properties.Headers.Remove(key);
                    }
                    await PublishConfirmedCopyAsync("", metadata is null ? endpointName : queue, properties, original.Body, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception)
                {
                    // RabbitMQ 4.x quorum delivery-limit defaults to 20. Never nack/requeue a DLQ message:
                    // rotate a confirmed copy instead, so repeated administrative failures do not consume that limit.
                    if (metadata is null)
                    {
                        try
                        {
                            await PublishConfirmedCopyAsync("", queue, CopyBasicProperties(original.BasicProperties), original.Body, ct).ConfigureAwait(false);
                            await channel.BasicAckAsync(original.DeliveryTag, multiple: false, ct).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception)
                        {
                            // Disposal closes the get channel, leaving the original unacknowledged. No retry loop.
                            throw new MessagingException("Dead-letter copy could not be preserved.");
                        }
                        if (completed != 0) return completed;
                        throw new MessagingException("Requeue failed (unroutable or not confirmed).");
                    }
                    throw new MessagingException("Dead-letter inspect failed (unroutable or not confirmed).");
                }
                try
                {
                    await channel.BasicAckAsync(original.DeliveryTag, multiple: false, ct).ConfigureAwait(false);
                }
                catch (OperationInterruptedException ex)
                {
                    // The confirmed copy already exists; the unacknowledged original returns to the DLQ (at-least-once, A15).
                    throw MapAdminBrokerException(ex, connection);
                }
                catch (Exception ex) when (ex is IOException or SocketException)
                {
                    if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                    throw new TransportUnavailableException($"RabbitMQ transport I/O failure ({ex.GetType().Name}).");
                }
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
        return new TransportUnavailableException("RabbitMQ channel or connection is closed.");
    }

    private static BasicProperties CopyBasicProperties(IReadOnlyBasicProperties source) => new(source)
    {
        Headers = source.Headers is null ? null : new Dictionary<string, object?>(source.Headers, StringComparer.Ordinal),
    };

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

    internal static bool IsChannelLevelRefusal(OperationInterruptedException exception, IConnection? connection) =>
        connection is { IsOpen: true } && exception.ShutdownReason is
        { Initiator: ShutdownInitiator.Peer, ReplyCode: 403 or 404 or 406 };

    private async Task PublishConfirmedCopyAsync(string exchange, string destination, BasicProperties properties, ReadOnlyMemory<byte> body, CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(_publishTimeout);
        var token = timeout.Token;
        try
        {
            for (var attempt = 0; attempt < 2; attempt++)
            {
                var connection = TryGetOpenConnection() ?? throw new TransportUnavailableException("RabbitMQ transport is not connected.");
                try
                {
                    var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true), token).ConfigureAwait(false);
                    await using var channelLifetime = channel.ConfigureAwait(false);
                    properties.DeliveryMode = DeliveryModes.Persistent;
                    await channel.BasicPublishAsync(exchange, destination, mandatory: true, properties, body, token).ConfigureAwait(false);
                    return;
                }
                catch (OperationInterruptedException ex) when (attempt == 0 && !IsStoppingOrStopped()
                    && (ex is AlreadyClosedException || IsChannelLevelRefusal(ex, connection))) { }
                catch (OperationInterruptedException ex) when (IsStoppingOrStopped())
                {
                    _ = ex;
                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (OperationInterruptedException ex) when (IsChannelLevelRefusal(ex, connection))
                {
                    throw new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                }
                catch (OperationInterruptedException)
                {
                    throw new TransportUnavailableException("RabbitMQ channel or connection is closed.");
                }
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new MessagingException("RabbitMQ publish confirm timed out.");
        }
        catch (PublishException) { throw new MessagingException("RabbitMQ message copy was unroutable or not confirmed."); }
        catch (Exception ex) when (ex is IOException or SocketException or BrokerUnreachableException or ConnectFailureException)
        {
            if (IsStoppingOrStopped()) throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            throw new TransportUnavailableException($"RabbitMQ transport failure ({ex.GetType().Name}).");
        }
    }
}
