using System.Collections.Concurrent;
using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// Runtime facade over transport <see cref="IDeadLetterQueueAdmin"/> implementations (tech-design-p6-p9 §2.5).
/// Only endpoints of the configured topology on a started transport are reachable; arbitrary queue names are rejected.
/// At most one administrative operation runs per endpoint at a time within the process.
/// </summary>
internal sealed class DeadLetterAdmin : IDeadLetterAdmin
{
    private const int MinMessages = 1;
    private const int MaxMessages = 10_000;

    private readonly MessagingRuntime _runtime;
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _endpointLocks = new(StringComparer.Ordinal);

    public DeadLetterAdmin(MessagingRuntime runtime)
    {
        _runtime = runtime;
    }

    public async Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(
        string transportName,
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default)
    {
        var (admin, key) = Resolve(transportName, endpointName, maxMessages);
        var gate = _endpointLocks.GetOrAdd(key, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var result = await admin.Inspect(endpointName, maxMessages, cancellationToken).ConfigureAwait(false);
            return result is null ? [] : result.ToArray();
        }
        finally
        {
            gate.Release();
        }
    }

    public async Task<int> Requeue(
        string transportName,
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default)
    {
        var (admin, key) = Resolve(transportName, endpointName, maxMessages);
        var gate = _endpointLocks.GetOrAdd(key, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await admin.Requeue(endpointName, maxMessages, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            gate.Release();
        }
    }

    private (IDeadLetterQueueAdmin Admin, string Key) Resolve(string transportName, string endpointName, int maxMessages)
    {
        if (maxMessages is < MinMessages or > MaxMessages)
        {
            throw new ArgumentOutOfRangeException(nameof(maxMessages), maxMessages, $"maxMessages must be between {MinMessages} and {MaxMessages}.");
        }

        if (string.IsNullOrWhiteSpace(endpointName))
        {
            throw new ArgumentException("Endpoint name cannot be null, empty, or whitespace.", nameof(endpointName));
        }

        // Throws ArgumentException for unknown transports and InvalidOperationException when the bus is not started.
        var (canonical, transport) = _runtime.GetStartedTransportForAdmin(transportName);

        var belongsToTopology = false;
        foreach (var endpoint in _runtime.Topology.Endpoints)
        {
            if (!endpoint.Temporary
                && string.Equals(endpoint.TransportName, canonical, StringComparison.Ordinal)
                && string.Equals(endpoint.Name, endpointName, StringComparison.Ordinal))
            {
                belongsToTopology = true;
                break;
            }
        }

        if (!belongsToTopology)
        {
            throw new ArgumentException(
                $"Endpoint '{endpointName}' is not a configured endpoint of transport '{canonical}'.",
                nameof(endpointName));
        }

        if (transport is not IDeadLetterQueueAdmin admin)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Transport '{canonical}' does not support dead-letter administration.");
        }

        return (admin, canonical + "/" + endpointName);
    }
}
