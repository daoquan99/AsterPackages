using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// Exposes the lifecycle readiness state of the ASTER Messaging bus for background workers and infrastructure
/// such as outbox dispatchers.
/// </summary>
public interface IMessageBusState
{
    /// <summary>
    /// Gets a value indicating whether the messaging bus is currently started and accepting publish/send operations.
    /// </summary>
    bool IsStarted { get; }

    /// <summary>
    /// Returns a task that completes when the messaging bus reaches the started state.
    /// Cancels if <paramref name="cancellationToken"/> is triggered, if startup fails, or if the bus stops before starting.
    /// </summary>
    /// <param name="cancellationToken">A token to observe while waiting for the messaging bus to start.</param>
    /// <returns>A task representing the asynchronous wait for bus startup.</returns>
    Task WhenStarted(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the capabilities advertised by the specified registered transport once the messaging bus is started.
    /// </summary>
    /// <param name="transportName">The registered logical transport name (case-insensitive ordinal).</param>
    /// <returns>The <see cref="ITransportCapabilities"/> advertised by the named transport.</returns>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> is null, empty, whitespace, or not registered.</exception>
    /// <exception cref="InvalidOperationException">The messaging bus is not currently in the started state.</exception>
    ITransportCapabilities GetTransportCapabilities(string transportName);

    /// <summary>
    /// Returns the non-blocking health snapshot of the specified registered transport.
    /// </summary>
    /// <param name="transportName">The registered logical transport name (case-insensitive ordinal).</param>
    /// <returns>The current <see cref="TransportHealth"/> snapshot for the named transport.</returns>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> is null, empty, whitespace, or not registered.</exception>
    TransportHealth GetTransportHealth(string transportName) =>
        throw new NotImplementedException("Planned: w1-runtime");
}
