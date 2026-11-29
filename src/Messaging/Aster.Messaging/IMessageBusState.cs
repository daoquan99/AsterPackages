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
}
