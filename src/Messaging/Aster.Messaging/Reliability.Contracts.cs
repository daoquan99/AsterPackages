using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// Runtime administrative facade for inspecting and requeuing dead-lettered messages on topology-registered endpoints.
/// </summary>
public interface IDeadLetterAdmin
{
    /// <summary>
    /// Returns metadata for up to <paramref name="maxMessages"/> dead-lettered messages on the specified transport and endpoint.
    /// </summary>
    /// <param name="transportName">The registered logical transport name.</param>
    /// <param name="endpointName">The provisioned endpoint name belonging to <paramref name="transportName"/>.</param>
    /// <param name="maxMessages">Maximum number of entries to return (1 to 10,000).</param>
    /// <param name="cancellationToken">A token to observe while inspecting.</param>
    /// <returns>A read-only list of safe dead-letter metadata entries without payloads.</returns>
    Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(
        string transportName,
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Requeues up to <paramref name="maxMessages"/> dead-lettered messages back to the specified endpoint.
    /// </summary>
    /// <param name="transportName">The registered logical transport name.</param>
    /// <param name="endpointName">The provisioned endpoint name belonging to <paramref name="transportName"/>.</param>
    /// <param name="maxMessages">Maximum number of messages to requeue (1 to 10,000).</param>
    /// <param name="cancellationToken">A token to observe while requeuing.</param>
    /// <returns>The number of messages successfully requeued.</returns>
    Task<int> Requeue(
        string transportName,
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Configuration options for registering a typed <see cref="IRequestClient{TRequest, TResponse}"/>.
/// </summary>
public sealed class RequestClientOptions
{
    /// <summary>
    /// Gets or sets the required destination endpoint name that handles the request.
    /// </summary>
    public string? Destination { get; set; }

    /// <summary>
    /// Gets or sets the optional registered transport name. When <see langword="null"/>, the default transport is used.
    /// </summary>
    public string? Transport { get; set; }

    /// <summary>
    /// Gets or sets the default request timeout (1 second to 5 minutes). Defaults to 30 seconds.
    /// </summary>
    public TimeSpan DefaultTimeout { get; set; } = TimeSpan.FromSeconds(30);
}

/// <summary>
/// ActivitySource and Meter names emitted by ASTER Messaging and ASTER Messaging Persistence.
/// </summary>
public static class AsterTelemetry
{
    /// <summary>
    /// The <see cref="System.Diagnostics.ActivitySource"/> and <see cref="System.Diagnostics.Metrics.Meter"/> name for ASTER Messaging runtime operations.
    /// </summary>
    public const string MessagingSourceName = "Aster.Messaging";

    /// <summary>
    /// The <see cref="System.Diagnostics.ActivitySource"/> and <see cref="System.Diagnostics.Metrics.Meter"/> name for ASTER Messaging persistence operations.
    /// </summary>
    public const string PersistenceSourceName = "Aster.Messaging.Persistence";
}

/// <summary>
/// Controls emission of ASTER Messaging distributed traces and metrics.
/// </summary>
public sealed class MessagingTelemetryOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether ASTER Messaging emits activities and metrics. Defaults to <see langword="true"/>.
    /// </summary>
    public bool Enabled { get; set; } = true;
}
