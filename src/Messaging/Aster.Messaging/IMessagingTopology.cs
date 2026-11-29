using System.Collections.Frozen;
using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// Provides read-only inspection of the validated messaging transports, endpoints, and consumer bindings.
/// </summary>
public interface IMessagingTopology
{
    /// <summary>
    /// Gets the name of the default transport.
    /// </summary>
    string DefaultTransport { get; }

    /// <summary>
    /// Gets the registered transport names in registration order.
    /// </summary>
    IReadOnlyList<string> Transports { get; }

    /// <summary>
    /// Gets all configured endpoint definitions.
    /// </summary>
    IReadOnlyList<EndpointDefinition> Endpoints { get; }

    /// <summary>
    /// Gets the mapping from <c>"&lt;transport&gt;/&lt;endpoint&gt;"</c> to the bound consumer CLR type.
    /// </summary>
    IReadOnlyDictionary<string, Type> EndpointConsumers { get; }
}

internal sealed class MessagingTopology : IMessagingTopology
{
    public MessagingTopology(
        string defaultTransport,
        IReadOnlyList<string> transports,
        IReadOnlyList<EndpointDefinition> endpoints,
        IReadOnlyDictionary<string, Type> endpointConsumers)
    {
        DefaultTransport = defaultTransport;
        Transports = transports;
        Endpoints = endpoints;
        EndpointConsumers = endpointConsumers.ToFrozenDictionary(StringComparer.Ordinal);
    }

    public string DefaultTransport { get; }

    public IReadOnlyList<string> Transports { get; }

    public IReadOnlyList<EndpointDefinition> Endpoints { get; }

    public IReadOnlyDictionary<string, Type> EndpointConsumers { get; }
}
