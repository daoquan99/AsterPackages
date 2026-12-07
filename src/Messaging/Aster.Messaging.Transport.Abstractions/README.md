# Aster.Messaging.Transport.Abstractions

Provider abstractions and capability models for ASTER Messaging transports (`IMessageTransport`, `ITransportCapabilities`, `ITransportPublisher`, `ITransportBatchPublisher`, `ITransportConsumer`, `IEndpointProvisioner`, `ITransportRedeliveryScheduler`, `IDeadLetterQueueAdmin`, and `ITransportHealthProbe`). Reference this package when building custom transport adapters or inspecting transport health/capabilities without taking a dependency on broker SDKs.

## Installation

```bash
dotnet add package Aster.Messaging.Transport.Abstractions --prerelease
```

## Quick Start

```csharp
using Aster.Messaging.Transport;

public static bool SupportsRequestReply(IMessageTransport transport) =>
    transport.Capabilities.TemporaryEndpoints && transport.Capabilities.PublisherConfirms;

public static TransportHealth CheckHealth(ITransportHealthProbe probe) =>
    probe.GetHealth();
```

## Documentation

- See the *Messaging Runtime Guide* article in the ASTER documentation (`docs/site/articles/messaging.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
