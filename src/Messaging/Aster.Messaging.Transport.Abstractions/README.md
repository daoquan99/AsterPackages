# Aster.Messaging.Transport.Abstractions

Provider abstractions and capability models for ASTER Messaging transports (`IMessageTransport`, `ITransportCapabilities`, `ITransportPublisher`, `ITransportBatchPublisher`, `ITransportConsumer`, `IEndpointProvisioner`, `ITransportRedeliveryScheduler`, `IDeadLetterQueueAdmin`, and `ITransportHealthProbe`). Reference this package when building custom transport adapters or inspecting transport health/capabilities without taking a dependency on broker SDKs.

## Installation

```bash
dotnet add package Aster.Messaging.Transport.Abstractions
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

- [Messaging Runtime Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/messaging.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
