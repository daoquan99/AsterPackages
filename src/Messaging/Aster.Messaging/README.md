# Aster.Messaging

Core ASTER Messaging runtime providing named transport orchestration, allow-list contract validation (`IMessageContractRegistry`), endpoint topology, per-message DI scope isolation, `IConsumeMiddleware`, immediate retries and delayed redelivery, DLQ administration (`IDeadLetterAdmin`), broker request/reply (`IRequestClient<,>`), stateful sagas (`Aster.Messaging.Sagas`), and BCL telemetry (`AsterTelemetry`). Delivery is at-least-once across every transport (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging
# Add a transport adapter (for example InMemory for quick start/tests, or RabbitMQ/Kafka/Redis):
dotnet add package Aster.Messaging.Transport.InMemory
```

## Quick Start

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<InMemoryTransport>("in-memory");
    messaging.UseDefaultTransport("in-memory");
    messaging.AddMessageContract<OrderCreated>();
    messaging.AddConsumer<OrderCreatedConsumer>();
    messaging.ConfigureEndpoint<OrderCreatedConsumer>(ep =>
    {
        ep.Name = "orders.created";
        ep.ConcurrentMessageLimit = 4;
    });
});
```

## Documentation

- [Messaging Runtime Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/messaging.md)
- [Getting Started](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/getting-started.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
