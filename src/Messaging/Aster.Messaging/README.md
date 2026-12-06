# Aster.Messaging

Core ASTER Messaging runtime providing named transport orchestration, allow-list contract validation (`IMessageContractRegistry`), endpoint topology, per-message DI scope isolation, `IConsumeMiddleware`, immediate retries and delayed redelivery, DLQ administration (`IDeadLetterAdmin`), broker request/reply (`IRequestClient<,>`), stateful sagas (`Aster.Messaging.Sagas`), and BCL telemetry (`AsterTelemetry`). Delivery is at-least-once across every transport (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
# Add a transport adapter (for example InMemory for quick start/tests, or RabbitMQ/Kafka/Redis):
dotnet add package Aster.Messaging.Transport.InMemory --prerelease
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

- See the *Messaging Runtime Guide* article in the ASTER documentation (`docs/site/articles/messaging.md`).
- See the *Getting Started* article in the ASTER documentation (`docs/site/articles/getting-started.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
