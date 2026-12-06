# Aster.Messaging

Core ASTER Messaging runtime providing named transport orchestration, allow-list contract validation (`IMessageContractRegistry`), endpoint topology, per-message DI scope isolation, `IConsumeMiddleware`, immediate retries and delayed redelivery, DLQ administration (`IDeadLetterAdmin`), broker request/reply (`IRequestClient<,>`), stateful sagas (`Aster.Messaging.Sagas`), and BCL telemetry (`AsterTelemetry`). Delivery is at-least-once across every transport (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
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

- [Messaging Runtime Guide](../../../docs/site/articles/messaging.md)
- [Getting Started](../../../docs/site/articles/getting-started.md)
- [Delivery Semantics](../../../docs/site/articles/delivery-semantics.md)
