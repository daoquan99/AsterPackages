# Aster.Messaging.Abstractions

Transport-neutral contracts for ASTER Messaging (`[AsterMessage]`, `MessageEnvelope`, `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `IPublishEndpoint`, `IBatchPublishEndpoint`, `ISendEndpointProvider`, `IRequestClient<TRequest, TResponse>`, retry/redelivery/DLQ policies, and messaging exceptions). Reference this package in shared contract projects; application hosts typically install `Aster.Messaging`. Delivery guarantees are at-least-once across every transport (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging.Abstractions
```

## Quick Start

```csharp
using Aster.Messaging;

[AsterMessage("orders.order-created", 1)]
public sealed record OrderCreated(Guid OrderId, decimal Total);

public sealed class OrderCreatedConsumer : IConsumer<OrderCreated>
{
    public Task Consume(ConsumeContext<OrderCreated> context) =>
        context.PublishEndpoint.Publish(
            new OrderAcknowledged(context.Message.OrderId),
            cancellationToken: context.CancellationToken);
}
```

## Documentation

- [Messaging Runtime Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/messaging.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
