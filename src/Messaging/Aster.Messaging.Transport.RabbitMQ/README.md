# Aster.Messaging.Transport.RabbitMQ

RabbitMQ transport for ASTER Messaging built on `RabbitMQ.Client` (`7.3.0`), supporting separate publish/consume connections (`SeparateConsumerConnection = true`), per-channel publisher-confirm pipelining (up to 128 in-flight publishes per channel, across a pool of publisher channels; `MaxInFlightPublishesPerChannel = 128`), cumulative consumer ack batching (`ConsumerAckBatchSize`), per-endpoint prefetch memory budgets (`ConsumerPrefetchMemoryBudgetBytes`), quorum queues, TTL delayed redelivery, DLQ administration, and strict TLS 1.2+. Delivery is at-least-once (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Transport.RabbitMQ --prerelease
```

## Quick Start

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<RabbitMqTransport>("rabbit", t =>
    {
        t.ConnectionString(rabbitUri);
        t.PublisherConfirms = true;
        t.SeparateConsumerConnection = true;
        t.MaxInFlightPublishesPerChannel = 128;
        t.ConsumerPrefetchMemoryBudgetBytes = 256L * 1024 * 1024;
    });

    messaging.UseDefaultTransport("rabbit");
    messaging.AddConsumer<OrderCreatedConsumer>();
});
```

## Documentation

- See the *RabbitMQ Transport Guide* article in the ASTER documentation (`docs/site/articles/transports-rabbitmq.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
