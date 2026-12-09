# Aster.Messaging.Transport.RabbitMQ

RabbitMQ transport for ASTER Messaging built on `RabbitMQ.Client` (`7.3.0`), supporting separate publish/consume connections (`SeparateConsumerConnection = true`), per-channel publisher-confirm pipelining (up to 128 in-flight publishes per channel, across a pool of publisher channels; `MaxInFlightPublishesPerChannel = 128`), cumulative consumer ack batching (`ConsumerAckBatchSize`), optional per-endpoint prefetch memory caps (`ConsumerPrefetchMemoryBudgetBytes`, default `null`), quorum queues, TTL delayed redelivery, DLQ administration, and strict TLS 1.2+. Delivery is at-least-once (never exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Transport.RabbitMQ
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
        t.ConsumerPrefetchMemoryBudgetBytes = null; // default null (opt-in cap, e.g. 256L * 1024 * 1024)
    });

    messaging.UseDefaultTransport("rabbit");
    messaging.AddConsumer<OrderCreatedConsumer>();
});
```

## Prefetch & Memory Tuning

- **Default count-bounded automatic prefetch:** When `EndpointDefinition.PrefetchCount` is `null`, durable quorum queues target `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` and temporary exclusive reply queues target `Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)` with a floor of `ConcurrentMessageLimit`. `ConsumerPrefetchMemoryBudgetBytes` defaults to `null` (disabled, opt-in), keeping automatic prefetch count-bounded like the ASTER-managed part of Kafka and Redis (`librdkafka` has its own byte bound `queued.max.messages.kbytes`). Explicit `EndpointDefinition.PrefetchCount` (`1..65535`) is always used verbatim.
- **Worst-case client buffering & broker `max_message_size`:** `RabbitMQ.Client` 7.x assembles and buffers whole message bodies in an unbounded client dispatcher queue before ASTER checks `MaxMessageBytes`, so `MaxMessageBytes` alone does not bound buffering; the real per-message ceiling is the broker's `max_message_size`. Worst-case client buffering per endpoint is approximately `effectivePrefetch * min(broker max_message_size, actual message size)` — up to `1024 * broker max_message_size` at defaults (e.g., `16 GiB/endpoint` on RabbitMQ 4.x's `16 MiB` default).
- **Capping client memory:** Set an explicit `EndpointDefinition.PrefetchCount` or opt into `ConsumerPrefetchMemoryBudgetBytes` (e.g., `256L * 1024 * 1024`). `ConsumerPrefetchMemoryBudgetBytes` acts as a hard byte bound **only** when the broker's `max_message_size <= MaxMessageBytes` (and `ConcurrentMessageLimit` does not exceed the cap); configure RabbitMQ broker `max_message_size` accordingly. When the budget lowers automatic prefetch, the transport logs `EventId 4024` (`ConsumerPrefetchCappedByMemoryBudget`, `Information`) once per endpoint per transport instance, and logs `EventId 4025` (`ConsumerEffectivePrefetch`, `Debug`) on each channel open.

## Documentation

- [RabbitMQ Transport Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/transports-rabbitmq.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
