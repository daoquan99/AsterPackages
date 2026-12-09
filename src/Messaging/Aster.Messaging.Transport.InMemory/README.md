# Aster.Messaging.Transport.InMemory

Deterministic, non-durable in-memory transport for ASTER Messaging tests and local development (`IMessageTransport`, native `ITransportBatchPublisher`, `ITransportRedeliveryScheduler`, `IDeadLetterQueueAdmin`, and `ITransportHealthProbe`) with `TimeProvider` support for deterministic timer testing. Queued messages, pending redelivery timers, and in-flight work are lost when the process stops; this package is not a production broker replacement.

## Installation

```bash
dotnet add package Aster.Messaging
dotnet add package Aster.Messaging.Transport.InMemory
```

## Quick Start

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<InMemoryTransport>("in-memory", t =>
    {
        t.QueueCapacity = 10_000;
        t.DeadLetterCapacity = 1_000;
        t.TimeProvider = TimeProvider.System;
    });
    messaging.AddConsumer<OrderCreatedConsumer>();
});
```

## Documentation

- [Getting Started](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/getting-started.md)
- [Messaging Runtime Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/messaging.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
