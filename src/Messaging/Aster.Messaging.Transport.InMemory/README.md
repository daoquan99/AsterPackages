# Aster.Messaging.Transport.InMemory

Deterministic, non-durable in-memory transport for ASTER Messaging tests and local development (`IMessageTransport`, native `ITransportBatchPublisher`, `ITransportRedeliveryScheduler`, `IDeadLetterQueueAdmin`, and `ITransportHealthProbe`) with `TimeProvider` support for deterministic timer testing. Queued messages, pending redelivery timers, and in-flight work are lost when the process stops; this package is not a production broker replacement.

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Transport.InMemory --prerelease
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

- See the *Getting Started* article in the ASTER documentation (`docs/site/articles/getting-started.md`).
- See the *Messaging Runtime Guide* article in the ASTER documentation (`docs/site/articles/messaging.md`).
