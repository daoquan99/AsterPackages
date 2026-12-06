# Aster.Messaging.Transport.Kafka

Apache Kafka transport adapter for ASTER Messaging built on `Confluent.Kafka` (`2.16.0`), providing idempotent `acks=all` producing, strict per-partition ordering (`PartitionKey`), bounded per-partition consumer prefetch (`PartitionQueueCapacity`), explicit dead-letter topic (`<endpoint>.dead-letter`), health probe, and TLS/SASL security. Delivery semantics are at-least-once (no Kafka transactions; not exactly-once).

## Installation

```bash
dotnet add package Aster.Messaging --prerelease
dotnet add package Aster.Messaging.Transport.Kafka --prerelease
```

## Quick Start

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.Kafka;
using Microsoft.Extensions.DependencyInjection;

services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<KafkaTransport>("kafka", t =>
    {
        t.BootstrapServers("kafka-1:9092,kafka-2:9092");
        t.ConsumerGroupPrefix = "orders.";
        t.ProducerLinger = TimeSpan.FromMilliseconds(5);
        t.ProducerBatchSizeBytes = 65_536;
        t.ProducerCompression = KafkaCompression.Lz4;
        t.PartitionQueueCapacity = 256;
    });

    messaging.UseDefaultTransport("kafka");
    messaging.AddConsumer<OrderCreatedConsumer>();
});
```

## Documentation

- See the *Kafka Transport Guide* article in the ASTER documentation (`docs/site/articles/transports-kafka.md`).
- See the *Delivery Semantics* article in the ASTER documentation (`docs/site/articles/delivery-semantics.md`).
