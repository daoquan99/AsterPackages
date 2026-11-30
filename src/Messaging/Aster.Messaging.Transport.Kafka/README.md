# Aster.Messaging.Transport.Kafka

Apache Kafka transport adapter for ASTER Messaging built on `Confluent.Kafka`.

- Delivery semantics: at-least-once (no Kafka transactions; not exactly-once).
- Per-partition ordering with configurable concurrency across partitions.
- Explicit dead-letter topic (`<endpoint>.dead-letter`) and health probe.
