# Apache Kafka Transport (`Aster.Messaging.Transport.Kafka`)

`Aster.Messaging.Transport.Kafka` implements `IMessageTransport`, `ITransportHealthProbe`, and `IDeadLetterQueueAdmin` on top of `Confluent.Kafka` (`2.16.0`).

## Configuration

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("kafka-1:9092,kafka-2:9092"); // host:port list, no URI schemes or credentials
    t.ConsumerGroupPrefix = "orders.";                // regex ^[a-z0-9]+([.-][a-z0-9]+)*\.?$
    t.ClientId = "orders-worker";
    t.StartupConnectMode = KafkaStartupConnectMode.Block;
    t.InitialConnectRetryDelay = TimeSpan.FromSeconds(1);
    t.PublishTimeout = TimeSpan.FromSeconds(30);
    t.MaxMessageBytes = 4_521_984;                    // 4 MiB + 320 KiB header budget (1_376_256..100 MiB)
    t.DefaultPartitionCount = 3;                      // 1..1000 when CreateTopics = true
    t.ReplicationFactor = -1;                         // -1 uses broker default
    t.CreateTopics = true;                            // set false when topics are pre-provisioned
    t.CommitInterval = TimeSpan.FromSeconds(5);       // 100 ms..60 s
    t.HealthInterval = TimeSpan.FromSeconds(30);

    t.ConfigureSecurity(sec =>
    {
        sec.Protocol = KafkaSecurityProtocol.SaslSsl;
        sec.SaslMechanism = KafkaSaslMechanism.ScramSha512;
        sec.SaslUsername = "orders-svc";
        sec.SaslPasswordProvider = () => saslPassword;
        sec.SslCaLocation = "/certs/ca.pem";
    });
});
```

## Capabilities

| Capability | Value | Notes |
|---|---|---|
| `PublisherConfirms` | `true` | `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5` |
| `Durable` | `true` | Replicated broker topics (`Durable = false` rejected) |
| `Ordering` | `true` | Strictly ordered **within each partition** (`PartitionKey` UTF-8 key) |
| `Partitioning` | `true` | UTF-8 `Envelope.PartitionKey` as Kafka record key; `null` uses default partitioner |
| `ConcurrentConsumers` | `true` | Up to `ConcurrentMessageLimit` partitions processed concurrently; sequential per partition |
| `Prefetch` | `false` | `PrefetchCount` throws `UnsupportedTransportCapabilityException` (use `ClientProperties` `queued.max.messages.kbytes`) |
| `NativeDeadLettering` | `false` | ASTER-level DLQ topic `<endpoint>.dead-letter` |
| `DelayedRedelivery` | `false` | Configuring redelivery intervals throws `UnsupportedTransportCapabilityException` at startup |
| `DelayedDelivery` | `false` | Use transactional outbox `NotBefore` scheduling instead |
| `TemporaryEndpoints` | `false` | Request/reply throws `UnsupportedTransportCapabilityException` at startup |
| `Transactions` | `false` | No Kafka EOS transactions; delivery is **at-least-once**, not exactly-once |
| `MaxPayloadBytes` | `MaxMessageBytes - 327_680` | Reserves 320 KiB for wire metadata and headers (max 64 user headers) |
| `MessagingSystem` | `"kafka"` | Telemetry semantic convention tag |

## Topic Topology & Naming

- **Contract topics (`Publish`):** `aster.<message-type>.v<schema-version>`
- **Endpoint topics (`Send`):** `<endpoint>`
- **Dead-letter topics:** `<endpoint>.dead-letter`
- **Consumer group ID:** `<ConsumerGroupPrefix><endpoint>` (logging Warning `2412` when `ConsumerGroupPrefix` is `null`).
- Topic and endpoint names must match `[a-z0-9._-]` (`1..249` characters). Endpoints cannot start with `aster.` or end with `.dead-letter`.
- When `CreateTopics = true`, provisioning creates missing topics and polls `DescribeTopicsAsync` until every partition has a leader (30 s timeout). Existing topics with `max.message.bytes < MaxMessageBytes` log Warning `2410`. Keep `auto.create.topics.enable=false` on brokers.
- `Send` checks topic existence via `AdminClient.DescribeTopicsAsync` (2 s timeout, 5-minute positive cache, 1-second negative cache; timeout throws `TransportUnavailableException`, missing topic returns `Routed = false` without producing).

## Consume, Offsets, Rebalance, and DLQ Error Classification

- Consumers use `enable.auto.commit=true`, `enable.auto.offset.store=false`, `auto.offset.reset=earliest` (fixed—new endpoints read existing contract topics from the beginning unless retention/topic naming isolates them), `isolation.level=read_committed`, and `partition.assignment.strategy=cooperative-sticky`.
- **Epoch-guarded offset storage:** Each partition assignment increments a local epoch; `StoreOffset(offset + 1)` only commits when the partition epoch is still current and only after handler completion or confirmed DLQ `Persisted` produce.
- **Consumer diagnostics (`EventId 2421`, `Debug`):** Emits periodic (5 s) and shutdown counter snapshots (`consumed`, empty/EOF polls, `accepted`/`rejected`, `seeks`, `nativePauses`/`nativeResumes`, `storedOffsets`) with zero payload logging.
- **Rebalance:** `PartitionsRevoked` drains in-flight partition handlers up to 30 s before cancelling tokens and committing stored offsets. `PartitionsLost` discards uncommitted offsets (causing at-least-once duplicates upon reassignment).
- **Unclean leader election & truncated-log replay:** If a broker **unclean leader election** truncates a partition log to an offset smaller than an in-progress rewind target, `PartitionWorker` clears the stale target once the poll-thread seek confirms (`seekConfirmed`), avoiding a seek-spin until rebalance; as a result, messages from the new leader's truncated offset onward (potentially **replaying the entire retained partition**) may be redelivered, so consumers must remain idempotent or use a Transactional Inbox.
- **DLQ produce error classification (`KafkaErrorMapper.ClassifyDeadLetterProduce`):**
  1. **Shutdown / purge (`stopRequested`):** abandons without storing offset or creating a reduced copy.
  2. **Transient errors (default, including unknown codes, network/timeout, or `UnknownTopicOrPart` when `CreateTopics = true`):** pauses the partition, does not store the offset, and retries full DLQ produce with backoff (`1 s -> 30 s`).
  3. **Allow-listed oversized / corrupt errors (`MsgSizeTooLarge`, `RecordListTooLarge`, `InvalidRecord`, `InvalidMsg`):** emits a **reduced dead-letter copy** with an empty body, `aster-dlq-body-dropped=true`, `aster-original-topic/partition/offset`, and allow-listed ASTER headers truncated to 256 characters, then stores the offset so the partition stays live (original payload remains readable from the source topic until Kafka retention expires).
  4. **Authorization / missing topic (`*AuthorizationFailed`, `SaslAuthenticationFailed`, `Local_Authentication`, or `UnknownTopicOrPart` when `CreateTopics = false`):** leaves the partition paused, keeps offset uncommitted, logs Error `2420`, reports transport health `Unhealthy` (`"dead-letter-blocked"`), and retries with backoff capped at 5 minutes.
- **`IDeadLetterQueueAdmin`:**
  - `Inspect`: uses `Assign` + `QueryWatermarkOffsets` with a temporary group `<prefix>aster.dlq-inspect.<guid>` and never commits offsets.
  - `Requeue`: uses group `<prefix>aster.dlq-admin.<endpoint>`, skips records with `aster-dlq-body-dropped=true`, strips DLQ metadata headers, produces to `<endpoint>` (`acks=all`), and commits offsets.

## Security and Forbidden `ClientProperties`

- When `Protocol` is `Ssl` or `SaslSsl`, certificate verification (`enable.ssl.certificate.verification=true`) and HTTPS hostname verification (`ssl.endpoint.identification.algorithm=https`) are locked on.
- `SaslPlaintext` + `Plain` is blocked unless `AllowPlaintextCredentials = true`.
- `SaslPasswordProvider` and `SslKeyPasswordProvider` are read once at `Start` and stored only inside the private librdkafka config object. `KafkaLogFilter` drops client log lines mentioning secrets (`sasl.`, `password`, `ssl.key`).
- `ClientProperties` rejects managed/sensitive keys (`bootstrap.servers`, `group.id`, `enable.auto.commit`, `enable.auto.offset.store`, `acks`, `enable.idempotence`, `isolation.level`, `security.protocol`, `sasl.*`, `ssl.key.password`, `ssl.keystore.password`, `enable.ssl.certificate.verification`, `ssl.endpoint.identification.algorithm`, `message.max.bytes`, `transactional.id`, `partition.assignment.strategy`, `group.instance.id`, `ssl.key.pem`, `ssl.certificate.pem`, `ssl_key`, `plugin.library.paths`, `allow.auto.create.topics`, `auto.offset.reset`, `ssl.engine.location`).

## Contract Suite Skip Whitelist

`KafkaTransportContractTests` runs the shared transport contract suite with five strictly enforced whitelist skips (including `R3-K1`), three of which have mandatory Kafka replacement tests (`Kafka_ConcurrencyLimit_KeyedAcrossPartitions`, `Kafka_Stop_QueuedNotStarted_RedeliveredAfterRestart`, and `Kafka_Provision_Idempotent_SameSet_NoDuplicateBindings`).
