# RabbitMQ Transport (`Aster.Messaging.Transport.RabbitMQ`)

`Aster.Messaging.Transport.RabbitMQ` implements `IMessageTransport`, `ITransportRedeliveryScheduler`, `IDeadLetterQueueAdmin`, and `ITransportHealthProbe` on top of `RabbitMQ.Client` 7 (`7.3.0`).

## Configuration

```csharp
messaging.AddTransport<RabbitMqTransport>("rabbit", t =>
{
    t.ConnectionString(rabbitUri);                           // amqp:// or amqps://
    t.PublisherConfirms = true;                              // default true
    t.AutomaticRecovery = true;                              // default true
    t.SeparateConsumerConnection = true;                     // default true (ADR-038: <name>-publish / <name>-consume)
    t.StartupConnectMode = StartupConnectMode.Block;         // Block or Background
    t.InitialConnectRetryDelay = TimeSpan.FromSeconds(1);    // doubles up to 30 s
    t.PublishTimeout = TimeSpan.FromSeconds(30);
    t.PublisherChannelCount = Math.Clamp(Environment.ProcessorCount, 1, 16); // configurable 1..128; check broker channel_max
    t.MaxInFlightPublishesPerChannel = 128;                  // configurable 1..4096, default 128 (ADR-040 confirm pipelining)
    t.ConsumerAckBatchSize = 32;                             // 1..4096, default 32 (ADR-035)
    t.ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5); // >0..30 s, default 5 ms
    t.ConsumerPrefetchMemoryBudgetBytes = null;              // default null (disabled); set e.g. 256L * 1024 * 1024 to opt into a budget cap
    t.MaxMessageSizeBytes = 16 * 1024 * 1024;                // default 16 MiB
    t.ClientProvidedName = "orders-service";

    // Optional TLS (requires amqps://; TLS 1.2+ enforced, certificate & hostname verification always enabled)
    t.ConfigureTls(tls =>
    {
        tls.ServerName = "rabbit.internal";
        tls.SslProtocols = SslProtocols.Tls13 | SslProtocols.Tls12;
        tls.ClientCertificatePath = "/certs/client.pfx";
        tls.ClientCertificatePasswordProvider = () => certPassword;
    });
});
```

## Capabilities

| Capability | Value | Notes |
|---|---|---|
| `PublisherConfirms` | `true` (default) | Mandatory routing on point-to-point `Send`; confirm timeout fails publish |
| `Durable` | `true` | Quorum queues are always durable (`Durable = false` rejected for non-temporary endpoints) |
| `Prefetch` | `true` | Configurable per endpoint (`1..65535`) |
| `ConcurrentConsumers` | `true` | Configurable per endpoint (`1..65535`) |
| `NativeDeadLettering` | `true` | Direct exchange `aster.dead-letter` + `<endpoint>.dead-letter` quorum queue |
| `DelayedRedelivery` | `true` | TTL retry queues + `aster.redelivery` exchange (deterministic TTL, no jitter) |
| `TemporaryEndpoints` | `true` | Classic exclusive `autoDelete` reply queues for request/reply |
| `Ordering` / `Partitioning` / `DelayedDelivery` / `Transactions` | `false` | Not provided by the adapter |
| `MessagingSystem` | `"rabbitmq"` | Telemetry semantic convention tag |

## Deterministic Topology & Naming Rules

During endpoint provisioning, RabbitMQ declares:

1. **Dead-letter exchange & queue:** direct durable exchange `aster.dead-letter` bound to durable quorum queue `<endpoint>.dead-letter` with routing key `<endpoint>`.
2. **Main endpoint queue:** durable quorum queue `<endpoint>` with arguments `x-queue-type=quorum`, `x-dead-letter-exchange=aster.dead-letter`, `x-dead-letter-routing-key=<endpoint>`, `x-dead-letter-strategy=at-least-once`, and `x-overflow=reject-publish`.
3. **Contract fanout exchanges:** durable fanout exchange `aster.<name>.v<version>` bound to `<endpoint>` for each contract handled by the endpoint.
4. **Delayed redelivery topology (when `RedeliveryIntervals` is non-empty):** durable direct exchange `aster.redelivery` bound to `<endpoint>` with routing key `<endpoint>`, plus one durable quorum queue `<endpoint>.retry.<ms>` per interval (`x-message-ttl=<ms>`, `x-dead-letter-exchange=aster.redelivery`, `x-dead-letter-routing-key=<endpoint>`, `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish`, no consumer).
   - Main queue arguments are never modified to add delayed redelivery.
   - Changing intervals leaves older `<endpoint>.retry.<ms>` queues to drain naturally; delete obsolete retry queues manually once empty.
5. **Temporary reply endpoints (`Temporary = true`):** non-durable classic `exclusive=true`, `autoDelete=true` queue named `aster.reply.<32hex>`.

### Naming & 406 Rules

- All queue, exchange, and routing names must fit within the AMQP 255-byte UTF-8 limit (including `<endpoint>.dead-letter` and `<endpoint>.retry.<ms>`), and cannot start with `amq.`.
- **Queue collision rule:** Registering an endpoint named `<x>.dead-letter` when endpoint `<x>` already exists (or `<x>.retry.<ms>`) is rejected with `MessagingConfigurationException` because `<x>` reserves those queue names.
- Pre-existing queues/exchanges with incompatible arguments trigger `406 PRECONDITION_FAILED` surfaced as `MessagingConfigurationException`.

## Connection Isolation, Publisher Pipelining & Consumer Ack Batching (ADR-035, ADR-038, ADR-040)

- **Publisher confirm pipelining (`MaxInFlightPublishesPerChannel = 128` by default; ADR-040):** Each pooled publisher and dead-letter channel pipelines up to `MaxInFlightPublishesPerChannel` (`1..4096`, default `128`, immutable after `Start()`, `ArgumentOutOfRangeException` outside range) concurrent `BasicPublishAsync` confirmations across `Publish`, `Send`, `PublishBatch`, and confirmed DLQ/redelivery copies (`PublishDeadLetterAsync`, `ScheduleRedelivery`, `IDeadLetterQueueAdmin`), serializing only channel setup/exchange declaration/frame writes via a short write gate without holding a lock across broker confirm RTT. Set `MaxInFlightPublishesPerChannel = 1` to restore strict one-in-flight-per-channel serialization. Client-side queue waits on `InFlightGate`/`WriteGate` or local channel teardown before any broker RPC/confirm wait starts do not trigger confirm-timeout consumer pauses; channel/connection drops or `PublishTimeout` resets while confirms are pending close the channel and fail all affected in-flight callers on that channel with `TransportUnavailableException` (no silent internal duplicate retries after wire dispatch, preserving at-least-once semantics—not exactly-once); single-message broker nacks/returns affect only that message without resetting the channel; and on channel-level `403`/`404`/`406` refusals after dispatch, only publishes whose close reason provably targets that publish's exchange reset `_declaredExchanges` and retry once, while already-dispatched sibling publishes fail with `TransportUnavailableException` instead of duplicating.
- **Separate publish and consume connections (`SeparateConsumerConnection = true` by default):** Following RabbitMQ's official connection-isolation recommendation, `RabbitMqTransport` opens **2** independent connections per instance (both with `AutomaticRecoveryEnabled` and `TopologyRecoveryEnabled` governed by `AutomaticRecovery`):
  - `<baseName>-publish`: serves publisher channels, `IDeadLetterQueueAdmin`, delayed redelivery, and consumer dead-letter republishes (where `<baseName>` is `ClientProvidedName` or `aster-<transportName>`; URIs/secrets are never included).
  - `<baseName>-consume`: serves all consumer channels and exclusive temporary reply endpoints (`Temporary = true`).
  - **Broker `max-connections` & `channel_max` sizing:** Budget **`2 × instances`** AMQP connections in RabbitMQ `max-connections` (or set `SeparateConsumerConnection = false` to share a single connection named `<baseName>` as in `1.0.0-rc.2`). When raising `PublisherChannelCount` (e.g., `32`–`128`), ensure broker `channel_max` exceeds `PublisherChannelCount + 2` (dead-letter/redelivery slots) `+ 1` (provisioning/admin); at `Start`, `RabbitMqTransport` checks negotiated `IConnection.ChannelMax` (when `> 0`) and logs Warning `4020` (`PublisherChannelsExceedBrokerChannelMax`) if `PublisherChannelCount + 2 > ChannelMax`.
  - **At-least-once DLQ ordering & durable consumer pause on publish outage/block/timeout:** Consumer dead-lettering (`DeadLetterAndAckAsync`) publishes with publisher confirms on `-publish` **before** acknowledging the source delivery on `-consume` (falling back to `basic.reject(requeue: false)` only if DLQ publish fails while `-publish` is operational). When `-publish` drops, receives a broker `connection.blocked` resource alarm (`ConnectionBlocked`), or hits a publish-confirm timeout, **temporary reply consumers stay attached**, while **durable consumers pause** (`basic.cancel` + bounded drain + close consumer channel, cleanly requeueing unacked deliveries) and automatically resume when `-publish` recovers (in both `SeparateConsumerConnection = true` and `false` modes), unblocks (after a minimum pause dwell of `1 s` with exponential hysteresis up to `8 s` on rapid alarm flapping), or after the confirm-timeout dwell expires—preventing infrastructure outages from pushing valid messages to the DLQ.
  - **Health probe & shutdown:** `ITransportHealthProbe.GetHealth()` checks both connections (reporting `Degraded` `"transport-recovering"` if either is down, `Degraded` `"publish-connection-blocked"` when `-publish` is under a broker block alarm, `Degraded` `"durable-consumer-paused"` if a durable consumer remains paused while connections are open, or `Unhealthy` `"transport-faulted"` when `AutomaticRecovery = false` and either drops). `Stop()` and `DisposeAsync()` drain consumers and flush pending ack batches before closing channels and both connections.
- **Post-recovery ack batching & single requeue (ADR-035):** Consumer-hosting connection(s) configure `TopologyRecoveryFilter { ConsumerFilter = _ => false }` so `RabbitMQ.Client` recovers exchanges/queues/bindings without auto-re-attaching consumers onto stale channels. Transport recovery then opens a fresh `IChannel` + `ChannelAckBatcher` per consumer so cumulative `basic.ack(multiple: true)` batching resumes safely, generation barriers prevent stale tags from settling, and unacked messages are requeued once (`+1` `x-delivery-count`) rather than twice.
- **Default prefetch & client memory budget (`ConsumerPrefetchMemoryBudgetBytes`):** When `EndpointDefinition.PrefetchCount` is `null`, durable quorum queues target `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` and temporary exclusive reply queues (`Temporary = true`) target `Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)`. `ConsumerPrefetchMemoryBudgetBytes` defaults to **`null`** (disabled, opt-in), keeping automatic prefetch count-bounded like the ASTER-managed part of Kafka and Redis (`librdkafka` has its own byte bound `queued.max.messages.kbytes`). When `ConsumerPrefetchMemoryBudgetBytes` is configured, that target is capped at `(int)Math.Clamp(budget / MaxMessageSizeBytes, 1L, ushort.MaxValue)`, and both budgeted and uncapped (`null`) modes preserve a floor of `ConcurrentMessageLimit` (`Math.Clamp(Math.Max(..., concurrency), 1, ushort.MaxValue)`), so concurrency slots are never starved; when the cap lowers automatic prefetch, the transport logs `EventId 4024` (`ConsumerPrefetchCappedByMemoryBudget`, `Information`) once per endpoint per transport instance, and logs `EventId 4025` (`ConsumerEffectivePrefetch`, `Debug`) on each channel open (`Explicit`, `Auto`, or `AutoBudgetCapped`). Explicit `PrefetchCount` (`1..65535`) is always honored verbatim.
  - **Worst-case client buffering caveat:** `RabbitMQ.Client` 7.x assembles and buffers whole message bodies in an unbounded dispatcher queue **before** ASTER's `MaxMessageSizeBytes` check runs, so `MaxMessageSizeBytes` does not bound client buffering; the real per-message ceiling is the broker's `max_message_size`. Worst-case per-endpoint client buffering is therefore approximately `effectivePrefetch * min(broker max_message_size, actual message size)` — up to `1024 * broker max_message_size` at defaults (e.g., `16 MiB` on RabbitMQ 4.x ⇒ `16 GiB/endpoint`). `ConsumerPrefetchMemoryBudgetBytes` is a hard byte bound **only** when the broker's `max_message_size <= MaxMessageSizeBytes` (and `concurrency` does not exceed the cap). Configure broker `max_message_size` accordingly, and cap buffering via explicit `EndpointDefinition.PrefetchCount` or opt-in `ConsumerPrefetchMemoryBudgetBytes`.

## Delivery, Channel Refusals, and Quorum `delivery-limit`

- **Channel-level refusals (`403 ACCESS_REFUSED`, `404 NOT_FOUND`, `406 PRECONDITION_FAILED`):** When the connection remains open (`IsChannelLevelRefusal`), pre-dispatch operations and post-dispatch operations whose close reason provably attributes the refusal to that operation's target exchange reset the channel once, retry once, and if still refused throw `MessagingException` (allowing the outbox dispatcher to dead-letter the delivery after `MaxAttempts`); innocent already-dispatched sibling operations sharing the pipelined channel fail with `TransportUnavailableException` without duplicate retry.
- **Oversized messages:** `RabbitMQ.Client` 7.x assembles the incoming body in its dispatcher queue prior to handler invocation; once ASTER sees `ea.Body.Length > MaxMessageSizeBytes`, the delivery is rejected with `basic.reject(requeue: false)` without copying the body again so the broker DLX moves the original message intact to `<endpoint>.dead-letter` (reason recorded in broker `x-death`). Configure broker `max_message_size` alongside `MaxMessageSizeBytes` so oversized deliveries cannot accumulate in the client dispatcher queue.
- **Quorum `delivery-limit` (default 20):** RabbitMQ 4.x quorum queues default to a `delivery-limit` of 20. Repeated broker-side requeues (from shutdown abandons, unacked handler crashes, or failed DLQ rotation fallbacks) increment `x-delivery-count`. Note that delayed redelivery republishes a fresh message to `<endpoint>.retry.<ms>`, so it does not consume the main queue's `x-delivery-count`.
- **Shutdown:** `basic.cancel` waits up to 2 s per consumer; channel close continues in the background after `Stop` returns. Unstarted prefetched messages and cancelled in-flight deliveries are returned to the broker for redelivery.

## DLQ Admin (`Inspect` / `Requeue`) and Property Allow-List

- AMQP does not offer a non-destructive peek. `Inspect` performs `basic.get` (up to `min(maxMessages, snapshot.MessageCount)`) and republishes a confirmed copy to the tail of `<endpoint>.dead-letter` via the default exchange (`mandatory=true`) before acking the original. **This changes DLQ message order** and can duplicate an entry if ack fails after the confirmed copy is written.
- `Requeue` moves entries back to `<endpoint>` via the default exchange (`mandatory=true`), stripping `aster-redelivery-count`, `aster-dead-letter-*`, `aster-exception-type`, `aster-original-endpoint`, and `x-*` headers. If publishing to `<endpoint>` fails, `Requeue` rotates a confirmed copy back to the tail of `<endpoint>.dead-letter` before acking the original (never `BasicNack(requeue: true)` on a quorum DLQ). If that fallback rotation also fails, closing the channel leaves the broker to return the original (`+1` `x-delivery-count`) and throws `MessagingException`.
- **Property allow-list:** Dead-lettering and DLQ `Inspect`/`Requeue` copy only `MessageId`, `CorrelationId`, `ContentType`, `Type`, `DeliveryMode = Persistent`, `Timestamp`, and headers—never `UserId`, `Expiration`, `AppId`, `Priority`, or `ReplyTo`.
