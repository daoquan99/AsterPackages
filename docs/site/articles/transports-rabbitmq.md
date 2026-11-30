# RabbitMQ Transport (`Aster.Messaging.Transport.RabbitMQ`)

`Aster.Messaging.Transport.RabbitMQ` implements `IMessageTransport`, `ITransportRedeliveryScheduler`, `IDeadLetterQueueAdmin`, and `ITransportHealthProbe` on top of `RabbitMQ.Client` 7 (`7.3.0`).

## Configuration

```csharp
messaging.AddTransport<RabbitMqTransport>("rabbit", t =>
{
    t.ConnectionString(rabbitUri);                           // amqp:// or amqps://
    t.PublisherConfirms = true;                              // default true
    t.AutomaticRecovery = true;                              // default true
    t.StartupConnectMode = StartupConnectMode.Block;         // Block or Background
    t.InitialConnectRetryDelay = TimeSpan.FromSeconds(1);    // doubles up to 30 s
    t.PublishTimeout = TimeSpan.FromSeconds(30);
    t.PublisherChannelCount = Math.Clamp(Environment.ProcessorCount, 1, 16);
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

## Delivery, Channel Refusals, and Quorum `delivery-limit`

- **Channel-level refusals (`403 ACCESS_REFUSED`, `404 NOT_FOUND`, `406 PRECONDITION_FAILED`):** When the connection remains open (`IsChannelLevelRefusal`), publish/send/redelivery/admin resets the channel once, retries once, and if still refused throws `MessagingException` (never `TransportUnavailableException`), allowing the outbox dispatcher to dead-letter the delivery after `MaxAttempts`.
- **Oversized messages:** Deliveries exceeding `MaxMessageSizeBytes` are rejected with `basic.reject(requeue: false)` without copying the body into memory so the broker DLX moves the original message intact to `<endpoint>.dead-letter` (reason recorded in broker `x-death`).
- **Quorum `delivery-limit` (default 20):** RabbitMQ 4.x quorum queues default to a `delivery-limit` of 20. Repeated broker-side requeues (from shutdown abandons, unacked handler crashes, or failed DLQ rotation fallbacks) increment `x-delivery-count`. Note that delayed redelivery republishes a fresh message to `<endpoint>.retry.<ms>`, so it does not consume the main queue's `x-delivery-count`.
- **Shutdown:** `basic.cancel` waits up to 2 s per consumer; channel close continues in the background after `Stop` returns. Unstarted prefetched messages and cancelled in-flight deliveries are returned to the broker for redelivery.

## DLQ Admin (`Inspect` / `Requeue`) and Property Allow-List

- AMQP does not offer a non-destructive peek. `Inspect` performs `basic.get` (up to `min(maxMessages, snapshot.MessageCount)`) and republishes a confirmed copy to the tail of `<endpoint>.dead-letter` via the default exchange (`mandatory=true`) before acking the original. **This changes DLQ message order** and can duplicate an entry if ack fails after the confirmed copy is written.
- `Requeue` moves entries back to `<endpoint>` via the default exchange (`mandatory=true`), stripping `aster-redelivery-count`, `aster-dead-letter-*`, `aster-exception-type`, `aster-original-endpoint`, and `x-*` headers. If publishing to `<endpoint>` fails, `Requeue` rotates a confirmed copy back to the tail of `<endpoint>.dead-letter` before acking the original (never `BasicNack(requeue: true)` on a quorum DLQ). If that fallback rotation also fails, closing the channel leaves the broker to return the original (`+1` `x-delivery-count`) and throws `MessagingException`.
- **Property allow-list:** Dead-lettering and DLQ `Inspect`/`Requeue` copy only `MessageId`, `CorrelationId`, `ContentType`, `Type`, `DeliveryMode = Persistent`, `Timestamp`, and headers—never `UserId`, `Expiration`, `AppId`, `Priority`, or `ReplyTo`.
