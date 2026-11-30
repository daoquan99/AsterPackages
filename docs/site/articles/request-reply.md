# Broker Request / Reply

`Aster.Messaging` supports typed broker request/reply over transports with `ITransportCapabilities.TemporaryEndpoints == true` (`RabbitMQ` and `InMemory` in v1; `Kafka` fails startup validation with `UnsupportedTransportCapabilityException`).

## Configuring a Request Client

```csharp
[AsterMessage("inventory.check-stock", Version = 1)]
public sealed record CheckStock(string Sku);

[AsterMessage("inventory.stock-status", Version = 1)]
public sealed record StockStatus(string Sku, int Available);

messaging.AddRequestClient<CheckStock, StockStatus>(rc =>
{
    rc.Destination = "inventory.stock";
    rc.Transport = "rabbit"; // optional when only one transport is registered
    rc.DefaultTimeout = TimeSpan.FromSeconds(30); // 1 s .. 5 min
});
```

- `AddRequestClient<TRequest, TResponse>` validates that both `TRequest` and `TResponse` carry `[AsterMessage]` (registering both in the contract allow-list) and registers a singleton `IRequestClient<TRequest, TResponse>`.
- Duplicate registrations for the same `(TRequest, TResponse)` pair fail configuration validation.
- At startup, the runtime creates **one** temporary reply endpoint per transport with at least one request client: `aster.reply.<32hex>` (`Temporary = true`, `ConcurrentMessageLimit = 4` when supported, excluded from `IMessagingTopology.Endpoints`).

## Sending Requests (`IRequestClient<TRequest, TResponse>`)

```csharp
var reply = await client.GetResponse(
    new CheckStock("WIDGET-01"),
    new RequestOptions { Timeout = TimeSpan.FromSeconds(10) },
    cancellationToken);
```

### Key Behaviors

- **Runtime-generated correlation ID:** `GetResponse` ignores `RequestOptions.MessageId` and always generates a fresh `MessageId` (GUID v7 on .NET 9+) so pending correlation entries cannot collide.
- **Pending capacity:** Up to `10,000` concurrent pending requests are tracked in memory; exceeding this limit throws `MessagingException("Too many pending requests.")`.
- **Timeout semantics:** `RequestOptions.Timeout` (or `DefaultTimeout`) must be between `1 second` and `5 minutes` (`ArgumentOutOfRangeException`). Timeouts use `TimeProvider` and throw `RequestTimeoutException`. **Timing out never rolls back remote consumer or database work.**
- **Fast-fail on faulted transports:** When `RabbitMqTransport` has `AutomaticRecovery = false` and loses its connection (or transitions to `transport-faulted`), pending and new `GetResponse` calls fail immediately with `TransportUnavailableException` rather than waiting for timeout.
- **Late, mismatched, or invalid responses:** Late responses (arriving after timeout/cancellation) are acknowledged, logged at Debug (`EventId 2701`), and counted in `aster.messaging.request.late_responses`. Responses with an unexpected contract fault the caller with `MessagingException("Unexpected response contract.")`. Invalid reply envelopes or deserialization failures are logged (`EventId 2702`) and rejected without dead-lettering.

## Responding from Consumers (`ConsumeContext.Respond`)

```csharp
public sealed class CheckStockConsumer : IConsumer<CheckStock>
{
    public async Task Consume(ConsumeContext<CheckStock> context)
    {
        var available = await LookupStockAsync(context.Message.Sku, context.CancellationToken);
        await context.Respond(new StockStatus(context.Message.Sku, available), context.CancellationToken);
    }
}
```

- **Buffered until pipeline/inbox commit:** `ConsumeContext.Respond` immediately validates the reply address, `[AsterMessage]` contract, serialization, and envelope limits (throwing synchronously/to the consumer if invalid), then **buffers** the response for the current attempt. The runtime sends the buffered reply only **after** all consume middleware (including `AddAsterInbox<TDbContext>` commit) completes successfully, right before returning to ACK the request.
- If the attempt fails or throws, the buffer is discarded so retries do not emit duplicate responses.
- Calling `Respond` twice in the same attempt throws `InvalidOperationException`.
- **Confused-deputy protection:** `TransportMessage.ReplyTo` and `InReplyTo` are extracted out of `Envelope.Headers` by the transport adapter. `Respond` strictly requires a `ReplyTo` matching `^aster\.reply\.[0-9a-f]{32}$` (throwing `InvalidOperationException` otherwise and logging Warning `2704`) and rejects transports where `TemporaryEndpoints == false`.
- **Best-effort reply delivery:** If flushing the buffered reply fails after pipeline completion (for example, the caller's temporary reply queue disappeared), the runtime logs Warning `2703` and increments `aster.messaging.request.reply_failures`, then ACKs the request normally (there is no fault response channel in v1; callers see `RequestTimeoutException`).

## RabbitMQ Reply Queue Recovery

On RabbitMQ, temporary reply endpoints declare a classic `exclusive=true`, `autoDelete=true` queue. During connection recovery, channel shutdown, or broker consumer cancellation, `RabbitMqTransport` idempotently redeclares the reply queue before re-attaching the reply consumer. While a reply consumer is detached, `RabbitMqTransport.GetHealth()` reports `Degraded` (`"reply-endpoint-detached"`). Requests sent prior to queue loss will time out.
