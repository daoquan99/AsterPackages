# Messaging Runtime (`Aster.Messaging`)

`Aster.Messaging` hosts the transport-neutral runtime: named transport registry, allow-list contract registry, endpoint topology, consumer scope isolation, consume middleware pipeline, and lifecycle orchestration.

## Defining Contracts and Consumers

Every message contract must be decorated with `[AsterMessage(name, version)]` (naming rules enforce lowercase segments and `version >= 1`, defaulting to `1`):

```csharp
[AsterMessage("orders.order-created", 1)]
public sealed record OrderCreated(Guid OrderId, decimal Total);

public sealed class ReserveInventoryConsumer : IConsumer<OrderCreated>
{
    public async Task Consume(ConsumeContext<OrderCreated> context)
    {
        // Publish or send using contextual endpoints to propagate CorrelationId / CausationId
        await context.PublishEndpoint.Publish(
            new InventoryReserved(context.Message.OrderId),
            cancellationToken: context.CancellationToken);
    }
}
```

- **Contract allow-list (`IMessageContractRegistry`):** Consumers and sagas automatically register their handled message types. Publishers that do not consume a contract locally must call `AddMessageContract<TMessage>()` so the serializer/validator allows the type. Unregistered wire types are rejected as `MessageRejectedException`.
- **`IConsumer<TMessage>` is invariant** (ADR-015): each consumer implements concrete `IConsumer<T>` interfaces.

## Configuring `AddAsterMessaging`

```csharp
services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<RabbitMqTransport>("rabbit", t =>
    {
        t.ConnectionString(rabbitUri);
    });
    messaging.UseDefaultTransport("rabbit");

    messaging.MaxMessageBodyBytes = 4 * 1024 * 1024; // default 4 MiB
    messaging.AddMessageContract<InventoryReserved>();
    messaging.AddConsumer<ReserveInventoryConsumer>();

    messaging.ConfigureEndpoint<ReserveInventoryConsumer>(ep =>
    {
        ep.Name = "inventory.order-created"; // optional override of EndpointNaming convention
        ep.Transport = "rabbit";             // required when >1 transport is registered
        ep.PrefetchCount = 32;
        ep.ConcurrentMessageLimit = 8;
        ep.Durable = true;
    });
});
```

Configuration errors (duplicate transports, missing default transport when >1 registered, missing `[AsterMessage]`, invalid endpoint names, duplicate contract IDs, capability/reliability validation errors) are collected and thrown eagerly at startup as `MessagingConfigurationException`.

## Consume Pipeline & DI Scope

For every incoming message attempt:

1. Envelope structure, content type, allow-list contract lookup, and deserialization run **before** creating a consumer scope. Failures throw `MessageRejectedException` (immediately dead-lettered as `rejected`, with no retry or redelivery).
2. Each attempt creates a fresh `AsyncServiceScope`, builds a `ConsumeContext<TMessage>` with `DeliveryInfo(DeliveryCount, RedeliveryCount, Attempt)`, and executes `IConsumeMiddleware` in order:
   - Builder `ConsumeMiddlewarePosition.Outer`
   - DI `AddAsterConsumeMiddleware<T>(Outer)`
   - Builder `ConsumeMiddlewarePosition.Innermost`
   - DI `AddAsterConsumeMiddleware<T>(Innermost)`
   - Consumer (`IConsumer<TMessage>`) or Saga (`SagaConsumerInvoker`)
3. Contextual `ConsumeContext.PublishEndpoint` and `ConsumeContext.SendEndpointProvider` automatically propagate `CorrelationId` (inherited) and `CausationId` (set to the incoming `MessageId`) onto downstream messages.

## Publishing, Sending, and Bus State

- `IPublishEndpoint` (fan-out to contract subscribers) and `ISendEndpointProvider` (point-to-point `GetSendEndpoint(new EndpointAddress("..."))`) default to the configured default transport.
- `IMessageBusProvider` resolves endpoints for explicit named transports when multiple transports are registered.
- `IMessageBusState` exposes `IsStarted`, `WhenStarted(ct)`, `GetTransportCapabilities(name)`, and `GetTransportHealth(name)`.
- `AsterMessagingHostedService` manages deterministic startup (provision endpoints, validate capabilities, start reply consumers, start regular consumers, open started barrier) and two-phase shutdown (stop accepting new publishes, stop consumers, await in-flight handlers, stop transports).
- `MessagingRuntime` disposal never throws; cleanup errors are logged via `EventId 2003` (exception type only).

## Custom Serialization

`SystemTextJsonMessageSerializer` is the default (`application/json`). Call `messaging.UseSerializer(...)` to supply a custom `IMessageSerializer`.
