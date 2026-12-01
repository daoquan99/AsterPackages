# Stateful Sagas (`Aster.Messaging.Sagas`)

ASTER provides a lightweight stateful saga state machine (`Aster.Messaging.Sagas` in `Aster.Messaging`) and a process-local `InMemorySagaStore` for testing and single-process scenarios.

> **Branch status note:** On this branch, `AddAsterInMemorySagaStore` and the saga runtime in `Aster.Messaging` are fully implemented. The EF Core / SQL Server saga store APIs (`AddAsterSagaStore<TDbContext>` and `ConfigureAsterSagaEntities` in `Aster.Messaging.Persistence.EFCore`) remain declared stubs throwing `NotImplementedException("Planned: w3-saga-store")` until the `w3-saga-store` lane merges.

## Defining and Registering a Saga

```csharp
using Aster.Messaging;
using Aster.Messaging.Sagas;

public sealed class OrderFulfillmentState
{
    public bool Paid { get; set; }
    public bool Shipped { get; set; }
}

public sealed class OrderFulfillmentSaga :
    ISagaHandler<OrderFulfillmentState, OrderSubmitted>,
    ISagaHandler<OrderFulfillmentState, OrderPaid>
{
    public Task Handle(SagaContext<OrderFulfillmentState, OrderSubmitted> context)
    {
        context.TransitionTo("awaiting-payment");
        return Task.CompletedTask;
    }

    public Task Handle(SagaContext<OrderFulfillmentState, OrderPaid> context)
    {
        context.Data.Paid = true;
        context.Complete();
        return Task.CompletedTask;
    }
}
```

Register the saga and its `ISagaStore` at startup:

```csharp
services.AddAsterInMemorySagaStore();

services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<InMemoryTransport>("in-memory");

    messaging.AddSaga<OrderFulfillmentSaga, OrderFulfillmentState>(saga =>
    {
        saga.Name = "order-fulfillment"; // optional; defaults to kebab-case of TSaga minus "Saga" suffix
        saga.Event<OrderSubmitted>(m => m.OrderId.ToString("N"))
            .StartsSaga();
        saga.Event<OrderPaid>(m => m.OrderId.ToString("N"))
            .InStates("awaiting-payment")
            .OnUnexpected(SagaUnexpectedEventBehavior.Fault);
    });
});
```

## Validation Rules

- **Endpoint binding:** Each saga creates one endpoint (using `EndpointNaming` or `ConfigureEndpoint<TSaga>`), and `TSaga` is registered as scoped in DI.
- **1-to-1 handler/event parity:** Every configured `Event<TMessage>` must match an `ISagaHandler<TData, TMessage>` implemented on `TSaga` (and vice versa), every `TMessage` must carry `[AsterMessage]`, every event must specify `StartsSaga()` or at least one `InStates(...)` state, and at least one event must call `StartsSaga()`.
- **State naming:** Custom state names must match `^[a-z0-9]+([.-][a-z0-9]+)*$` (up to 128 characters) and cannot equal reserved constants `SagaStates.Initial` (`"initial"`) or `SagaStates.Completed` (`"completed"`).
- **Single store per saga:** At startup, `SagaValidator.ValidateSagaStoresAtStart` verifies that each registered saga matches **exactly one** `ISagaStore` (`ISagaStore.CanStore(sagaType)`).

## Execution Lifecycle, Concurrency, and Retries

For each incoming message:

1. The correlation extractor computes `CorrelationId` (must be non-empty, `<= 128` characters, and contain no control characters; otherwise `MessageRejectedException` is thrown).
2. `ISagaStore.Load<TData>` loads any existing `SagaInstance<TData>`.
3. **Tenant metadata consistency guard:**
   - When creating a new instance, `SagaInstance.TenantId` captures `envelope.TenantId`.
   - When loading an existing instance, `!string.Equals(instance.TenantId, envelope.TenantId, StringComparison.Ordinal)` (matching `null == null`) throws `MessageRejectedException("Saga tenant does not match.")`, logs Warning `3403` without logging the tenant value, and dead-letters as `rejected`.
   - **`TenantId` is informational metadata consistency checking, not authorization.** Correlation IDs must still be globally unique per saga (`(SagaName, CorrelationId)` is the unique key).
4. **State transition evaluation:**
   - Instance does not exist and event calls `StartsSaga()` → new instance starts in `SagaStates.Initial` (`IsNew = true`).
   - Instance exists and `instance.State` is in `InStates(...)` → handler runs.
   - Otherwise the event is unexpected (including when `StartsSaga()` lacks `InStates` and arrives for an existing instance, or when an instance is already `completed`):
     - `SagaUnexpectedEventBehavior.Fault` (default) → throws `SagaEventNotAllowedException` (`Permanent` → dead-lettered).
     - `SagaUnexpectedEventBehavior.Ignore` → logs Information `3401` and returns to ACK without modifying state.
5. **Persistence & optimistic concurrency:**
   - After `Handle(...)` completes, `Insert` or `Update` serializes `TData` as UTF-8 JSON (`JsonSerializerDefaults.Web`). Payloads exceeding `1 MiB` (`1,048,576` bytes) throw `SagaDataTooLargeException` (`Permanent` → dead-lettered).
   - Concurrent inserts/updates throw `SagaConcurrencyException` (`Transient`).
   - **Automatic retry floor:** Unless `ConfigureEndpoint<TSaga>` explicitly sets `Retry` or `RetryPolicy`, saga endpoints automatically receive `MaxAttempts = max(DefaultRetry.MaxAttempts, 5)` so optimistic concurrency conflicts retry cleanly. Explicitly configuring `Retry.MaxAttempts = 1` on a saga endpoint logs Warning `3402` at startup.
6. **Metrics:** Emits counter `aster.messaging.saga.transitions` tagged with `saga` and `outcome` (`started`, `transitioned`, `completed`, `ignored`, `faulted`).

## Completed Saga Cleanup Note

When a completed saga instance is later removed by persistence cleanup (once `ISagaCleanupStore` and `AddAsterSagaStore<TDbContext>` are enabled with `CompletedSagaRetention`), any late message arriving afterward with `StartsSaga()` will create a fresh saga instance for that correlation ID because no prior row remains.
