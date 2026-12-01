# Mediator (`Aster.Mediator`)

`Aster.Mediator` provides in-process request/response dispatch, sequential or parallel polymorphic notifications, and ordered pipeline behaviors using `Microsoft.Extensions.DependencyInjection`.

## Contracts

- **Requests with a response:** implement `IRequest<TResponse>` and `IRequestHandler<TRequest, TResponse>`.
- **Requests without a meaningful response:** implement `IRequest` (which inherits `IRequest<Unit>`) and `IRequestHandler<TRequest>`.
- **Notifications:** implement `INotification` and `INotificationHandler<TNotification>`.
- **Pipeline behaviors:** implement `IPipelineBehavior<TRequest, TResponse>` (`Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)`).

Dispatch interfaces are split between `ISender` (`Send<TResponse>`), `IPublisher` (`Publish`), and the combined `IMediator`.

## Registration and Lifetimes

Configure `Aster.Mediator` via `services.AddAsterMediator(options => ...)`:

```csharp
services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<CreateOrderHandler>();
    options.MediatorLifetime = ServiceLifetime.Scoped;          // Scoped or Transient (Singleton throws)
    options.HandlerLifetime = ServiceLifetime.Transient;        // Transient, Scoped, or Singleton
    options.NotificationPublishStrategy = NotificationPublishStrategy.Sequential;
    options.AddOpenBehavior(typeof(ValidationBehavior<,>));
    options.AddBehavior<CreateOrderAuditBehavior>();
});
```

### Lifetime Rules

- `MediatorLifetime` defaults to `ServiceLifetime.Scoped` and permits `Scoped` or `Transient`. Setting `ServiceLifetime.Singleton` throws `ArgumentException` because handlers and behaviors commonly depend on scoped services (such as EF Core `DbContext`).
- Calling `AddAsterMediator` more than once on the same `IServiceCollection` throws `InvalidOperationException`.
- Only handlers discovered during `AddAsterMediator` assembly scanning (or emitted by `Aster.Mediator.SourceGenerator`) are dispatched; handlers added manually to `IServiceCollection` outside `AddAsterMediator` are not used.

## Validation Rules

- **Duplicate request handlers:** two concrete handlers implementing `IRequestHandler<TRequest, TResponse>` for the same `(TRequest, TResponse)` pair fail startup with `InvalidOperationException`.
- **Open generic handlers:** open generic request or notification handlers are skipped during scanning (see `ASTER1003` when using the source generator).
- **Open generic behaviors:** `AddOpenBehavior(typeof(...))` validates at registration time that all generic parameters of the open behavior class can be inferred from `IPipelineBehavior<TRequest, TResponse>`.
- **Duplicate assemblies or behaviors:** ignored while preserving first registration order.

## Notifications

`IPublisher.Publish` dispatches polymorphically by the notification's runtime type:

- Any registered handler whose `TNotification` is assignable from the runtime type is invoked.
- If a single handler class implements multiple matching `INotificationHandler<T>` interfaces (for example a base interface and a derived interface), the uniquely most specific interface is invoked once. If multiple equally specific interfaces match with no unique winner, `Publish` throws `InvalidOperationException`.
- `NotificationPublishStrategy.Sequential` (default) invokes handlers in deterministic `Type.FullName` ordinal order and stops on the first exception; synchronous handlers complete without allocating an async state machine until the first asynchronously yielding handler.
- `NotificationPublishStrategy.Parallel` invokes every handler concurrently and aggregates all failures into `AggregateException`.

## Hot-Path Dispatch and `ExecutionContext` Isolation

- `Mediator.Send` and `Mediator.Publish` remain `async` (`Task`-returning) methods so `AsyncLocal<T>` and `Activity.Current` changes made inside synchronous behaviors or handlers never leak back to the caller.
- When zero behaviors match a request, `RequestDispatcher<TRequest, TResponse>` calls the resolved handler directly with no pipeline wrapper allocation.
- When `N` behaviors match (`1 <= N <= 16`), `PipelineInvocation<TRequest, TResponse>` allocates a single immutable invocation object per `Send` plus one lazily created `RequestHandlerDelegate<TResponse>` per tier (instead of per-tier closure objects). Pipelines deeper than 16 tiers fall back to `PipelineFrame<TRequest, TResponse>`.
- `MediatorDispatchCache` stores built dispatchers directly in a `ConcurrentDictionary` after first initialization (using temporary `Lazy<>` coordination only on first build).

For zero-reflection startup handler discovery and dispatcher instantiation, pair with `Aster.Mediator.SourceGenerator` in [Source Generators](source-generators.md).
