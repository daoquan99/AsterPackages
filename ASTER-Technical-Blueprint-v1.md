# ASTER .NET Ecosystem --- Technical Blueprint

**Version:** 1.0-draft\
**Date:** 2026-11-29\
**Status:** Architecture baseline for implementation\
**Working brand:** ASTER (not trademark or NuGet-name clearance)\
**Proposed license:** Apache-2.0 for original ASTER source code

------------------------------------------------------------------------

## 0. Executive decision

ASTER is a modular .NET developer ecosystem with three independent
product pillars:

1.  **ASTER Mediator** --- in-process request/response, command/query
    dispatch, notifications and pipeline behaviors.
2.  **ASTER Mapping** --- convention-based and explicit object mapping,
    nested/collection mapping, custom converters and configuration
    validation.
3.  **ASTER Messaging** --- transport-neutral messaging abstractions,
    RabbitMQ first, additional transports later, durable outbox/inbox,
    retry, dead-lettering, request/reply and eventually saga/scheduling.

Shared infrastructure packages provide common abstractions,
dependency-injection registration, diagnostics and testing support.

### Product principles

-   Free to use, no license key, no telemetry gate, no runtime license
    validation.
-   Original implementation. Do not copy source code from MassTransit,
    MediatR, AutoMapper, Wolverine or other projects.
-   Apache-2.0 is the proposed license for original ASTER code.
    Third-party dependencies retain their own licenses.
-   Native `Microsoft.Extensions.DependencyInjection` integration. Do
    not require Autofac or another third-party container.
-   Multi-transport architecture from day one, but implement transports
    incrementally.
-   Explicit transaction boundaries. Do not imply distributed ACID
    transactions across SQL Server and RabbitMQ.
-   At-least-once delivery plus idempotent consumers. Do not claim
    exactly-once processing.
-   Public APIs must be small, coherent, cancellation-aware and
    versioned.
-   Performance must be measured with benchmarks; do not optimize based
    on intuition alone.
-   Runtime reflection is allowed during startup/configuration, not
    repeated on every dispatch when a compiled/cached delegate can be
    used.
-   A package is independently usable. Installing Mediator must not pull
    in RabbitMQ, EF Core or Mapping.

### Scope and non-goals for v1

**In scope** - .NET libraries, NuGet packaging, docs, tests and
samples. - Mediator request/response, notifications and pipeline
behaviors. - Mapping configuration, convention mapping and compiled
mapping delegates. - Messaging abstractions, in-memory transport for
tests, RabbitMQ transport. - SQL Server EF Core Outbox/Inbox with
multiple module DbContexts mapping shared messaging tables. - Retry,
redelivery, DLQ, publisher confirms, consumer acknowledgement,
OpenTelemetry hooks. - Modular Monolith reference sample.

**Not in v1** - A visual dashboard. - A cloud-hosted control plane. - A
proprietary broker. - A universal transaction spanning several
DbContexts or SQL Server plus RabbitMQ. - A claim of exactly-once
delivery. - Full saga state-machine designer, scheduler and every broker
adapter. - Automatic source generation for all mapping and mediator
registrations (planned later).

------------------------------------------------------------------------

## 1. Runtime and support policy

### Target frameworks

Initial package target frameworks:

``` xml
<TargetFrameworks>net8.0;net10.0;net11.0</TargetFrameworks>
```

Do not target `net9.0` by default. Revisit only if a concrete consumer
requirement justifies it.

**Important lifecycle note (2026-11-29):** - .NET 8 and .NET 9 reached
end of support on 2026-11-10. - .NET 10 is LTS and currently the
recommended production baseline. - .NET 11 is STS and suitable for
consumers who deliberately choose the latest runtime. - ASTER may retain
`net8.0` compile compatibility, but must label it compatibility-only
while the Microsoft runtime itself is out of support. ASTER cannot
provide Microsoft runtime security servicing.

References: -
https://dotnet.microsoft.com/en-us/platform/support/policy -
https://learn.microsoft.com/en-us/dotnet/core/releases-and-support

### Language and API compatibility

-   Public source must remain compatible with the lowest supported
    target.
-   Prefer C# 12 syntax in shared source unless a target-specific
    partial implementation is necessary.
-   Enable nullable reference types and implicit usings.
-   Do not expose .NET 11-only types in APIs shared with `net8.0`.
-   Use `CancellationToken` on all potentially blocking I/O and dispatch
    APIs.
-   Use `ValueTask` only where measurement or allocation patterns
    justify it; default to `Task`.
-   Avoid exposing third-party transport or EF types in Core
    abstractions.

### Package versioning

Use Semantic Versioning: - `0.x`: pre-release API may change. - `1.0.0`:
stable public API after API review and compatibility tests. - Breaking
public API changes require a major version. - Keep package versions
synchronized initially; split versions only when release automation and
dependency compatibility are mature.

Use `Directory.Packages.props` for central package management. Do not
hardcode unverified latest dependency versions in source files. Pin
stable package versions after checking their official release and
target-framework compatibility.

------------------------------------------------------------------------

## 2. Product and package catalogue

### Shared foundation

  -----------------------------------------------------------------------------
  Package                       Responsibility          Must not depend on
  ----------------------------- ----------------------- -----------------------
  `Aster.Abstractions`          Shared minimal          Messaging transports,
                                primitives, diagnostics EF Core, Mapping
                                tags and common         
                                contracts only where    
                                genuinely shared        

  `Aster.DependencyInjection`   Small DI helpers only   RabbitMQ, EF Core
                                if they are shared by   
                                multiple products       

  `Aster.Testing`               Common test utilities   Production transport
                                where useful            implementations
  -----------------------------------------------------------------------------

Avoid turning `Aster.Abstractions` into a dumping ground. A
package-specific abstraction belongs to its product package.

### Mediator

  -----------------------------------------------------------------------
  Package                             Responsibility
  ----------------------------------- -----------------------------------
  `Aster.Mediator`                    Sender, mediator, request/response,
                                      notification, handlers, pipeline
                                      behaviors

  `Aster.Mediator.SourceGenerator`    Optional compile-time
                                      registration/dispatch generation in
                                      a later phase
  -----------------------------------------------------------------------

### Mapping

  -----------------------------------------------------------------------
  Package                             Responsibility
  ----------------------------------- -----------------------------------
  `Aster.Mapping`                     Mapping configuration, convention
                                      mapping, compiled delegates,
                                      validation

  `Aster.Mapping.SourceGenerator`     Optional compile-time mapping
                                      generation in a later phase
  -----------------------------------------------------------------------

### Messaging

  --------------------------------------------------------------------------------
  Package                                      Responsibility
  -------------------------------------------- -----------------------------------
  `Aster.Messaging.Abstractions`               Message contracts, envelope,
                                               consumer/publisher interfaces,
                                               transport-neutral endpoint models

  `Aster.Messaging`                            Bus runtime, endpoint registry,
                                               consumer activation, dispatch
                                               pipeline, DI registration

  `Aster.Messaging.Transport.Abstractions`     Transport provider contracts and
                                               capability model

  `Aster.Messaging.Transport.InMemory`         Deterministic in-memory transport
                                               for tests and local development

  `Aster.Messaging.Transport.RabbitMQ`         RabbitMQ.Client adapter

  `Aster.Messaging.Persistence.Abstractions`   Outbox/inbox store contracts and
                                               persistence models

  `Aster.Messaging.Persistence.EFCore`         EF Core model configuration and
                                               DbContext integration

  `Aster.Messaging.Persistence.SqlServer`      SQL Server schema, atomic claim
                                               SQL, migrations and SQL-specific
                                               operations

  `Aster.Messaging.OpenTelemetry`              ActivitySource, Meter and
                                               tracing/metrics integration

  `Aster.Messaging.Testing`                    Test harness, consumer test helpers
                                               and transport contract test
                                               utilities
  --------------------------------------------------------------------------------

### Dependency graph

``` text
Aster.Abstractions
  ├── Aster.Mediator
  ├── Aster.Mapping
  └── Aster.Messaging.Abstractions
        ├── Aster.Messaging
        │     └── Aster.Messaging.Transport.Abstractions
        │            ├── Aster.Messaging.Transport.InMemory
        │            └── Aster.Messaging.Transport.RabbitMQ
        └── Aster.Messaging.Persistence.Abstractions
              └── Aster.Messaging.Persistence.EFCore
                    └── Aster.Messaging.Persistence.SqlServer

Aster.Messaging.OpenTelemetry -> Aster.Messaging abstractions/runtime
Aster.Messaging.Testing -> Aster.Messaging + InMemory transport
```

**Dependency rule:** Core abstractions never reference a concrete
transport. RabbitMQ adapter never references module business assemblies.
EF Core provider never references RabbitMQ. Mediator and Messaging
remain separate products.

------------------------------------------------------------------------

## 3. Solution structure

``` text
aster/
├── AGENTS.md
├── README.md
├── LICENSE
├── NOTICE
├── CODE_OF_CONDUCT.md
├── CONTRIBUTING.md
├── Directory.Build.props
├── Directory.Build.targets
├── Directory.Packages.props
├── global.json
├── NuGet.config
├── .editorconfig
├── .gitignore
├── docs/
│   ├── architecture/
│   │   ├── overview.md
│   │   ├── package-dependencies.md
│   │   ├── messaging-lifecycle.md
│   │   ├── delivery-semantics.md
│   │   ├── outbox-inbox.md
│   │   ├── multi-transport.md
│   │   ├── mediator.md
│   │   └── mapping.md
│   ├── adr/
│   │   ├── ADR-001-package-boundaries.md
│   │   ├── ADR-002-target-frameworks.md
│   │   ├── ADR-003-license-and-clean-room.md
│   │   ├── ADR-004-multi-transport.md
│   │   ├── ADR-005-message-envelope.md
│   │   ├── ADR-006-delivery-semantics.md
│   │   ├── ADR-007-outbox-schema.md
│   │   ├── ADR-008-multiple-dbcontexts.md
│   │   ├── ADR-009-consumer-inbox.md
│   │   ├── ADR-010-di-and-lifetimes.md
│   │   ├── ADR-011-mediator-boundary.md
│   │   ├── ADR-012-mapping-engine.md
│   │   ├── ADR-013-retry-and-dlq.md
│   │   └── ADR-014-observability.md
│   ├── api/
│   │   ├── messaging-api.md
│   │   ├── mediator-api.md
│   │   └── mapping-api.md
│   ├── implementation/
│   │   ├── phase-plan.md
│   │   ├── test-strategy.md
│   │   └── release-process.md
│   └── prompts/
│       └── codex-phases.md
├── src/
│   ├── Foundation/
│   │   ├── Aster.Abstractions/
│   │   └── Aster.DependencyInjection/
│   ├── Mediator/
│   │   ├── Aster.Mediator/
│   │   └── Aster.Mediator.SourceGenerator/
│   ├── Mapping/
│   │   ├── Aster.Mapping/
│   │   └── Aster.Mapping.SourceGenerator/
│   └── Messaging/
│       ├── Aster.Messaging.Abstractions/
│       ├── Aster.Messaging/
│       ├── Aster.Messaging.Transport.Abstractions/
│       ├── Aster.Messaging.Transport.InMemory/
│       ├── Aster.Messaging.Transport.RabbitMQ/
│       ├── Aster.Messaging.Persistence.Abstractions/
│       ├── Aster.Messaging.Persistence.EFCore/
│       ├── Aster.Messaging.Persistence.SqlServer/
│       ├── Aster.Messaging.OpenTelemetry/
│       └── Aster.Messaging.Testing/
├── samples/
│   ├── Mediator.Sample/
│   ├── Mapping.Sample/
│   └── ModularMonolith.Sample/
├── tests/
│   ├── Unit/
│   ├── Architecture/
│   ├── Contract/
│   ├── Integration/
│   │   ├── RabbitMQ/
│   │   └── SqlServer/
│   ├── Compatibility/
│   └── Benchmarks/
└── eng/
    ├── scripts/
    └── pipelines/
```

Do not create every project empty on day one. Create the repository
layout and projects phase by phase. Keep the actual solution buildable
after every phase.

------------------------------------------------------------------------

## 4. Architecture overview

### 4.1 Layers

1.  **Application layer** uses `Aster.Mediator` for in-process use cases
    and Messaging abstractions only when a real integration boundary
    exists.
2.  **Domain layer** has no dependency on ASTER infrastructure packages.
    Domain events may be raised internally but are not automatically
    published to a broker.
3.  **Infrastructure layer** implements persistence, external
    integrations and module-specific outbox registration.
4.  **Host** composes modules, transports, consumers, endpoint topology
    and hosted services.

### 4.2 Modular Monolith boundary

For the reference sample: - Each module owns its `DbContext`, migrations
and tables. - Modules may share one physical SQL Server database and
connection string. - Each module owns its transaction boundary. - A
module must not query another module's DbContext directly. -
Cross-module communication uses public integration contracts and message
handlers. - A shared messaging schema is owned by the Messaging schema
migration context. - Each module DbContext maps shared Outbox/Inbox
tables but excludes them from its own migrations. - One module's
`SaveChangesAsync` persists its business changes and its Outbox rows in
one database transaction.

**Important:** Multiple DbContexts pointing to the same database do not
automatically share a transaction. If a use case uses two DbContexts, it
is not atomic merely because the connection strings match. Cross-context
transactions require deliberate shared `DbConnection`/`DbTransaction`
coordination and are not the default architecture. Prefer one owning
module per transaction.

EF Core transaction reference:
https://learn.microsoft.com/en-us/ef/core/saving/transactions

------------------------------------------------------------------------

## 5. Messaging design

### 5.1 Transport-neutral message envelope

Do not serialize CLR assembly-qualified names. Message identity must be
stable across services and deployments.

``` csharp
public sealed record MessageEnvelope(
    string MessageId,
    string MessageType,
    int SchemaVersion,
    string ContentType,
    DateTimeOffset CreatedAtUtc,
    string? CorrelationId,
    string? CausationId,
    string? TraceParent,
    string? TenantId,
    string? PartitionKey,
    IReadOnlyDictionary<string, string> Headers,
    ReadOnlyMemory<byte> Body);
```

Contract identity is explicit:

``` csharp
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct)]
public sealed class AsterMessageAttribute(
    string name,
    int version = 1) : Attribute
{
    public string Name { get; } = name;
    public int Version { get; } = version;
}

[AsterMessage("orders.order-created", 1)]
public sealed record OrderCreated(Guid OrderId, decimal Total);
```

Use `System.Text.Json` as the initial default serializer. Serializer is
replaceable through an abstraction. Treat event contracts as public
APIs: additive changes are preferred; breaking changes require a new
version.

### 5.2 Core public contracts

Illustrative API baseline; implementation may refine signatures before
1.0, but changes must be documented in ADRs.

``` csharp
public interface IConsumer<in TMessage>
{
    Task Consume(ConsumeContext<TMessage> context);
}

public interface IPublishEndpoint
{
    Task Publish<TMessage>(
        TMessage message,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default);
}

public interface ISendEndpoint
{
    Task Send<TMessage>(
        TMessage message,
        SendOptions? options = null,
        CancellationToken cancellationToken = default);
}

public interface ISendEndpointProvider
{
    ValueTask<ISendEndpoint> GetSendEndpoint(
        EndpointAddress address,
        CancellationToken cancellationToken = default);
}

public interface IMessageBusProvider
{
    IPublishEndpoint GetPublishEndpoint(string transportName);
    ISendEndpointProvider GetSendEndpointProvider(string transportName);
}

public abstract class ConsumeContext
{
    public abstract MessageEnvelope Envelope { get; }
    public abstract CancellationToken CancellationToken { get; }
    public abstract IPublishEndpoint PublishEndpoint { get; }
    public abstract ISendEndpointProvider SendEndpointProvider { get; }
}

public abstract class ConsumeContext<TMessage> : ConsumeContext
{
    public abstract TMessage Message { get; }
}
```

Do not expose RabbitMQ `IConnection`, `IChannel`, delivery tags or
`BasicProperties` in public transport-neutral APIs.

### 5.3 Multi-transport registration API

``` csharp
services.AddAsterMessaging(messaging =>
{
    messaging.AddTransport<RabbitMqTransport>("rabbit", transport =>
    {
        transport.ConnectionString(configuration["RabbitMQ:Uri"]!);
        transport.PublisherConfirms = true;
        transport.AutomaticRecovery = true;
    });

    messaging.AddTransport<InMemoryTransport>("memory");

    messaging.UseDefaultTransport("rabbit");

    messaging.AddConsumer<OrderCreatedConsumer>();

    messaging.ConfigureEndpoint<OrderCreatedConsumer>(endpoint =>
    {
        endpoint.Name = "inventory.order-created";
        endpoint.Transport = "rabbit";
        endpoint.PrefetchCount = 16;
        endpoint.ConcurrentMessageLimit = 8;
        endpoint.Durable = true;
    });
});
```

The concrete extension method names may be adjusted for idiomatic C#,
but preserve these design rules: - Named transports are explicit. -
Default transport is explicit. - A consumer endpoint is explicitly bound
to a transport. - Do not silently broadcast to every configured
transport. - Transport-specific settings live in adapter packages. -
`ConfigureEndpoints` may infer conventional endpoint names, but the
resolved topology must be inspectable and overridable.

### 5.4 Transport abstraction

Define transport capabilities rather than pretending every broker
behaves identically.

Core concepts: - `IMessageTransport` - `ITransportPublisher` -
`ITransportConsumer` - `IEndpointProvisioner` - `ITransportConnection` -
`ITransportCapabilities` - `TransportAddress` - `EndpointDefinition` -
`TransportPublishResult`

Capabilities include: - publisher confirms - delayed delivery - native
dead-lettering - sessions/ordering - partitioning - transactions - max
payload size - consumer concurrency semantics - header constraints

A feature that a transport cannot support must either: 1. use a
documented ASTER-level emulation with clearly stated semantics, or 2.
fail during startup/configuration with a useful unsupported-capability
exception.

Do not silently weaken guarantees.

### 5.5 Initial transports

**InMemory** - Deterministic and suitable for tests. - Must support the
same core contract tests as real adapters. - Not durable; clearly label
this limitation. - Avoid using it as a production replacement for
RabbitMQ.

**RabbitMQ** - Use RabbitMQ.Client 7 API. - Long-lived connection. -
Channels are not shared concurrently without synchronization; preferably
use a channel-per-publisher worker and channel-per-consumer worker. -
Manual acknowledgements. - Publisher confirms enabled. - Persistent
messages and durable topology by default for production endpoints. -
Mandatory publishing and returned-message handling must be tested; a
positive publisher confirm alone does not prove a message was routable
to a queue. - Consumer prefetch and concurrency are separately
configurable. - Connection recovery must handle both recovery after a
previously successful connection and retry when the initial connection
cannot be established. - Copy the received body to owned memory before
asynchronous processing when required by RabbitMQ.Client memory-safety
guidance. - Do not claim broker transaction semantics are equivalent to
SQL transactions.

RabbitMQ guide:
https://www.rabbitmq.com/client-libraries/dotnet-api-guide

### 5.6 Delivery semantics

ASTER v1 guarantees: - Outbox: durable intent to publish committed with
the owning module's business transaction. - Publisher: at-least-once
publication attempt. - Consumer: at-least-once delivery from broker. -
Inbox: deduplication of successfully committed processing by
`(ConsumerName, TransportName, MessageId)`. - End-to-end:
effectively-once business effect only when the consumer's side effects
are inside the Inbox transaction and any external side effects are
separately idempotent/outboxed.

ASTER must never market this as exactly-once delivery.

### 5.7 Request/reply

Keep in-process request/response in `Aster.Mediator`. Broker
request/reply is a separate later feature
(`IRequestClient<TRequest,TResponse>`) with: - correlation ID - reply
destination - timeout - cancellation behavior - response
contract/version - late-response handling - no assumption that the
remote operation is rolled back on timeout.

Do not include broker request/reply in the first messaging release.

------------------------------------------------------------------------

## 6. Transactional Outbox and Inbox

### 6.1 Schema

Use a dedicated `messaging` schema.

**OutboxMessages** - `Id uniqueidentifier` primary key -
`MessageType nvarchar(256)` - `SchemaVersion int` -
`ContentType nvarchar(128)` - `Payload nvarchar(max)` initially for
JSON - `Headers nvarchar(max)` JSON - `CreatedAtUtc datetime2` -
`CorrelationId nvarchar(128) null` - `CausationId nvarchar(128) null` -
`TraceParent nvarchar(256) null` - `TenantId nvarchar(128) null` -
`PartitionKey nvarchar(256) null`

**OutboxDeliveries** - `Id uniqueidentifier` primary key -
`OutboxMessageId uniqueidentifier` FK - `TransportName nvarchar(128)` -
`Destination nvarchar(512)` - `RoutingKey nvarchar(256) null` -
`Status tinyint` (`Pending`, `Leased`, `Published`, `DeadLettered`) -
`AttemptCount int` - `NextAttemptAtUtc datetime2` -
`LeaseToken uniqueidentifier null` - `LeaseUntilUtc datetime2 null` -
`PublishedAtUtc datetime2 null` - `DeadLetteredAtUtc datetime2 null` -
`LastError nvarchar(4000) null` - Unique constraint on the intended
delivery identity, e.g. `(OutboxMessageId, TransportName, Destination)`.

**InboxMessages** - `ConsumerName nvarchar(200)` -
`TransportName nvarchar(128)` - `MessageId nvarchar(128)` -
`MessageType nvarchar(256)` - `ProcessedAtUtc datetime2` - Composite
primary key `(ConsumerName, TransportName, MessageId)`.

Add indexes for: - claimable deliveries
`(Status, NextAttemptAtUtc, LeaseUntilUtc, CreatedAtUtc)` - cleanup by
published/processed timestamps - foreign key from deliveries to
messages.

Do not put the entire message lifecycle in one `OutboxMessages` status
if one event can have multiple transport destinations. Each delivery
needs its own state.

### 6.2 Multiple DbContext model

Provide shared EF entities and model-builder extensions: -
`ConfigureAsterOutboxEntities(excludeFromMigrations: true)` -
`ConfigureAsterInboxEntities(excludeFromMigrations: true)`

Each module DbContext maps the same `messaging.OutboxMessages`,
`messaging.OutboxDeliveries` and, where needed,
`messaging.InboxMessages` tables. Module migrations exclude these shared
tables.

A dedicated `AsterMessagingSchemaDbContext` owns creation and migration
of messaging tables. It is not a business DbContext.

### 6.3 Explicit typed Outbox publisher

Avoid an ambient "guess which DbContext is current" design. It is
ambiguous when a scope has multiple DbContexts.

``` csharp
public interface IOutboxPublisher<TDbContext>
    where TDbContext : DbContext
{
    Task EnqueueAsync<TMessage>(
        TMessage message,
        OutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default);
}
```

`EnqueueAsync` adds OutboxMessage and OutboxDelivery entities to the
selected DbContext but does **not** call `SaveChanges`. The application
calls its module DbContext `SaveChangesAsync`, which commits business
data and Outbox rows in the same transaction.

Example:

``` csharp
public sealed class CreateOrderHandler(
    OrdersDbContext db,
    IOutboxPublisher<OrdersDbContext> outbox)
{
    public async Task<Guid> Handle(
        CreateOrder command,
        CancellationToken ct)
    {
        var order = Order.Create(command.CustomerId);
        db.Orders.Add(order);

        await outbox.EnqueueAsync(
            new OrderCreated(order.Id, order.Total),
            cancellationToken: ct);

        await db.SaveChangesAsync(ct);
        return order.Id;
    }
}
```

The default must be explicit. A direct broker publisher may exist for
non-transactional messages, but it must not be confused with the
transactional Outbox API.

### 6.4 Outbox dispatcher

SQL Server adapter implements atomic claiming using a short database
transaction and an atomic `UPDATE ... OUTPUT` statement. Use an
appropriate locking pattern such as `UPDLOCK` + `READPAST` + row-level
locking, and account for `READ_COMMITTED_SNAPSHOT` with the required
locking hint. Validate the exact SQL against supported SQL Server
versions and isolation settings.

Claim fields: - Set `Status = Leased`. - Assign a fresh `LeaseToken` per
claimed delivery. - Set `LeaseUntilUtc`. - Return the claimed rows and
lease token.

Every completion/failure update must include
`Id + LeaseToken + Status = Leased`. A stale worker must not update a
delivery after another worker has reclaimed it.

Dispatcher lifecycle: 1. Claim a small batch. 2. Publish each delivery
through its named transport. 3. Await transport confirmation and handle
unroutable returns where supported. 4. Mark Published using the matching
lease token. 5. On transient failure, schedule bounded exponential
backoff with jitter. 6. On permanent failure or retry exhaustion, mark
DeadLettered and emit diagnostics. 7. Release or allow lease expiry on
graceful shutdown. 8. Do not hold a SQL transaction open while waiting
for the broker.

Lease duration must be configured based on batch size and publish
latency. Renew leases for long-running batches or use smaller batches.
Use database UTC time for lease comparisons.

### 6.5 Inbox consumer transaction

Consumer flow: 1. Deserialize and validate envelope. 2. Create a DI
scope per message. 3. Begin transaction on the consumer module's
DbContext. 4. Insert Inbox row with unique key. 5. Execute handler. 6.
Save handler business changes and any outgoing Outbox rows. 7. Commit.
8. ACK broker.

On unique-key conflict for the Inbox key, roll back and ACK as a
duplicate. On handler failure, roll back so the Inbox row is not
committed; route to retry/redelivery policy. Do not hot-loop with
immediate requeue.

If a handler causes an external side effect (email, HTTP call, payment
gateway), the Inbox transaction cannot make that external effect atomic.
Use an outgoing Outbox or an idempotency key at the external provider.

### 6.6 Retention and cleanup

Provide configurable retention: - Published Outbox messages and
deliveries retained for an operationally configurable period. -
Processed Inbox rows retained long enough to cover the maximum
redelivery/replay horizon. - Dead-lettered messages retained until
explicitly resolved or archived. - Cleanup is batched, observable and
never deletes pending/leased records. - Do not enable aggressive cleanup
by default.

------------------------------------------------------------------------

## 7. Retry, redelivery and dead-letter design

Separate these concepts:

-   **Immediate retry:** retry handler in the same delivery pipeline;
    only for short transient failures and tightly bounded attempts.
-   **Delayed redelivery:** return message to broker-managed retry path
    after a delay.
-   **Dead-letter:** move poison/permanent/exhausted message to a
    durable failure destination.

Core policy abstractions: - `IRetryPolicy` - `IRedeliveryPolicy` -
`IErrorClassifier` - `DeadLetterOptions`

Policy options: - maximum attempts - initial delay - max delay -
exponential factor - jitter - retryable exception classifier - permanent
exception classifier - timeout

RabbitMQ implementation may use retry queues with TTL and dead-letter
exchange or a separately selected delayed-message capability. Do not
assume a plugin is installed. Topology must be declared idempotently and
names must be deterministic.

Never requeue a failing message indefinitely without delay. Preserve
original message ID and record attempt metadata in headers/envelope.

------------------------------------------------------------------------

## 8. Mediator design

### 8.1 Scope

Mediator is in-process only. It does not depend on Messaging or a
broker.

### 8.2 Public contracts

``` csharp
public interface IRequest<out TResponse> { }
public interface IRequest : IRequest<Unit> { }

public interface IRequestHandler<in TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    Task<TResponse> Handle(TRequest request, CancellationToken ct);
}

public interface IRequestHandler<in TRequest>
    : IRequestHandler<TRequest, Unit>
    where TRequest : IRequest
{
}

public interface INotification { }

public interface INotificationHandler<in TNotification>
    where TNotification : INotification
{
    Task Handle(TNotification notification, CancellationToken ct);
}

public interface ISender
{
    Task<TResponse> Send<TResponse>(
        IRequest<TResponse> request,
        CancellationToken ct = default);
}

public interface IPublisher
{
    Task Publish(
        INotification notification,
        CancellationToken ct = default);
}

public interface IMediator : ISender, IPublisher { }

public delegate Task<TResponse> RequestHandlerDelegate<TResponse>();

public interface IPipelineBehavior<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    Task<TResponse> Handle(
        TRequest request,
        RequestHandlerDelegate<TResponse> next,
        CancellationToken ct);
}
```

`Unit` is a small value type in `Aster.Mediator`.

### 8.3 Behavior

-   Register handlers using explicit registration or assembly scanning.
-   Resolve handlers from the current DI scope.
-   Default handler and behavior lifetime: transient; mediator can be
    scoped.
-   Build/cache dispatch delegates during startup or first resolution;
    do not reflect for every request.
-   Behavior order is deterministic: first registered is outermost. Test
    and document.
-   Notification handlers execute sequentially by default. Parallel
    notification dispatch is opt-in because handler side effects and
    DbContext usage may not be thread-safe.
-   Exceptions propagate; do not silently swallow.
-   CancellationToken is passed through every layer.
-   Optional stream requests and source-generated registration are later
    phases.

### 8.4 Registration API

``` csharp
services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<CreateOrder>();
    options.AddOpenBehavior(typeof(LoggingBehavior<,>));
    options.AddBehavior<ValidationBehavior<CreateOrder, Guid>>();
});
```

Avoid registering all handlers from every loaded assembly by default.
Explicit assembly registration keeps startup deterministic.

------------------------------------------------------------------------

## 9. Mapping design

### 9.1 Scope

Provide a mapping library inspired by common AutoMapper workflows, but
independently designed and implemented.

### 9.2 Public API

``` csharp
public interface IMapper
{
    TDestination Map<TSource, TDestination>(TSource source);

    TDestination Map<TDestination>(object source);

    TDestination Map<TSource, TDestination>(
        TSource source,
        TDestination destination);
}
```

Configuration:

``` csharp
services.AddAsterMapping(config =>
{
    config.CreateMap<CreateOrderRequest, Order>()
        .ForMember(
            destination => destination.CustomerName,
            options => options.MapFrom(source => source.Name))
        .Ignore(destination => destination.Id);

    config.CreateMap<Order, OrderResponse>();
});
```

### 9.3 v1 behavior

-   Public readable properties by convention.
-   Explicit member mapping and ignore rules.
-   Nested object mapping.
-   Collection and array mapping.
-   Null handling with documented rules.
-   Enum mapping and safe primitive conversions.
-   Custom type converters.
-   Reverse map only when the mapping is unambiguous; do not silently
    infer dangerous reverse mappings.
-   Startup configuration validation.
-   Compile/cache mapping delegates; no repeated reflection per mapped
    object.
-   Clear exception when a map is missing or invalid.
-   No silent lossy numeric conversion by default.

### 9.4 Later features

-   `IQueryable` projection only after a dedicated expression-tree
    design and provider tests.
-   Source generator for AOT/trimming and compile-time errors.
-   Mapping benchmarks against representative DTO graphs.
-   Avoid promising complete AutoMapper API compatibility.

------------------------------------------------------------------------

## 10. Dependency injection and lifetime policy

Use the default `Microsoft.Extensions.DependencyInjection` container.

Rules: - No service locator in application code. - No root-provider
resolution of scoped services. - Hosted services create an
`IServiceScope` per consumed message or unit of work. - Transport
connections may be singleton, but channels are managed according to each
transport's concurrency rules. - Publisher/consumer runtime lifetime
must be documented and tested. - Register options using
`IOptions`/`IOptionsMonitor` where appropriate. - Validate required
configuration at startup. - Do not hide missing registration behind
fallback service resolution. - Avoid duplicate handler registrations
unless explicitly allowed. - Provide diagnostics for duplicate endpoints
and duplicate message contract registrations.

------------------------------------------------------------------------

## 11. Observability and security

### Observability

-   Use `ActivitySource` for publish, send, consume, outbox dispatch and
    retry.
-   Use `Meter` for queue depth if available, pending outbox count,
    publish failures, handler duration, retry count, dead-letter count
    and duplicate count.
-   Use structured `ILogger` logs.
-   Propagate W3C trace context (`traceparent`, `tracestate`) and
    correlation/causation IDs.
-   Never log message payloads by default; allow a carefully controlled
    opt-in scrubbed diagnostic mode.
-   Avoid high-cardinality metric labels such as message IDs, user IDs
    and correlation IDs.

### Security

-   TLS support for transport connections.
-   Credentials from configuration/secret providers; never hardcode
    secrets.
-   No sensitive payload logging.
-   Configurable message size limits.
-   Validate content type and contract type before deserialization.
-   Avoid polymorphic JSON deserialization from arbitrary type names.
-   Explicit allow-list contract registry.
-   Tenant metadata is not authorization. Consumer must validate tenant
    access.
-   Document RabbitMQ permissions and least-privilege setup.

------------------------------------------------------------------------

## 12. Testing strategy

Every feature needs tests at the right level.

### Unit tests

-   envelope serialization and deserialization
-   contract registry
-   mediator dispatch and behavior order
-   mapping conventions and explicit rules
-   retry policy and error classifier
-   endpoint naming and topology model

### Architecture tests

-   Core packages do not reference concrete transports.
-   Mediator does not reference Messaging.
-   Mapping does not reference EF Core.
-   Transport adapters do not reference module assemblies.
-   Public API does not expose RabbitMQ or EF Core types except in
    adapter packages.

### Contract tests

Every transport adapter must pass the same transport contract suite: -
publish/consume - headers - routing - acknowledgement semantics -
cancellation - endpoint lifecycle - duplicate delivery behavior where
applicable - error handling

### Integration tests

Use real SQL Server and RabbitMQ containers in CI: - Outbox atomicity
with business changes. - Two module DbContexts mapping the same
messaging tables. - Concurrent outbox dispatchers do not own the same
live lease. - Stale lease owner cannot mark a reclaimed delivery. -
Broker down then recovery. - Publisher confirm and unroutable return. -
Crash after broker confirm before SQL mark-published creates duplicate,
not loss. - Consumer crash before commit rolls back Inbox and business
data. - Consumer crash after commit before ACK results in duplicate
delivery that Inbox suppresses. - Retry delay and DLQ behavior. -
Cleanup does not delete pending rows.

### Performance tests

-   Mediator throughput and allocations.
-   Mapping throughput and allocations.
-   RabbitMQ publisher throughput under confirms.
-   Consumer throughput at different prefetch/concurrency settings.
-   SQL claim throughput with realistic indexes and multiple workers.
-   Outbox backlog recovery.

No performance claim without reproducible benchmark code and environment
details.

------------------------------------------------------------------------

## 13. Architecture Decision Records (ADRs)

### ADR-001 --- Modular package boundaries

**Decision:** Split Core, Mediator, Mapping, Messaging, transport
adapters and persistence adapters into separate NuGet packages.\
**Reason:** Independent adoption, smaller dependency graphs, easier
maintenance.\
**Consequence:** More projects and release coordination.\
**Rejected:** One large `Aster` package.

### ADR-002 --- Target frameworks

**Decision:** Multi-target `net8.0;net10.0;net11.0`; do not target
`net9.0` by default.\
**Reason:** Preserve .NET 8 binary compatibility while focusing
production guidance on supported .NET 10/11.\
**Consequence:** CI must test each target and package-specific
dependency versions. .NET 8 is compatibility-only because Microsoft
support ended 2026-11-10.

### ADR-003 --- License and clean-room implementation

**Decision:** Original ASTER code under Apache-2.0; third-party
dependencies retain their licenses.\
**Reason:** Commercial use and community contribution without a runtime
license key.\
**Consequence:** Include LICENSE, NOTICE, dependency license inventory
and contribution terms. Never copy source code or substantial
implementation from other frameworks.

### ADR-004 --- Multi-transport architecture

**Decision:** Define transport-neutral contracts and capability
discovery from day one. Ship InMemory and RabbitMQ first.\
**Reason:** Add transports without changing Core.\
**Consequence:** Abstraction design must model capability differences
honestly. Multi-transport does not mean every feature is universal.

### ADR-005 --- Stable message envelope

**Decision:** Use explicit contract name/version and metadata; never use
CLR assembly-qualified type names as wire identity.\
**Reason:** Independent deployment and language/runtime evolution.\
**Consequence:** Maintain contract compatibility and versioning policy.

### ADR-006 --- At-least-once semantics

**Decision:** At-least-once delivery plus Inbox deduplication and
idempotent handlers.\
**Reason:** SQL Server and RabbitMQ cannot share one ordinary atomic
transaction.\
**Consequence:** Duplicates are expected and must be safe. No
exactly-once claim.

### ADR-007 --- Outbox message plus per-destination delivery

**Decision:** Separate immutable `OutboxMessages` from
`OutboxDeliveries`.\
**Reason:** One logical event may have multiple transport destinations
with independent status/retry.\
**Consequence:** More tables and dispatcher logic, but correct
per-destination state.

### ADR-008 --- Multiple DbContexts

**Decision:** Each module DbContext maps shared messaging tables; a
dedicated Messaging schema context owns migrations.\
**Reason:** Preserve module ownership while sharing one physical
database.\
**Consequence:** Each module's business rows and Outbox rows are atomic
only when saved through that same DbContext/transaction. Same connection
string alone does not create cross-context atomicity.

### ADR-009 --- Inbox idempotency

**Decision:** Unique key `(ConsumerName, TransportName, MessageId)`
committed in the same transaction as handler changes.\
**Reason:** Prevent repeat business effects after redelivery.\
**Consequence:** External side effects need their own idempotency/outbox
strategy.

### ADR-010 --- Native DI

**Decision:** Support `Microsoft.Extensions.DependencyInjection`
directly and use scopes per message.\
**Reason:** No third-party container requirement.\
**Consequence:** Generic registration and behavior closure must work
with the built-in container.

### ADR-011 --- Mediator is not the message bus

**Decision:** Keep in-process Mediator independent from distributed
Messaging.\
**Reason:** Different delivery, failure and transaction semantics.\
**Consequence:** Separate APIs and packages; provide optional
integration adapters later.

### ADR-012 --- Mapping engine

**Decision:** Runtime configuration compiled/cached in v1; source
generator later.\
**Reason:** Faster delivery and straightforward debugging first.\
**Consequence:** AOT/trimming support is limited until source generation
exists.

### ADR-013 --- Retry and DLQ

**Decision:** Distinguish immediate retry, delayed redelivery and
dead-lettering.\
**Reason:** Avoid hot loops and infinite requeue.\
**Consequence:** Transport adapters implement their own delay mechanism
under a common policy contract.

### ADR-014 --- Observability

**Decision:** OpenTelemetry-compatible ActivitySource and Meter,
structured logs, W3C trace propagation.\
**Reason:** Production diagnostics without vendor lock-in.\
**Consequence:** Metric cardinality and payload privacy must be
controlled.

------------------------------------------------------------------------

## 14. Implementation roadmap

### Phase 0 --- Repository foundation

Deliver: - repository, solution, build props, central package
management - nullable, analyzers, formatting, deterministic build -
license and contribution files - CI matrix for net8/net10/net11 -
architecture tests scaffold - no product features yet

Exit criteria: - clean restore/build/test on all target frameworks -
dependency graph documented - no warnings treated as errors until
baseline is stable; then enable strict policy

### Phase 1 --- Mediator MVP

Deliver: - request/response and no-response request - notifications -
handlers - pipeline behaviors - explicit assembly scanning - built-in DI
integration - sample and unit tests

Exit criteria: - deterministic behavior ordering - scoped dependency
works - cancellation and exceptions propagate - no reflection on every
Send after dispatch cache is built

### Phase 2 --- Mapping MVP

Deliver: - CreateMap - convention properties - ForMember / Ignore -
nested and collection mapping - custom converters - configuration
validation - cached compiled delegates

Exit criteria: - missing map and invalid config fail clearly - tests for
null, collection, nested and conversion edge cases - benchmarks
included, no unsupported ProjectTo claim

### Phase 3 --- Messaging Core + InMemory

Deliver: - message envelope and contract registry - consumer and
publish/send abstractions - endpoint model - named transport registry -
capability model - in-memory transport - consumer scope/lifecycle -
transport contract tests

Exit criteria: - no RabbitMQ or EF dependency in Core - InMemory passes
the transport contract suite - duplicate endpoint and missing transport
configuration fail at startup

### Phase 4 --- RabbitMQ adapter

Deliver: - RabbitMQ.Client 7 adapter - connection lifecycle/recovery -
channel ownership/concurrency model - exchange/queue/binding
declaration - publish confirms and mandatory return handling - manual
ack/nack - prefetch and concurrency controls - durable topology defaults

Exit criteria: - contract suite passes against real RabbitMQ - broker
restart and initial-connect failure tested - no concurrent unsafe
channel usage

### Phase 5 --- EF Core + SQL Server Outbox/Inbox

Deliver: - persistence abstractions - EF Core entities/model
configuration - shared tables excluded from module migrations -
Messaging schema DbContext/migrations - typed
`IOutboxPublisher<TDbContext>` - atomic SQL Server claim with
per-delivery lease token - publisher dispatcher - inbox transactional
processing - two-module Modular Monolith sample

Exit criteria: - business row and Outbox rows commit/rollback together -
two module DbContexts map the same messaging schema safely - stale
dispatcher cannot update a reclaimed delivery - duplicate delivery does
not duplicate committed business effect - crash-point integration tests
pass

### Phase 6 --- Reliability and observability

Deliver: - retry classifier - exponential backoff + jitter - delayed
redelivery implementation for RabbitMQ - DLQ tooling hooks - cleanup
service - ActivitySource, Meter and structured logs - health checks

Exit criteria: - transient/permanent failures have documented behavior -
no infinite immediate requeue - no sensitive payload logging by
default - metrics avoid high-cardinality labels

### Phase 7 --- Second transport adapter

Choose one based on actual target users: - Azure Service Bus for managed
enterprise messaging, or - Kafka for event streaming/log-based
workloads.

Do not implement both merely to satisfy a checklist. Run the same
transport contract tests and document semantic differences.

### Phase 8 --- Advanced messaging

Deliver incrementally: - broker request/reply - scheduling/delayed
delivery abstraction - saga persistence and orchestration - source
generator for consumer registration/contracts if justified - operational
replay tooling

### Phase 9 --- 1.0 hardening

Deliver: - API review and compatibility baseline - package signing and
SBOM - NuGet release pipeline - docs website - migration guide -
security review - benchmark report - support policy

------------------------------------------------------------------------

## 15. Release and governance

-   Repository license: Apache-2.0.
-   Package metadata includes repository URL, license expression, readme
    and symbols.
-   Sign packages where feasible.
-   Publish SBOM and dependency license report.
-   Use SourceLink and deterministic builds.
-   Protect main branch; require build/test and review.
-   Use conventional commits or an equivalent documented changelog
    policy.
-   Mark prereleases `0.x` or `-preview.N`.
-   Do not call the project production-ready until Phase 5 reliability
    tests pass.
-   Brand ASTER is provisional. Search NuGet package IDs, GitHub
    organizations, domains and trademark databases before public launch.
    An existing project named `Aster.Net` appears in the .NET ecosystem,
    so verify naming and package namespace availability before
    registering `Aster.*`.

------------------------------------------------------------------------

## 16. First consumer experience target

### Mediator

``` csharp
services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<CreateOrder>();
    options.AddOpenBehavior(typeof(LoggingBehavior<,>));
});
```

``` csharp
public sealed record CreateOrder(Guid CustomerId, decimal Total)
    : IRequest<Guid>;

public sealed class CreateOrderHandler
    : IRequestHandler<CreateOrder, Guid>
{
    public Task<Guid> Handle(CreateOrder request, CancellationToken ct)
        => Task.FromResult(Guid.NewGuid());
}
```

``` csharp
var orderId = await sender.Send(
    new CreateOrder(customerId, 125m),
    cancellationToken);
```

### Mapping

``` csharp
services.AddAsterMapping(config =>
{
    config.CreateMap<CreateOrderDto, Order>()
        .ForMember(d => d.CustomerName, o => o.MapFrom(s => s.Name))
        .Ignore(d => d.Id);

    config.CreateMap<Order, OrderResponse>();
});
```

``` csharp
var order = mapper.Map<CreateOrderDto, Order>(dto);
```

### Messaging

``` csharp
services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t =>
        t.ConnectionString(configuration["RabbitMQ:Uri"]!));

    m.UseDefaultTransport("rabbit");
    m.AddConsumer<OrderCreatedConsumer>();
    m.ConfigureEndpoint<OrderCreatedConsumer>(e =>
    {
        e.Name = "inventory.order-created";
        e.Transport = "rabbit";
        e.PrefetchCount = 16;
    });
});
```

### Transactional Outbox

``` csharp
services.AddAsterOutbox<OrdersDbContext>(options =>
{
    options.Schema = "messaging";
    options.DefaultTransport = "rabbit";
});
```

``` csharp
public sealed class CreateOrderHandler(
    OrdersDbContext db,
    IOutboxPublisher<OrdersDbContext> outbox)
{
    public async Task<Guid> Handle(CreateOrder command, CancellationToken ct)
    {
        var order = Order.Create(command.CustomerId, command.Total);
        db.Orders.Add(order);

        await outbox.EnqueueAsync(
            new OrderCreated(order.Id, order.Total),
            cancellationToken: ct);

        await db.SaveChangesAsync(ct);
        return order.Id;
    }
}
```

The exact signatures are a design target, not a claim that code already
exists. Codex must implement, compile and test them before examples are
advertised as supported.

------------------------------------------------------------------------

## 17. Reference links

-   .NET support policy:
    https://dotnet.microsoft.com/en-us/platform/support/policy
-   .NET releases and support:
    https://learn.microsoft.com/en-us/dotnet/core/releases-and-support
-   EF Core transactions:
    https://learn.microsoft.com/en-us/ef/core/saving/transactions
-   RabbitMQ .NET client guide:
    https://www.rabbitmq.com/client-libraries/dotnet-api-guide
-   MediatR repository/license reference:
    https://github.com/LuckyPennySoftware/MediatR
-   RabbitMQ client license information:
    https://www.rabbitmq.com/client-libraries/dotnet-api-guide

------------------------------------------------------------------------

## 18. Definition of done for v1

ASTER v1 is not done because the public API looks elegant. It is done
when:

1.  All packages restore, build and test on the supported target matrix.
2.  Package dependency boundaries are enforced by architecture tests.
3.  Mediator and Mapping have deterministic, documented behavior and
    benchmarks.
4.  InMemory and RabbitMQ pass the same transport contract suite where
    semantics overlap.
5.  Outbox and Inbox integration tests prove the documented crash
    behavior.
6.  Multi-DbContext sample demonstrates separate module DbContexts
    sharing one messaging schema without duplicate migrations.
7.  Publisher confirms, unroutable messages, retries, leases, duplicate
    delivery and DLQ are tested.
8.  No public API claims exactly-once delivery.
9.  NuGet package metadata, license, SBOM and documentation are
    complete.
10. All known limitations are documented.
