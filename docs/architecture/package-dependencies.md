# Package dependencies (Phases 0–3)

Enforced by `tests/Architecture/Aster.Architecture.Tests` (see ADR-001, ADR-015).

```text
Aster.Mediator                          -> Microsoft.Extensions.DependencyInjection.Abstractions
Aster.Mapping                           -> Microsoft.Extensions.DependencyInjection.Abstractions
Aster.Messaging.Abstractions            -> (BCL only)
Aster.Messaging.Transport.Abstractions  -> Aster.Messaging.Abstractions
Aster.Messaging                         -> Aster.Messaging.Abstractions, Aster.Messaging.Transport.Abstractions,
                                           Microsoft.Extensions.{DependencyInjection,Hosting,Logging}.Abstractions,
                                           Microsoft.Extensions.Options
Aster.Messaging.Transport.InMemory      -> Aster.Messaging.Abstractions, Aster.Messaging.Transport.Abstractions,
                                           Microsoft.Extensions.Logging.Abstractions
```

Rules: no package references RabbitMQ, EF Core or a third-party DI container; Mediator, Mapping and Messaging do
not reference each other; transports never reference the Messaging runtime.

Planned (not yet created): `Aster.Messaging.Transport.RabbitMQ`, `Aster.Messaging.Persistence.*`,
`Aster.Messaging.OpenTelemetry`, `Aster.Messaging.Testing`, `Aster.Abstractions`, source generators.
