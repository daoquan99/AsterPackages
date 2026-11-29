# ADR-015 — Refinements to the blueprint for Phases 0–3

**Status:** Accepted (2026-11-29, Coordinator ruling after plan debate)

**Decisions**

1. `IConsumer<TMessage>` is **invariant** (blueprint §5.2 had `in TMessage`). `ConsumeContext<TMessage>` is an
   abstract class, so a contravariant parameter in that position does not compile (CS1961).
2. Messaging dependency direction: `Transport.Abstractions -> Messaging.Abstractions`;
   `Aster.Messaging (runtime) -> Messaging.Abstractions + Transport.Abstractions`;
   `Transport.InMemory -> Transport.Abstractions + Messaging.Abstractions`. Transports never reference the runtime.
3. `Aster.Abstractions`, `Aster.DependencyInjection` and `Aster.Testing` are **not created yet**: nothing in
   Phases 0–3 is genuinely shared by two or more products, and the blueprint forbids a dumping-ground package
   and empty projects. They will be introduced when a real shared abstraction appears.
4. `ITransportConnection` is deferred to Phase 4 (RabbitMQ). InMemory has no connection concept.
5. `TreatWarningsAsErrors` is on from the first commit (greenfield baseline is already clean).
6. Library time source is `System.TimeProvider` (no app-level `IClock`).
7. Endpoint options `Durable`, `PrefetchCount`, `ConcurrentMessageLimit` are nullable. An explicit value that
   needs a capability the transport lacks fails at startup (`UnsupportedTransportCapabilityException`);
   guarantees are never weakened silently.

**Consequence:** Public API differs from the blueprint's illustrative snippets in the points above; the
blueprint explicitly allows refinement before 1.0 when documented in an ADR.
