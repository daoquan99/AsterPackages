# ADR-004 — Multi-transport architecture

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Define transport-neutral contracts and capability
discovery from day one. Ship InMemory and RabbitMQ first.

**Reason:** Add transports without changing Core.

**Consequence:** Abstraction design must model capability differences
honestly. Multi-transport does not mean every feature is universal.
