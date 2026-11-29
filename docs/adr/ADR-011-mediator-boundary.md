# ADR-011 — Mediator is not the message bus

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Keep in-process Mediator independent from distributed
Messaging.

**Reason:** Different delivery, failure and transaction semantics.

**Consequence:** Separate APIs and packages; provide optional
integration adapters later.
