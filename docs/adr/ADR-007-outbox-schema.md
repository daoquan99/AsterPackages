# ADR-007 — Outbox message plus per-destination delivery

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Separate immutable `OutboxMessages` from
`OutboxDeliveries`.

**Reason:** One logical event may have multiple transport destinations
with independent status/retry.

**Consequence:** More tables and dispatcher logic, but correct
per-destination state.
