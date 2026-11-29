# ADR-013 — Retry and DLQ

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Distinguish immediate retry, delayed redelivery and
dead-lettering.

**Reason:** Avoid hot loops and infinite requeue.

**Consequence:** Transport adapters implement their own delay mechanism
under a common policy contract.
