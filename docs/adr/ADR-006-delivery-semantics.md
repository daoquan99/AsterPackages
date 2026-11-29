# ADR-006 — At-least-once semantics

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** At-least-once delivery plus Inbox deduplication and
idempotent handlers.

**Reason:** SQL Server and RabbitMQ cannot share one ordinary atomic
transaction.

**Consequence:** Duplicates are expected and must be safe. No
exactly-once claim.
