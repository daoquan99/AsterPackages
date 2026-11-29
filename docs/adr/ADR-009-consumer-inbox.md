# ADR-009 — Inbox idempotency

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Unique key `(ConsumerName, TransportName, MessageId)`
committed in the same transaction as handler changes.

**Reason:** Prevent repeat business effects after redelivery.

**Consequence:** External side effects need their own idempotency/outbox
strategy.
