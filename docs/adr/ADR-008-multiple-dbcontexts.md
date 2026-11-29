# ADR-008 — Multiple DbContexts

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Each module DbContext maps shared messaging tables; a
dedicated Messaging schema context owns migrations.

**Reason:** Preserve module ownership while sharing one physical
database.

**Consequence:** Each module's business rows and Outbox rows are atomic
only when saved through that same DbContext/transaction. Same connection
string alone does not create cross-context atomicity.
