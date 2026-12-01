# Aster.Messaging.Persistence.PostgreSql

PostgreSQL persistence provider for ASTER Messaging outbox, inbox, saga store, and cleanup.

- Uses `FOR UPDATE SKIP LOCKED` atomic claim and `unnest` batch marking (`IOutboxBatchStore`).
- Enforces `Include Error Detail=false` and `Enlist=false` on store connections.
