# Aster.Messaging.Persistence.MongoDb

MongoDB persistence provider for ASTER Messaging outbox, inbox, and saga store without EF Core.

- Delivery semantics: at-least-once (not exactly-once).
- Requires a MongoDB replica set or sharded cluster (`mongos`) supporting multi-document transactions.
