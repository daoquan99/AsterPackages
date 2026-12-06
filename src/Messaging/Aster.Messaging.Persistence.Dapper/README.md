# Aster.Messaging.Persistence.Dapper

Shared Dapper persistence primitives for ASTER Messaging (`IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, `IDapperMessagingSchemaInitializer`, `AddAsterDapperOutbox`, `AddAsterDapperInbox`, `AddAsterDapperSagaStore`, `AddAsterDapperMessagingCleanup`), with zero Entity Framework Core or commercial Dapper Plus dependencies.

- **Targets:** `net8.0`, `net10.0`, `net11.0` (`Dapper` `2.1.100`, `Apache-2.0`).
- **Delivery guarantee:** ASTER provides **at-least-once** delivery and does not guarantee **exactly-once** semantics; combine transactional inbox protection (`AddAsterDapperInbox`) or idempotent handlers.
- **Usage:** Install a database provider package (`Aster.Messaging.Persistence.Dapper.SqlServer` or `Aster.Messaging.Persistence.Dapper.PostgreSql`) alongside `Aster.Messaging.Persistence` for `AddAsterOutboxDispatcher`. Public contracts expose only `System.Data.Common.DbConnection` and `System.Data.Common.DbTransaction`.
