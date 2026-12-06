# Aster.Messaging.Persistence.Dapper.SqlServer

SQL Server Dapper persistence store for ASTER Messaging (`IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, `ISagaStore`, `IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, inbox middleware, and opt-in `IDapperMessagingSchemaInitializer`), with zero Entity Framework Core, PostgreSQL driver, or commercial Dapper Plus dependencies.

- **Registration:** Call `services.AddAsterDapperSqlServer(connectionString, ...)` plus optional `AddAsterDapperInbox`, `AddAsterDapperSagaStore`, `AddAsterDapperMessagingCleanup`, and `AddAsterOutboxDispatcher`.
- **Execution model:** Uses lease-based `UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK` claim ordering (`NextAttemptAtUtc, CreatedAtUtc, Sequence, Id`), zero-`DataTable` streaming `SqlBulkCopy` (paired with `ColumnOrderHints` and monotonic `SqlGuid`-compatible batch IDs) at `>= BulkInsertThreshold` (`32`), conditional `OUTPUT 1 WHERE NOT EXISTS` inbox deduplication (`NOCOUNT`-safe + `2627`/`2601` fallback), `rowversion` saga optimistic concurrency, deadlock `1205` retries, and full schema interoperability with `Aster.Messaging.Persistence.SqlServer`.
- **Delivery guarantee:** ASTER provides **at-least-once** delivery and does not guarantee **exactly-once** semantics.
