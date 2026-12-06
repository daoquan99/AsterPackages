# Aster.Messaging.Persistence.Dapper.PostgreSql

PostgreSQL Dapper persistence store for ASTER Messaging (`IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, `ISagaStore`, `IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, inbox middleware, and opt-in `IDapperMessagingSchemaInitializer`), with zero Entity Framework Core, SQL Server driver, or commercial Dapper Plus dependencies.

- **Registration:** Call `services.AddAsterDapperPostgreSql(connectionString, ...)` plus optional `AddAsterDapperInbox`, `AddAsterDapperSagaStore`, `AddAsterDapperMessagingCleanup`, and `AddAsterOutboxDispatcher`.
- **Execution model:** Enforces `Include Error Detail=false` and `Enlist=false` on store connection strings (`3704` warning if omitted), `FOR UPDATE OF d SKIP LOCKED` claim ordering (`NextAttemptAtUtc, CreatedAtUtc, Sequence, Id`), chunked `unnest` completion marking, dual `NpgsqlBinaryImporter` (`COPY ... (FORMAT BINARY)`) batch enqueue at `>= BulkInsertThreshold` (`32`), `ON CONFLICT DO NOTHING RETURNING 1` inbox deduplication (`23505` fallback), 16-byte `bytea` saga optimistic concurrency, `40P01`/`40001` retries, and full schema interoperability with `Aster.Messaging.Persistence.PostgreSql`.
- **Delivery guarantee:** ASTER provides **at-least-once** delivery and does not guarantee **exactly-once** semantics.
