# ADR-039: Dapper Persistence (`Aster.Messaging.Persistence.Dapper*`)

**Status:** Accepted (2026-12-06, Phase 12 Wave B2)

## Context

ASTER provides persistence adapters built on Entity Framework Core (`Aster.Messaging.Persistence.SqlServer`, `Aster.Messaging.Persistence.PostgreSql`) and MongoDB (`Aster.Messaging.Persistence.MongoDb`). Teams writing high-throughput services or custom data-access layers with Dapper and raw `DbConnection`/`DbTransaction` (without an EF Core `DbContext` or `ChangeTracker`) need full parity for:

- Atomic transactional outbox enqueue (`EnqueueAsync`, `EnqueueBatchAsync`) sharing the application's `DbConnection` and `DbTransaction` alongside business SQL mutations.
- Provider-agnostic dispatcher store contracts (`IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`).
- Consumer inbox deduplication (`InsertFirst` and `CheckFirst`) with a scoped `IDapperConsumeSession` so downstream handlers and saga stores participate in the same database transaction.
- Optimistic-concurrency saga storage (`ISagaStore`) matching SQL Server (`rowversion`) and PostgreSQL (`bytea` 16-byte token) semantics.
- Schema interoperability with existing EF Core SQL Server and PostgreSQL migrations (`OutboxMessages`, `OutboxDeliveries` including `Sequence`, `InboxMessages`, `SagaStates`) so adopters can migrate in either direction without table/data rewrites, plus an opt-in script initializer with zero EF Core dependency.

## Decision

### 1. Three-Package Structure & Explicit Dependencies (No EF Core, No Dapper Plus)

Split the implementation into three packable NuGet libraries targeting `net8.0;net10.0;net11.0`, mirroring the `.EFCore` / `.SqlServer` / `.PostgreSql` separation:

| Package | Dependencies Added to `Directory.Packages.props` | Responsibility |
|---|---|---|
| `Aster.Messaging.Persistence.Dapper` | `Dapper` `2.1.100` (`Apache-2.0`) | Public contracts (`IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher`, `IDapperConsumeSession`, `IDapperMessagingSchemaInitializer`), options (`AsterDapperMessagingOptions`, `DapperOutboxPublishOptions`, `AsterDapperInboxOptions`, `AsterDapperSagaStoreOptions`, `AsterDapperCleanupOptions`), shared outbox/inbox/saga/cleanup orchestration, DI extensions (`AddAsterDapperOutbox`, `AddAsterDapperInbox`, `AddAsterDapperSagaStore`, `AddAsterDapperMessagingCleanup`), and provider-neutral validation. **Zero EF Core, zero `SqlClient`, zero `Npgsql`.** |
| `Aster.Messaging.Persistence.Dapper.SqlServer` | `Microsoft.Data.SqlClient` (`5.1.9` `net8.0` / `6.1.7` `net10.0` / `7.1.1` `net11.0`, `MIT`); transitive pin `System.Security.Cryptography.Pkcs` (`10.0.13`) | `AddAsterDapperSqlServer`, SQL Server `IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, savepoint-atomic single-batch / ordered multi-row `INSERT` / streaming `SqlBulkCopy` batch enqueue, inbox `OUTPUT 1 WHERE NOT EXISTS`, `rowversion` saga dialect, and versioned SQL Server DDL scripts. |
| `Aster.Messaging.Persistence.Dapper.PostgreSql` | `Npgsql` (`8.0.6` `net8.0` / `10.0.4` `net10.0` / `11.0.0` `net11.0`, `PostgreSQL`) | `AddAsterDapperPostgreSql`, PostgreSQL `IOutboxStore` (`FOR UPDATE SKIP LOCKED`), `IOutboxBatchStore` (`unnest` / wrapped `VALUES`), `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, savepoint-atomic writable CTE / multi-row `INSERT` / `COPY ... (FORMAT BINARY)` batch enqueue, inbox `ON CONFLICT DO NOTHING RETURNING 1`, 16-byte `bytea` saga dialect, and versioned PostgreSQL DDL scripts. |

- **Core packages untouched:** Neither `Aster.Messaging`, `Aster.Messaging.Persistence`, nor `Aster.Messaging.Persistence.EFCore` adds any dependency on `Dapper`, `SqlClient`, or `Npgsql`.
- **NuGet security transitive pin (`Aster.Messaging.Persistence.Dapper.SqlServer` only):** `Microsoft.Data.SqlClient` (`6.1.7` on `net10.0`, `7.1.1` on `net11.0`) pulls `System.Security.Cryptography.Pkcs` `9.0.11`/`9.0.18` transitively, triggering NuGet audit errors `NU1902` (`GHSA-2fmv-rv2c-59x7`) and `NU1903` (`GHSA-846f-f764-76mx`) when `CentralPackageTransitivePinningEnabled` is disabled (`Aster.Messaging.Persistence.SqlServer` avoids this because `Microsoft.EntityFrameworkCore.SqlServer` explicitly pulls `System.Security.Cryptography.Pkcs` `10.0.13`). `Aster.Messaging.Persistence.Dapper.SqlServer` enables `CentralPackageTransitivePinningEnabled=true` with the central `System.Security.Cryptography.Pkcs` `10.0.13` pin to ship clean restored graphs; `Aster.Messaging.Persistence.Dapper` and `Aster.Messaging.Persistence.Dapper.PostgreSql` leave `CentralPackageTransitivePinningEnabled` off so zero unnecessary transitive pins appear in their `.nuspec`.
- **Single-driver isolation:** SQL Server consumers do not restore `Npgsql`, and PostgreSQL consumers do not restore `Microsoft.Data.SqlClient` (+ `Azure.Identity` / SNI). ADO.NET driver versions are pinned per-TFM to match the transitive versions already brought in by `Microsoft.EntityFrameworkCore.SqlServer` and `Npgsql.EntityFrameworkCore.PostgreSQL` in host/test solutions, avoiding downgrade warnings when EF Core and Dapper coexist.
- **Public API hygiene:** Only BCL types (`System.Data.Common.DbConnection`, `System.Data.Common.DbTransaction`) appear on public Dapper persistence interfaces and options; `Dapper`, `SqlClient`, and `Npgsql` types remain strictly internal implementation details.
- **Dapper Plus (`Z.Dapper.Plus`) is explicitly NOT bundled:** `Z.Dapper.Plus` carries a commercial license incompatible with ASTER's dependency policy (ADR-003). No shipped package in `src/` references `Z.Dapper.Plus`. Native high-throughput batch enqueue uses BCL/driver `SqlBulkCopy` and `NpgsqlBinaryImporter` (`COPY ... (FORMAT BINARY)`). Organizations that already own a Dapper Plus license can continue using it in their own repositories if desired, while ASTER benchmarks only run it optionally if a local license is present (otherwise skipping with `"Not run (license)"`).

### 2. Evaluation of `Dapper.AOT` (`1.1.0`, `Apache-2.0`)

`Dapper.AOT 1.1.0` was evaluated directly against the repository's build constraints (`net8.0;net10.0;net11.0`, `LangVersion=12`, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, `AnalysisMode=All`, `CancellationToken` threading on all async public/store paths, runtime-parameterized schema names). Empirical findings from a multi-TFM build probe:

1. **Interceptors flag requirement:** `Dapper.AOT 1.1.0` relies on C# compiler interceptors, failing compilation with `CS9137` unless `<InterceptorsNamespaces>$(InterceptorsNamespaces);Dapper.AOT</InterceptorsNamespaces>` is enabled.
2. **Dynamic-schema SQL works with simple overloads, not `CommandDefinition`:** Direct `SqlMapper` calls taking `(string sql, object? param, IDbTransaction? transaction)` are intercepted cleanly (emitting `CommandFactory` + `RowFactory`), whereas calls taking `new CommandDefinition(sql, param, transaction: tx, cancellationToken: ct)` are **not intercepted** by `Dapper.AOT 1.1.0` and fall back to standard reflection/IL `Dapper`. Since all ASTER async persistence paths must propagate `CancellationToken`, adopting `Dapper.AOT` without rewriting calls to `Dapper.AOT`-proprietary `DapperAotExtensions.Command` signatures yields zero AOT benefit on async store queries.
3. **Additional runtime & `net8.0` graph cost:** `Dapper.AOT 1.1.0` is not an analyzer-only package; it adds a runtime assembly reference (`Dapper.AOT.dll`) on all TFMs and pulls `System.Collections.Immutable` `10.0.8` transitively on `net8.0`.

**Decision:** Ship `src/Messaging/Aster.Messaging.Persistence.Dapper*` on `Dapper` `2.1.100` alone (`CommandDefinition` + explicit SQL Server `DbString`/fixed-size `DynamicParameters` + streaming `SqlBulkCopy` / `NpgsqlBinaryImporter` on bulk paths), and compare `Dapper` vs `Dapper.AOT` side by side in `tests/Benchmarks/Aster.Benchmarks.Persistence` rather than adding `Dapper.AOT` as a runtime dependency of the NuGet packages. Re-evaluate only if `Dapper.AOT` adds `CommandDefinition` / `SqlMapper` `CancellationToken` interception in a future release.

### 3. Explicit Transactional Enqueue Contract & Scoped Consume Session

- `IDapperOutboxPublisher` and `IDapperOutboxBatchPublisher` enforce atomic transaction participation across all overloads:
  - `(DbConnection, DbTransaction)`: explicit non-null connection and transaction (`tx.Connection` must match `connection`).
  - `(DbTransaction)`: derives the open connection from `tx.Connection`.
  - Transactionless / ambient overloads: bind automatically to the active scoped `IDapperConsumeSession` (failing fast with `InvalidOperationException` when no transaction session is active).
  - In every path, `connection.State` must be `ConnectionState.Open` and `tx.Connection` must match `connection` (`ArgumentException` / `InvalidOperationException` on mismatch; no autocommit fallback). Wrapped `DbConnection`/`DbTransaction` decorators (for example MiniProfiler or OpenTelemetry ADO.NET wrappers) are supported: when a provider-native bulk insert requires unwrapped `SqlConnection`/`SqlTransaction` or `NpgsqlConnection`/`NpgsqlTransaction` (`SupportsBulkInsert == false`), `EnqueueBatchAsync` logs Warning `3708` and falls back to parameterized multi-row `INSERT`; PostgreSQL `IOutboxStore` and cleanup queries similarly detect non-`NpgsqlConnection` wrappers and replace native array (`= ANY`, `unnest`) and `NpgsqlDbType.Interval` parameters with standard parameterized `IN (...)`, `VALUES`, and `CAST(@... AS interval)` strings.
  - All outbox enqueue paths enforce statement/savepoint atomicity so a delivery failure never leaves orphaned `OutboxMessages` rows even if caller code catches the exception and commits: SQL Server wraps single enqueues (<= 200 deliveries) in `SAVE TRANSACTION ... BEGIN TRY ... BEGIN CATCH ... THROW` and wraps multi-row / `SqlBulkCopy` batches in `ExecuteInSavepointAsync`; PostgreSQL wraps writable-CTE single enqueues (`WITH ins_msg AS (...) INSERT INTO ... CROSS JOIN ins_msg`), multi-row chunks, and binary `COPY` batches in `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT` (keeping the caller transaction un-aborted from `25P02` if caught). Callers are still expected to roll back the enclosing transaction on enqueue failure so business mutations remain consistent with outbox intent.
  - Outbox normalization mirrors EF Core: `SendTo` is validated via `new EndpointAddress(sendTo)`, `Destination` for broadcast publishes uses `publish:{MessageType}/v{SchemaVersion}` with `RoutingKey = null`, non-JSON `ContentType` payloads fail fast with `NotSupportedException`, and bounded string columns fail fast with `ArgumentException` before opening/executing commands (except `CancelScheduledAsync`, which returns `false` for `messageId.Length > 128`, and failure error strings truncated to 4,000 chars on `Reschedule`/`MarkDeadLettered`).
  - **Clock ownership:** `IOutboxStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, and `ISagaCleanupStore` always use the database server clock (`SYSUTCDATETIME()` on SQL Server; `now()` with explicit `interval` binding — clamping cleanup history age to 4,000 years so `now() - @age` cannot underflow PostgreSQL `timestamptz` min date `-4713 BC` — on PostgreSQL) to keep lease expiry, scheduling, and retention aligned across distributed workers (matching EF persistence). Injected `TimeProvider` governs client-side retry backoff waits (`DapperConflictRetry`), `OutboxMessages.CreatedAtUtc`, `NotBefore <= 365d` validation, inbox `ProcessedAtUtc`, and saga timestamps.
- When `DapperInboxConsumeMiddleware` is registered via `AddAsterConsumeMiddleware<DapperInboxConsumeMiddleware>(ConsumeMiddlewarePosition.Innermost)` (no duplicate dead `IConsumeMiddleware` service registration), it validates consumer/envelope string limits without truncating (`DapperStartupValidator` also fails host startup via `MessagingConfigurationException` if any inbox consumer endpoint exceeds 200 characters), opens a `DbConnection`, runs any `CheckFirst` `ExistsInboxAsync` probe **non-transactionally** (`transaction: null`), begins a `DbTransaction` (`ReadCommitted` by default), exposes `(IsActive, Connection, Transaction)` via scoped `IDapperConsumeSession` (`Connection` and `Transaction` return `null` when `IsActive == false` — callers inspect `session.IsActive` or `null`), inserts the inbox record **before** invoking `next()` **at most once** (rolling back on failure), and commits on success. `DapperInboxConsumeMiddleware` accepts optional `TimeProvider` and `ILogger<DapperInboxConsumeMiddleware>` (`NullLogger` fallback) so minimal DI containers without `AddLogging()` resolve cleanly, while `DapperSagaStore` automatically binds to `IDapperConsumeSession` when active and opens a standalone store connection otherwise.

### 4. Enqueue Batch Strategy (`< BulkInsertThreshold` vs `>= BulkInsertThreshold`)

- `EnqueueBatchAsync` enforces `1..1000` messages, rejects duplicate `MessageId` values, validates all addresses/`NotBefore <= 365d`/JSON envelopes/string bounds/`CancellationToken` **before** issuing any SQL (`all-or-nothing` parity with ADR-036).
- `OutboxDeliveries` preserve strict `0..D-1` intra-batch ordering and server-clock defaults (`SYSUTCDATETIME()` / `now()`) when `NotBefore` is `null`:
  - `DapperGuidGenerator.NewBatchSequentialGuid` preserves **48 cryptographic random bits** (`bytes[8]&0x1F`, `bytes[9]`, `bytes[11]&0x07`, `bytes[12..15]`) while encoding a 13-bit monotonic sub-ordinal (`0..8191`, overflow carrying into `bytes[0..5]` millisecond bits) in both big-endian `bytes[6..8]` (`Guid.CompareTo` / PostgreSQL `uuid`) and `bytes[10..11]` (`SqlGuid` comparison order). Pairing this dual monotonicity with `SqlBulkCopy.ColumnOrderHints.Add("Id", SortOrder.Ascending)` ensures SQL Server assigns clustered `IDENTITY` `Sequence` values in exact enqueue FIFO order without sorting rows by random tail bytes (batches exceeding 8,192 deliveries fall back to ordered multi-row `INSERT`).
  - **Single enqueue** or **`< BulkInsertThreshold` (`32` default)** or **mixed `NotBefore`** (`null` + non-null in the same batch) or **wrapped connections** (`SupportsBulkInsert == false`): parameterized multi-row `INSERT` chunks (chunked below SQL Server's 2,100-parameter ceiling and PostgreSQL's 65,535-parameter ceiling). On SQL Server, `OutboxDeliveries` chunks use `INSERT INTO ... SELECT ... FROM (VALUES (0, ...), (1, ...)) AS v([_Ord], ...) ORDER BY v.[_Ord]` (with `DEFAULT (SYSUTCDATETIME())` / `COALESCE(..., SYSUTCDATETIME())`) because bare multi-row `VALUES` does not guarantee `IDENTITY` assignment order in SQL Server; this preserves exact `0..D-1` `Sequence` order without `ColumnOrderHints`.
  - **Homogeneous `NotBefore` batch `>= BulkInsertThreshold` on unwrapped native connections:**
    - SQL Server uses two zero-`DataTable` streaming `SqlBulkCopy` passes (`OutboxMessagesBulkDataReader` + `OutboxDeliveriesBulkDataReader`) on the caller's `SqlTransaction` using `SqlBulkCopyOptions.KeepNulls | SqlBulkCopyOptions.CheckConstraints` (preserving FK trust `is_not_trusted = 0`, preserving `ColumnOrderHints.Add("Id", SortOrder.Ascending)`, omitting `Sequence` identity and `CreatedAtUtc`, and omitting `NextAttemptAtUtc` when all rows are immediate so `DEFAULT (SYSUTCDATETIME())` governs) inside a transaction savepoint.
    - PostgreSQL uses two `NpgsqlBinaryImporter` streams (`COPY ... FROM STDIN (FORMAT BINARY)`) inside a transaction `SAVEPOINT`, omitting `Sequence` (`GENERATED ALWAYS AS IDENTITY`), `CreatedAtUtc`, and (when all immediate) `NextAttemptAtUtc` (`DEFAULT now()`).

### 5. Inbox Deduplication, `NOCOUNT` Safety & Saga Concurrency Parity

- **Inbox SQL Server (`OUTPUT 1` + `2627`/`2601` fallback):** Uses `INSERT INTO [schema].[InboxMessages] ... OUTPUT 1 SELECT @p0, ... WHERE NOT EXISTS (...)` with `ExecuteScalarAsync<int?>` so `SET NOCOUNT ON` or triggers cannot falsify insert detection (zero reliance on `ExecuteNonQuery` rows affected). Concurrent RCSI `2627`/`2601` collisions on `PK_InboxMessages` roll back and suppress safely (ADR-037 parity). `CheckFirst` runs a parameterized `SELECT TOP (1) 1` probe before beginning the transaction, followed by the authoritative conditional insert inside the transaction.
- **Inbox PostgreSQL (`ON CONFLICT DO NOTHING RETURNING 1`):** Uses `INSERT INTO "schema"."InboxMessages" ... ON CONFLICT ("ConsumerName", "TransportName", "MessageId") DO NOTHING RETURNING 1` via `ExecuteScalarAsync<int?>` (avoiding `25P02` aborted transaction states), retaining `23505` fallback on `PK_InboxMessages` and treating `40001` as a retryable serialization conflict.
- **Saga Store (`ISagaStore`):** Reuses `[schema].[SagaStates]` / `"schema"."SagaStates"`, validating string bounds on `Load`/`Insert`/`Update` and enforcing `TenantId` isolation (`MessageRejectedException`), `1 MiB` UTF-8 JSON limit (`SagaDataTooLargeException`), `SqlException` `2627`/`2601` or `PostgresException` `23505` -> `SagaConcurrencyException` on `Insert`, SQL Server `DATALENGTH(@expectedVersion) = 8 AND [Version] = @expectedVersion` check returning outcome via `@@ROWCOUNT = 0` (`2` on conflict, `0` on update; no `OUTPUT INSERTED.[Version]` needed because `ISagaStore.Update` returns `Task`), and PostgreSQL 16-byte generated `bytea` token rotation (`WHERE ... AND "Version" = @expectedVersion RETURNING 1` -> `SagaConcurrencyException` if missed).

### 6. Schema Script Versioning & Interoperability

- Each provider embeds idempotent versioned DDL SQL resources (`0001_InitialSchema.sql`) matching the exact EF Core schema (`OutboxMessages`, `OutboxDeliveries` with `Sequence`, `InboxMessages`, `SagaStates`, plus all PKs, FKs, unique indexes, and filtered indexes).
- `IDapperMessagingSchemaInitializer.EnsureSchemaAsync(CancellationToken)` is **strictly opt-in** (never runs implicitly during `Host.StartAsync`), creates `{schema}.__AsterDapperSchemaVersions` when executed, applies unapplied scripts idempotently (`IF OBJECT_ID(...) IS NULL` / `CREATE TABLE IF NOT EXISTS`), and validates schemas via ADR-027 rules (`[A-Za-z_][A-Za-z0-9_]{0,127}` for SQL Server, `<= 63` UTF-8 bytes `[A-Za-z_][A-Za-z0-9_]{0,62}` for PostgreSQL).
- Runtime startup/store validation checks table + `OutboxDeliveries.Sequence` column existence **without** requiring `__AsterDapperSchemaVersions` (EventId `3701`), ensuring databases provisioned by EF Core migrations work seamlessly with Dapper stores and vice versa.

### 7. Logging, Privacy & EventId Allocation (`3701–3717`)

- All store operations log zero message payloads, headers, tenant IDs, connection strings, or raw database error details (`DapperLog`, EventIds `3701–3717`).
- Store/dispatcher/cleanup connections force `Enlist=false` on both providers and `Include Error Detail=false` on PostgreSQL (logging Warning `3704` when user-supplied PostgreSQL connection strings omit explicit `Include Error Detail=false`).
- Deadlock/serialization retries (`1205` on SQL Server; `40P01` and `40001` on PostgreSQL) retry up to 3 times with jittered `50/100/200 ms ±50%` backoff (`3706` retried, `3707` exhausted).
- Full EventId table implemented in `DapperLog`:
  - `3701` (`Critical`): `StartupValidationFailed` (missing tables or `OutboxDeliveries.Sequence` column).
  - `3702` (`Information`): `StartupValidationSucceeded`.
  - `3703` (`Information`): `SchemaInitialized` (opt-in initializer applied scripts).
  - `3704` (`Warning`): `PostgreSqlErrorDetailForcedOff`.
  - `3705` (`Information`): `InboxDuplicateSkipped`.
  - `3706` (`Warning`): `TransientConflictRetried`.
  - `3707` (`Error`): `TransientConflictExhausted`.
  - `3708` (`Warning`): `BulkInsertFallback`.
  - `3709` (`Debug`): `BulkInsertCompleted`.
  - `3710` (`Information`): `CleanupStarted`.
  - `3711` (`Debug`): `CleanupSweepCompleted`.
  - `3712` (`Warning`): `CleanupDeferredDeadlock`.
  - `3713` (`Error`): `CleanupFailed`.
  - `3714` (`Information`): `CleanupDisabled`.
  - `3715` (`Debug`): `StartupValidationSkipped`.
  - `3716` (`Warning`): `InboxRetentionBelowHorizon` (`ProcessedInboxRetention < ReplayHorizon`).
  - `3717` (`Warning`): `SagaStoreWithoutInbox` (saga registered without Dapper inbox protection).

## Consequences

- Non-EF `.NET` services gain drop-in transactional outbox/inbox/saga persistence on SQL Server and PostgreSQL using existing database tables and zero EF Core dependencies.
- Interoperability allows migrating between EF Core and Dapper packages service by service without schema migration downtime.
- `Aster.Architecture.Tests` boundary rules must allow `Dapper` in `.Dapper*`, `Microsoft.Data.SqlClient` in `.Dapper.SqlServer`, `Npgsql` in `.Dapper.PostgreSql`, and `Dapper`/`Dapper.AOT` in `tests/Benchmarks/Aster.Benchmarks.Persistence` (benchmark-only).
