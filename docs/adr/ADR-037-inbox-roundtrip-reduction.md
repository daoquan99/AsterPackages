# ADR-037: Inbox Round-Trip & Change-Tracker Reduction

**Status:** Accepted (2026-12-03, Phase 11)

## Context

In `1.0.0-rc.2` (`inbox.sqlserver`, 20% duplicate ratio, 16 concurrent consumers), `InsertFirst` achieved `1,218.0 msg/s` and `CheckFirst` achieved `1,172.9 msg/s` (`report-p10.md`). Diagnostic instrumentation (`Microsoft.EntityFrameworkCore` `DiagnosticListener` + MongoDB `CommandStartedEvent`) identified why each message incurred unnecessary DB/CPU overhead in `InboxConsumeMiddleware<TDbContext>`:

1. **Double `SaveChangesAsync` + `ChangeTracker` overhead (`InsertFirst`):**
   - Before `next()`, `dbContext.Add(inboxMessage)` + `SaveChangesAsync()` ran `DetectChanges()`, built a `ModificationCommandBatch`, executed `INSERT INTO InboxMessages`, called `AcceptAllChanges()`, and kept `InboxMessage` tracked in `ChangeTracker` so the post-`next()` `SaveChangesAsync()` scanned it again.
   - Even when `next()` made zero EF Core entity changes, `SaveChangesAsync()` was still invoked unconditionally after `next()`.
2. **Exception-driven duplicate suppression (`InsertFirst`):**
   - On duplicate messages, EF Core `SaveChangesAsync()` threw `SqlException 2627` / `PostgresException 23505`, logged `CommandError` (`20102`) + `SaveChangesFailed` (`10000`) with full stack traces, wrapped into `DbUpdateException`, and rolled back a failed insert (and in PostgreSQL put the transaction into `25P02` aborted state).
3. **`CheckFirst` LINQ translation + non-retrying `ExecutionStrategy` closure:**
   - `CheckFirst` ran `AnyAsync(...)` LINQ translation on every message.
   - `strategy.ExecuteAsync(...)` allocated an async delegate even when `!strategy.RetriesOnFailure`.

## Decision

1. **Provider-specific conditional `INSERT` bypassing `ChangeTracker` (`InboxConsumeMiddleware<TDbContext>`):**
   - Pre-cache parameterized SQL templates per `(ProviderName, Schema, TableName)` via `IRawSqlCommandBuilder` + `RelationalCommand` (preserving EF Core `DbCommandInterceptor` and `DiagnosticListener` instrumentation without touching `ChangeTracker`):
     - **SQL Server:**
       ```sql
       INSERT INTO [schema].[InboxMessages] ([ConsumerName], [TransportName], [MessageId], [MessageType], [ProcessedAtUtc])
       SELECT @p0, @p1, @p2, @p3, @p4
       WHERE NOT EXISTS (
           SELECT 1 FROM [schema].[InboxMessages]
           WHERE [ConsumerName] = @p0 AND [TransportName] = @p1 AND [MessageId] = @p2
       );
       ```
       Uses explicit fixed parameter sizes (`200`, `128`, `128`, `256`) for plan cache stability and keeps `DbException` `2627`/`2601` (`PK_InboxMessages`) fallback classification for concurrent RCSI races. Avoids `WITH (UPDLOCK, HOLDLOCK)` / `MERGE WITH (HOLDLOCK)` because serializable `RangeS-U` locks serialize concurrent inserts of distinct `MessageId`s and risk `1205` deadlocks.
     - **PostgreSQL:**
       ```sql
       INSERT INTO "schema"."InboxMessages" ("ConsumerName", "TransportName", "MessageId", "MessageType", "ProcessedAtUtc")
       VALUES (@p0, @p1, @p2, @p3, @p4)
       ON CONFLICT ("ConsumerName", "TransportName", "MessageId") DO NOTHING;
       ```
       Blocks concurrent same-key transactions natively in PostgreSQL until commit/abort and returns `0` rows without throwing `23505` or aborting the transaction (`25P02`).
     - **Other EF Core providers:** fall back to the existing `dbContext.Add(inboxMessage)` + `SaveChangesAsync()` path.
2. **Skip redundant `SaveChangesAsync` and `ExecutionStrategy` wrapper when unneeded:**
   - Call `SaveChangesAsync(ct)` after `next()` only when `dbContext.ChangeTracker.HasChanges()` is `true`.
   - Bypass `strategy.ExecuteAsync(...)` when `!strategy.RetriesOnFailure`; retain `strategy.ExecuteAsync(...)` when retrying is enabled so transient failures before commit re-run `next()` and post-commit retries suppress duplicates safely.
3. **`CheckFirst` parameterized probe & MongoDB collection/options caching:**
   - Replace `CheckFirst` LINQ `AnyAsync` with direct parameterized `SELECT TOP (1) 1` (SQL Server) / `SELECT 1 ... LIMIT 1` (PostgreSQL).
   - Cache `_txCollection`, `_checkCollection`, `IdOnlyProjection`, and `DefaultTransactionOptions` in `MongoInboxConsumeMiddleware`.

## Consequences

- **Semantics preserved:** Inbox insert still executes inside the open transaction *before* `next()`, preserving atomic commit/rollback of inbox + business + outbox rows and blocking concurrent duplicate consumers on `[messaging].[InboxMessages]` (including frozen test `Inbox_ConcurrentDuplicates_SecondBlocksThenSuppressed`).
- **Round-trips & errors:**
  - `InsertFirst` + business write (unique): 2 SQL commands (`INSERT WHERE NOT EXISTS` / `ON CONFLICT` + business `SaveChanges`), 0 `InboxMessage` ChangeTracker entries, 0 `CommandError` exceptions.
  - `InsertFirst` (no business write, unique): 1 SQL command (post-`next()` `SaveChangesAsync` skipped).
  - `InsertFirst` (duplicate): 1 SQL command, **0 `SqlException`/`PostgresException`/`DbUpdateException` exceptions** (except rare simultaneous RCSI race caught via `IDbUniqueViolationClassifier`).
  - `BeginTransactionAsync` / `CommitAsync` remain explicit on EF Core (`Npgsql` pipelines `BEGIN` lazily with the first SQL command; `SqlClient` sends TDS `TM_BEGIN_XACT`/`TM_COMMIT_XACT` to preserve `DbContext.Database.CurrentTransaction` and `DbTransactionInterceptor` contracts).
- **MongoDB:** Wire command counts remain at the multi-document transaction minimum (`insert` + business write + `commitTransaction` = 3 for unique; `insert` + `abortTransaction` = 2 for duplicate; `find` = 1 for `CheckFirst` duplicate) with lower per-message wrapper allocation.
