# ADR-033: MongoDB Outbox Claim Index (`ix_claim_v2`)

**Status:** Accepted (2026-12-02, Phase 10 W5)

## Context

`MongoOutboxStore.Claim` Step 1 discovers due outbox deliveries using:
- Filter: `status < 2`, `transportName: { $type: "string", $in: [...] }`, `$expr: { $lte: ["$nextAttemptAtUtc", "$$NOW"] }` (and `_id: { $nin: [...] }` on retry rounds 2–3)
- Sort: `{ nextAttemptAtUtc: 1, createdAtUtc: 1 }`
- Projection: `{ _id: 1, nextAttemptAtUtc: 1, createdAtUtc: 1 }`
- Limit: `remaining` (up to `batch`, e.g., `100`)

The initial index `ix_claim = { status: 1, nextAttemptAtUtc: 1, createdAtUtc: 1 }` (with `partialFilterExpression: { status: { $lt: 2 } }`) places the inequality predicate `status < 2` as the leading key. Because `status` has an unbounded range (`[-inf, 2)`), MongoDB cannot walk the index in `{ nextAttemptAtUtc: 1, createdAtUtc: 1 }` order.

Running `explain("executionStats")` on MongoDB `8.0.38` with 20,000 due documents confirmed the O(backlog) per-batch bottleneck:
- Winning plan: `PROJECTION_SIMPLE <- SORT (memLimit 100 MiB, limitAmount 100) <- FETCH <- IXSCAN (ix_claim)`
- `nReturned = 100`, `totalKeysExamined = 19,901`, `totalDocsExamined = 19,900`, `executionTimeMillis = 50` for a single batch of 100.
- Over a full backlog drain of N messages, this causes `O(N² / batch)` key and document scans (~239 s for 100k messages in `outbox.mongodb.rabbitmq`).

## Decision

1. **Replace `ix_claim` with `ix_claim_v2`:**
   - Key pattern: `{ nextAttemptAtUtc: 1, createdAtUtc: 1, transportName: 1, _id: 1 }`
   - Partial filter: `{ status: { $lt: 2 } }`
   - Because `nextAttemptAtUtc` and `createdAtUtc` lead the index, the `IXSCAN` returns documents in the exact `{ nextAttemptAtUtc: 1, createdAtUtc: 1 }` sort order, eliminating the `SORT` stage and stopping at `LIMIT remaining`. Including `transportName` and `_id` allows filtering by transport and excluded IDs directly in the index scan.

2. **Keep `$expr: { $lte: ["$nextAttemptAtUtc", "$$NOW"] }` (preserving `R10-12`):**
   - Verified via `explain("executionStats")` on MongoDB `8.0.38` that `$expr: { $lte: ["$nextAttemptAtUtc", "$$NOW"] }` is rewritten by the planner into `$_internalExprLte` with index range `nextAttemptAtUtc: ["[MinKey, new Date(...)]"]` (tested both with 20k due docs: `totalKeysExamined = 100`, `totalDocsExamined = 100`; and with 20k future + 5 due docs after draining due rows: `totalKeysExamined = 1`, `totalDocsExamined = 0`).
   - Therefore no client clock (`TimeProvider`) fallback or `hello.localTime` round-trip is needed, keeping `R10-12` server-clock semantics intact.

3. **Non-destructive upgrade handling for legacy `ix_claim`:**
   - `MongoMessagingStartupValidator` requires and creates/validates `ix_claim_v2` (`3606` if `ix_claim_v2` exists with mismatched definition when `CreateIndexes = true`; `3603` if missing/mismatched when `CreateIndexes = false`).
   - The validator **never** drops legacy `ix_claim` automatically on user databases. Presence or absence of legacy `ix_claim` is accepted at startup; when `ix_claim` is detected on the outbox collection, startup logs Warning `3608` advising operators to drop `ix_claim` manually once the upgrade is verified.

4. **Step 3 projection:**
   - `MongoOutboxStore.Claim` Step 3 (`find` by `{ _id: { $in: ... }, leaseToken, status: 1 }`) projects only the 7 fields read by `MongoDocumentMapper.ReadClaimedDelivery`: `_id`, `leaseToken`, `attemptCount`, `transportName`, `destination`, `routingKey`, `env`.

## Consequences

- `explain("executionStats")` on 20k due documents drops from `19,901` keys / `19,900` docs examined with `SORT` to `100` keys / `100` docs examined with `LIMIT <- PROJECTION_SIMPLE <- FETCH <- IXSCAN (ix_claim_v2)` and zero `SORT`.
- **Large-collection upgrade & pre-creation:** For large outbox collections, operators should pre-create `ix_claim_v2` off-peak before deploying `1.0.0-rc.2`:
  `db.<prefix>outbox.createIndex({nextAttemptAtUtc:1,createdAtUtc:1,transportName:1,_id:1},{name:"ix_claim_v2",partialFilterExpression:{status:{$lt:2}}})`.
  Even with `CreateIndexes = true`, `MongoMessagingStartupValidator` awaits the index build synchronously inside `StartAsync`, so building a large index on startup can cause container liveness/startup probes to restart pods. Deployments with `CreateIndexes = false` must pre-create `ix_claim_v2` before starting the new version (`3603`).
- **Rollback safety:** Legacy `ix_claim` remains harmlessly until dropped by the operator (`db.<prefix>outbox.dropIndex("ix_claim")`), incurring only redundant index write maintenance until removed. Do **not** drop `ix_claim` until confident no rollback to `1.0.0-rc.1` (with `CreateIndexes = false`) is required, because `1.0.0-rc.1` requires `ix_claim` at startup.
- **Multi-transport key-scan limitation:** Because `transportName` is the 3rd key (after `nextAttemptAtUtc` and `createdAtUtc`), a due backlog belonging to another transport with earlier or equal `nextAttemptAtUtc` still has its index keys scanned during `IXSCAN` (an index-only key scan without `FETCH` or `SORT`). Consequently, `totalKeysExamined` grows with earlier due backlog of other transports rather than remaining constant across mixed-transport workloads.

## Rejected Alternatives

- **Using `TimeProvider` literal or `hello.localTime` in Step 1:** Rejected because MongoDB 8.0 already generates an exact index upper bound for `$expr: { $lte: ["$nextAttemptAtUtc", "$$NOW"] }`, while `TimeProvider` introduces client-server clock skew and `hello.localTime` was explicitly rejected in `ADR-028` / `R10-12`.
- **Automatically dropping `ix_claim` at startup:** Rejected to avoid unexpected DDL changes or metadata lock risk during rolling upgrades where older and newer application instances may coexist briefly.
