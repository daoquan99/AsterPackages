# Redis Streams Transport (`Aster.Messaging.Transport.Redis`)

`Aster.Messaging.Transport.Redis` is a clean-room Redis Streams adapter backed by `StackExchange.Redis` (`3.4.35`). The public API exposes zero `StackExchange.Redis` types, targets standalone Redis `6.2+` (verified on `redis:7.4-alpine`), and implements `IMessageTransport`, `ITransportBatchPublisher`, `ITransportHealthProbe`, and `IDeadLetterQueueAdmin`.

## Configuration

Register and configure `RedisTransport` with `AddAsterMessaging`:

```csharp
builder.Services.AddAsterMessaging(m =>
{
    m.AddTransport<RedisTransport>("redis", t =>
    {
        t.EndPoints("localhost:6379");
        t.KeyPrefix = "orders";
        t.ConfigureSecurity(sec =>
        {
            sec.User = "aster";
            sec.PasswordProvider = () => builder.Configuration["Redis:Password"];
            sec.UseTls = true;
            sec.TlsHost = "redis.internal";
        });
    });

    m.UseDefaultTransport("redis");
});
```

| Property / Method | Default | Bounds / Rules | Notes |
|---|---|---|---|
| `EndPoints(string)` | Required | Comma-separated `host:port` or `[ipv6]:port` | Rejects credentials, query strings, `=`, `@`, `://`, and empty segments |
| `ConfigureSecurity(...)` | Optional | TLS required when `User`/`PasswordProvider` is set (or explicit `AllowPlaintextCredentials = true`) | Secrets read at `Start` and kept in memory only |
| `KeyPrefix` | `"aster"` | 1–32 chars matching `^[a-z0-9]+([.-][a-z0-9]+)*$` | Used as the `{KeyPrefix}` Redis hash tag on every stream key |
| `Database` | `0` | `0` – `255` | Logical Redis database |
| `ClientName` | `null` | `null` or 1–64 chars matching `^[A-Za-z0-9._-]+$` | Optional connection client name |
| `StartupConnectMode` | `Block` | `Block`, `Background` | `Block` requires initial ping before `Start` returns |
| `ConnectTimeout` | `5 s` | `1 s` – `60 s` | Startup connect and eviction-probe timeout |
| `PublishTimeout` | `10 s` | `100 ms` – `5 min` | Timeout for `Publish`, `Send`, `PublishBatch`, and admin operations |
| `MaxPollInterval` | `100 ms` | `10 ms` – `5 s` | Ceiling for adaptive backoff (`1 ms` doubling) when streams are empty |
| `ClaimIdleTime` | `60 s` | `5 s` – `1 h` | Minimum idle duration before `XAUTOCLAIM` reclaims pending entries |
| `ClaimInterval` | `5 s` | `1 s` – `1 h` (`<= ClaimIdleTime / 2` at `Start`) | Background auto-claim sweep interval |
| `MaxDeliveryCount` | `20` | `2` – `1000` | Dead-letters reclaimed entries with reason `delivery-limit` when exceeded |
| `MaxMessageBytes` | `4_202_496` | `1024` – `67_108_864` | Wire envelope cap (4 MiB + 8 KiB header budget); `Capabilities.MaxPayloadBytes = Max(0, MaxMessageBytes - 8192)` (defaults to `4_194_304`, matching `AsterMessagingBuilder.MaxMessageBodyBytes`). Redis holds entire streams in RAM — lower the limit for large messages. |
| `TrimInterval` | `30 s` | `TimeSpan.Zero` or `5 s` – `1 h` | Safe `XTRIM MINID ~` sweep period (`Zero` disables trimming) |
| `DeadLetterMaxLength` | `null` | `null` or `1000` – `1_000_000_000` | Optional `XTRIM MAXLEN ~` cap for `:dlq` streams |
| `HealthInterval` | `10 s` | `1 s` – `5 min` | Background `PING` cadence for `GetHealth()` |

## Capabilities

| Capability | Value |
|---|---|
| `PublisherConfirms` | `true` (`XADD` awaited per item or pipelined in `PublishBatch`) |
| `Durable` | `true` (depends on server persistence; see operational warnings below) |
| `Prefetch` | `true` (default `16` unacknowledged slots per endpoint) |
| `ConcurrentConsumers` | `true` (default `1` concurrent handler per endpoint) |
| `Ordering` | `false` |
| `Partitioning` | `false` |
| `Transactions` | `false` |
| `DelayedDelivery` | `false` |
| `DelayedRedelivery` | `false` |
| `TemporaryEndpoints` | `false` (no temporary request/reply queues) |
| `NativeDeadLettering` | `false` (adapter moves failed entries to `{p}:{e:<ep>}:dlq` then `XACK`s) |
| `MaxPayloadBytes` | `Math.Max(0, MaxMessageBytes - 8192)` |
| `MaxHeaderCount` | `64` |
| `MessagingSystem` | `"redis"` |

## Stream Topology, Heartbeat, Trimming, and DLQ

- **Keys and hash tags:** Contract streams use `{KeyPrefix}:{c:<MessageType>/v<SchemaVersion>}`, direct endpoint queues use `{KeyPrefix}:{e:<Endpoint>}`, and dead-letter streams use `{KeyPrefix}:{e:<Endpoint>}:dlq`. Names containing `{` or `}` are rejected, and formatted keys must fit within `512` UTF-8 bytes.
- **`Publish` vs `Send` vs `PublishBatch`:** `Publish` appends directly to the contract stream via `XADD` (`Confirmed = true`, `Routed = true`). `Send` verifies the destination endpoint consumer group (5-minute positive cache, 1-second negative cache; transient failures never poison the negative cache) and returns `Routed = false` without writing when no group exists. `PublishBatch` validates and routes all items, then pipelines valid `XADD` writes in a single `IBatch`.
- **Lease heartbeat & auto-claim:** Every `ClaimIdleTime / 3`, the transport verifies its own consumer PEL via `XPENDING` (dropping any entry already claimed by a peer and cancelling unstarted buffered processing) and refreshes idle timers via `XCLAIM ... 0 JUSTID` (chunks of 100) for all remaining owned unacknowledged entry IDs — including buffered prefetched items waiting for execution slots and items awaiting dead-letter retry. Reclaimed entries exceeding `MaxDeliveryCount` are enqueued onto the worker path with reason `delivery-limit` so dead-letter retries do not block background heartbeats for other endpoints.
- **Safe trimming and idle consumer cleanup:** Every `TrimInterval`, the transport computes `MINID` across all consumer groups on each stream using the minimum of each group's lowest pending ID or `last-delivered-id` before issuing `XTRIM MINID ~`. Streams with zero groups are cleared atomically using a single-key Lua script that checks `XINFO GROUPS` before calling `XTRIM MAXLEN 0`. Consumers idle for > 1 hour with zero pending entries are removed using a single-key Lua script that checks `XPENDING` atomically before `XGROUP DELCONSUMER`.
- **Dead-letter ordering and admin:** Failed deliveries (`rejected`, `consumer-faulted`, `delivery-limit`) are written to `{KeyPrefix}:{e:<ep>}:dlq` **before** `XACK` on the primary stream. Write failures enter exponential backoff (`1 s` to `30 s`) and set `GetHealth()` to `Degraded` (`"dead-letter-blocked"`) without dropping heartbeats. `Inspect` uses `XRANGE` without returning payloads; `Requeue` republishes to the endpoint stream stripping `aster-dead-letter-*` and `aster-original-*` fields before `XDEL`.

## Security, Health, and Operational Limitations

- **No secrets or `ConfigurationOptions.ToString()`:** Credentials are read via delegates once at `Start` and cached in memory across reconnects, TLS enforces certificate validation (`UseTls = true`), `ConfigurationOptions.ToString()` is never called, logs use fixed messages in EventId range `2801`–`2831` with no payloads, hosts, or credentials, and the main multiplexer runs with `AllowAdmin = false` and `BacklogPolicy.FailFast`.
- **Startup eviction-policy probe:** At `Start`, a short-lived admin connection (`AllowAdmin = true`) reads `INFO memory` and disposes immediately. Any `maxmemory_policy` other than `noeviction` logs Warning `2802` and degrades health (`"eviction-policy-unsafe"`); if `INFO` is disabled on a managed service, Warning `2803` is logged and health reports `Degraded` (`"eviction-policy-unknown"`) without failing startup.
- **Memory footprint (`MaxMessageBytes`):** Redis retains the entire stream in RAM — if you expect large payloads or operate under tight memory constraints, lower `MaxMessageBytes` (and `AsterMessagingBuilder.MaxMessageBodyBytes`) below the 4 MiB default.
- **Known limitations:** Redis Streams durability relies on Redis server persistence (`appendonly yes` with appropriate `appendfsync`); asynchronous replication failover can still drop acknowledged writes. Orphaned consumer groups pin the safe trim watermark and retain stream memory until deleted. Redis is **not** provided as an outbox, inbox, or saga store. Standalone Redis (`7.4-alpine`) is tested; Redis Cluster and Sentinel are unverified and unsupported. Guarantees are **at-least-once**; pair with durable idempotency (such as an Inbox store) when duplicate suppression is required.

## Contract Suite Skip Whitelist

The `Aster.Messaging.Transport.Redis.IntegrationTests` suite enforces the exact contract whitelist from tech design §7.6:

| Skipped `TransportContractTests` Case | Reason / Replacement |
|---|---|
| `Queue_Full_PublishWaits_ResumesAfterConsume` | Redis Streams are broker-backed without an in-memory client queue cap; covered by prefetch bounds and throughput benchmarks |
| `Queue_Full_PublishWaits_CancellationUnblocks` | No bounded client-side enqueue wait queue |
| `Stop_QueuedNotStarted_Discarded` | Replaced by `Redis_Stop_QueuedNotStarted_RedeliveredAfterRestart` (durable broker streams persist entries across consumer stop) |
| `Provision_Idempotent_SameSet_NoDuplicateBindings` | Replaced by `Redis_Provision_Idempotent_SameSet_NoDuplicateGroups` (verifies idempotent consumer-group creation) |
