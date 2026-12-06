# Health Checks (`Aster.Messaging.HealthChecks`)

`Aster.Messaging.HealthChecks` registers ASP.NET Core / `Microsoft.Extensions.Diagnostics.HealthChecks` readiness probes for the messaging runtime transports and the transactional outbox.

> **Readiness vs. liveness:** Register both `AddAsterMessaging` and `AddAsterOutbox` as **readiness** checks (for example tagged with `"ready"`), never as liveness probes. A transient broker outage, outbox backlog spike, or SQL query timeout should stop routing new traffic to the instance rather than trigger container restart loops.

## Registration

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

builder.Services.AddHealthChecks()
    .AddAsterMessaging(
        name: "aster-messaging",
        failureStatus: HealthStatus.Unhealthy,
        tags: ["ready"])
    .AddAsterOutbox(
        options =>
        {
            options.DegradedPendingThreshold = 10_000;
            options.DegradedOldestPendingAge = TimeSpan.FromMinutes(5);
            options.UnhealthyDeadLetteredThreshold = long.MaxValue; // default: never Unhealthy solely for DLQ
            options.QueryTimeout = TimeSpan.FromSeconds(5);
        },
        name: "aster-outbox",
        tags: ["ready"]);
```

## Transport Readiness (`AddAsterMessaging`)

`AsterMessagingHealthCheck` performs **zero network I/O** (`O(1)`):

1. If `IMessageBusState` is missing or `IsStarted == false`, returns `failureStatus` (`"bus-not-started"`).
2. Otherwise evaluates `IMessageBusState.GetTransportHealth(transportName)` across every configured transport and returns the worst `TransportHealthStatus` (`Healthy < Degraded < Unhealthy`).
3. Health `data` maps each transport name to a validated machine-readable code matching `^[a-z0-9-]{1,64}$` (any non-conforming text from custom transports is sanitized to `"healthy"`, `"degraded"`, or `"unhealthy"` so hosts/URIs can never leak).

### Built-in Transport Probe Codes

- **InMemory (`InMemoryTransport`):** `Healthy` (`"healthy"`), `Unhealthy` (`"transport-not-started"` or `"transport-stopped"`).
- **RabbitMQ (`RabbitMqTransport`):**
  - `Healthy` (`"healthy"`) when both publish and consumer connections (or the single shared connection when `SeparateConsumerConnection = false`) are open, all durable consumers are active, and all temporary reply consumers are attached.
  - `Degraded` (`"transport-recovering"`) when either connection is closed/recovering, `Degraded` (`"publish-connection-blocked"`) when the broker raised a `connection.blocked` resource alarm on the publish connection, `Degraded` (`"durable-consumer-paused"`) when any durable consumer remains paused (for example during pause-hysteresis dwell or after a publish-confirm timeout) while connections are open, or `Degraded` (`"reply-endpoint-detached"`) when a temporary reply consumer is detached.
  - `Unhealthy` (`"transport-not-started"`, `"transport-faulted"`, or `"transport-stopped"`).
- **Kafka (`KafkaTransport`):**
  - `Healthy` (`"healthy"`) when initial metadata succeeded and the latest metadata check succeeded within `2 × HealthInterval`.
  - `Degraded` (`"connecting"`, `"broker-degraded"`, or `"metadata-stale"`).
  - `Unhealthy` (`"not-started"`, `"stopped"`, `"dead-letter-blocked"` when reduced DLQ copy produce fails due to authorization/missing topic, `"broker-fatal-error"`, or `"consumer-fatal-error"`).

## Outbox Readiness (`AddAsterOutbox`)

`AsterOutboxHealthCheck` checks outbox backlog health without table scans:

1. If an in-process `OutboxDispatcher` is running with `StatisticsInterval > TimeSpan.Zero`, the check reads its cached `OutboxStatistics` snapshot (valid for up to `2 × StatisticsInterval`) without hitting SQL Server.
2. Otherwise (for example, in an API host that enqueues to the outbox while a separate worker runs the dispatcher), it queries `IOutboxAdmin.GetStatistics(ct)` bounded by `AsterOutboxHealthCheckOptions.QueryTimeout` (default `5 s`).
3. If `IOutboxAdmin` is unavailable or the query fails/times out, it returns `failureStatus` with description `"outbox-statistics-unavailable"` (no exception message leaked).
4. Evaluates thresholds in order:
   - `DeadLettered >= UnhealthyDeadLetteredThreshold` → `failureStatus` (`"outbox-dead-lettered-threshold-exceeded"`)
   - `Pending >= DegradedPendingThreshold` or `OldestPendingAge >= DegradedOldestPendingAge` → `Degraded` (`"outbox-backlog-degraded"`)
   - Otherwise → `Healthy` (`"outbox-healthy"`), reporting `pending`, `leased`, `dead_lettered`, and `oldest_pending_age_seconds` in `data`.
