# ASTER — Tech Design Pha 4 (RabbitMQ) & Pha 5 (EF Core + SQL Server Outbox/Inbox)

Bổ sung cho [tech-design.md](tech-design.md) (Pha 0–3, §8 vẫn có hiệu lực). Nguồn sự thật: blueprint §5.5, §5.6, §6, §10–§12, §14 Pha 4–5. Docker có sẵn (27.2, linux) → integration test dùng Testcontainers.

## 0. Package & phụ thuộc mới

| Package | Tham chiếu | NuGet |
|---|---|---|
| `Aster.Messaging.Transport.RabbitMQ` | Transport.Abstractions, Messaging.Abstractions | `RabbitMQ.Client` 7.3.0, M.E.Logging.Abstractions |
| `Aster.Messaging.Persistence.Abstractions` | Messaging.Abstractions | — (BCL) |
| `Aster.Messaging.Persistence.EFCore` | Persistence.Abstractions, Aster.Messaging (runtime), Messaging.Abstractions, Transport.Abstractions | `Microsoft.EntityFrameworkCore.Relational` (net8→8.0.34, net10→10.0.15, net11→11.0.0), M.E.Hosting/Logging/Options/DI abstractions |
| `Aster.Messaging.Persistence.SqlServer` | Persistence.EFCore, Persistence.Abstractions, Messaging.Abstractions | `Microsoft.EntityFrameworkCore.SqlServer` (cùng bảng version theo TFM) |

- CPM: `PackageVersion` có `Condition="'$(TargetFramework)' == 'net8.0'"`… cho EF Core (ADR-016).
- Không package nào khác được tham chiếu RabbitMQ hay EF Core (architecture tests cập nhật allow-list theo từng project; chỉ adapter tương ứng được có `RabbitMQ.*` / `Microsoft.EntityFrameworkCore*` / `Microsoft.Data.SqlClient` + phụ thuộc bắc cầu của nó).
- Persistence.EFCore **không** tham chiếu RabbitMQ; RabbitMQ adapter **không** tham chiếu module business assembly hay EF.

## 1. Bổ sung runtime `Aster.Messaging` (additive, Pha 3 API giữ nguyên)

Cần cho dispatcher Outbox và Inbox; thêm vào `PublicAPI.Unshipped.txt`:

```csharp
namespace Aster.Messaging;
/// Raw-envelope access to started transports (for outbox dispatch). Throws InvalidOperationException if bus not started, ArgumentException if unknown.
public interface ITransportEnvelopePublisher
{
    Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default);
    Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default);
}
/// Builds an envelope exactly as IPublishEndpoint would (contract id, limits, serializer, TimeProvider, trace) without sending.
public interface IMessageEnvelopeFactory
{
    MessageEnvelope Create(object message, MessageOptions? options = null);
}
/// Consume middleware resolved from the per-message scope; registered order = outermost first.
public interface IConsumeMiddleware
{
    Task Invoke(ConsumeMiddlewareContext context, Func<Task> next);
}
public sealed class ConsumeMiddlewareContext
{   public ConsumeContext ConsumeContext { get; } public Type ConsumerType { get; } public string EndpointName { get; } public string TransportName { get; } public IServiceProvider Services { get; } }
// AsterMessagingBuilder:
public AsterMessagingBuilder UseConsumeMiddleware<TMiddleware>() where TMiddleware : class, IConsumeMiddleware; // registered scoped
```
Middleware chạy **sau** validate envelope + deserialize, **trước** consumer, trong cùng DI scope của message. Exception của middleware xử lý như exception consumer (ack contract §8.3).

## 2. Pha 4 — `Aster.Messaging.Transport.RabbitMQ` (namespace `Aster.Messaging.Transport.RabbitMQ`)

```csharp
public sealed class RabbitMqTransport : IMessageTransport
{   // ctor(ILogger<RabbitMqTransport>? logger = null)
    public RabbitMqTransport ConnectionString(string uri);       // amqp:// | amqps:// (TLS). Required. Never logged (credentials).
    public bool PublisherConfirms { get; set; } = true;           // false → capability PublisherConfirms=false; Publish returns Confirmed=false → runtime throws (§8.3) — documented: only for tests
    public bool AutomaticRecovery { get; set; } = true;
    public string? ClientProvidedName { get; set; }
    public TimeSpan InitialConnectRetryDelay { get; set; } = TimeSpan.FromSeconds(1);   // exponential x2, cap 30s, retries until Start's ct cancelled
    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(30);
    public int PublisherChannelCount { get; set; } = 1;          // ≥1; each channel used by one publisher at a time (SemaphoreSlim)
}
```
- Setter sau `Start` → `InvalidOperationException`. URI không hợp lệ / thiếu → `MessagingConfigurationException` lúc `Start` (message **không** chứa URI/credential).
- **Capabilities:** `PublisherConfirms=true(cfg)`, `Durable=true`, `Prefetch=true`, `ConcurrentConsumers=true`, `NativeDeadLettering=true`, `DelayedDelivery=false`, `Ordering=false`, `Transactions=false`, `Partitioning=false`, `MaxPayloadBytes=null`, `MaxHeaderCount=null`.
- **Topology (tất định, idempotent, khai báo lúc `Provision`/lần publish đầu, cache):**
  - Mỗi contract id → exchange `fanout` durable tên `aster.<name>.v<version>` (vd. `aster.orders.order-created.v1`).
  - Endpoint → queue durable tên = endpoint name (`Durable=false` → non-durable, auto-delete=false, exclusive=false); bind vào exchange của từng contract id; queue có `x-dead-letter-exchange` **không** dùng (dead-letter tường minh, xem dưới).
  - Dead-letter queue: `<endpoint>.dead-letter` durable, bind qua exchange direct `aster.dead-letter` routing key = endpoint name.
  - `Provision` cùng tên khác tập contract → `InvalidOperationException` (trong phạm vi tiến trình; không xoá binding cũ trên broker — ghi doc).
- **Publish(envelope):** `BasicPublishAsync` tới exchange contract, `mandatory: false` (sự kiện không người nghe là hợp lệ), persistent (`DeliveryMode=2`). Exchange chưa tồn tại → khai báo trước (cache). Kết quả: `Confirmed = ack của broker`; `Routed = true` (fanout không trả về). 
- **Send(envelope, dest):** default exchange `""`, routing key = `dest`, **`mandatory: true`**; `basic.return` → `Routed=false` (runtime ném `UnroutableMessageException`). Positive confirm **không** đủ chứng minh routable (blueprint §5.5) → test riêng.
- **Mapping envelope ↔ AMQP:** `MessageId`, `CorrelationId`, `ContentType`, `Type = MessageType`, `Timestamp = CreatedAtUtc (unix s)`; headers: `aster-schema-version`, `aster-created-at` (ISO-8601 round-trip), `aster-causation-id`, `traceparent`, `aster-tenant-id`, `aster-partition-key`; header người dùng giữ nguyên tên. Header người dùng có tiền tố `aster-` hoặc trùng `traceparent` → `ArgumentException` khi publish (runtime validate, áp mọi transport). Header AMQP nhận về: chỉ nhận giá trị `byte[]`/string (UTF-8); kiểu khác → message `rejected`.
- **Consumer:** channel riêng mỗi endpoint, `BasicQos(prefetchCount = PrefetchCount ?? 16)`, `consumerDispatchConcurrency = ConcurrentMessageLimit ?? 1`, manual ack, `autoAck=false`. Body **copy** sang `byte[]` trước khi xử lý bất đồng bộ.
  - Handler OK → `BasicAck`.
  - OCE khi đang Stop → `BasicNack(requeue: true)` (abandon → broker giao lại).
  - Exception khác → publish bản sao tới `aster.dead-letter`/`<endpoint>` (mandatory, confirm) với header `aster-dead-letter-reason` (`rejected`|`consumer-faulted`), `aster-exception-type`, `aster-original-endpoint`; sau confirm → `BasicAck` bản gốc. Publish DLQ lỗi → `BasicNack(requeue: true)` + log (không mất; có thể trùng — at-least-once, ghi doc). **Không hot-loop**: không requeue sau lỗi handler.
  - `DeliveryCount` = `x-delivery-count` (quorum) nếu có, ngược lại `Redelivered ? 2 : 1`.
- **Connection/recovery:** 1 connection long-lived (`AutomaticRecoveryEnabled`, `TopologyRecoveryEnabled = AutomaticRecovery`). Kết nối ban đầu thất bại → retry backoff tới khi `Start(ct)` huỷ. Channel publisher dùng `CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true)`; publish được bảo vệ bởi `SemaphoreSlim` per channel (không dùng channel đồng thời không đồng bộ).
- **Không** lộ `IConnection`, `IChannel`, delivery tag, `BasicProperties` trong public API.
- Log: không log body, không log URI/credential; log endpoint, contract id, message id.
- `Stop`: dừng consumer (basic.cancel), drain in-flight theo §8.3, đóng channel/connection. Lifecycle state machine như InMemory.

## 3. Pha 5 — Persistence

### 3.1 `Aster.Messaging.Persistence.Abstractions` (namespace `Aster.Messaging.Persistence`)
```csharp
public enum OutboxDeliveryStatus : byte { Pending = 0, Leased = 1, Published = 2, DeadLettered = 3 }
public sealed record ClaimedOutboxDelivery(Guid DeliveryId, Guid LeaseToken, int AttemptCount, string TransportName, string Destination, string? RoutingKey, MessageEnvelope Envelope);
public interface IOutboxStore
{
    Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(int batchSize, TimeSpan leaseDuration, CancellationToken cancellationToken = default);
    Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default);     // false = lease lost (stale)
    Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default);
    Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default);
    Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default);      // back to Pending, no attempt penalty
}
public interface IMessagingCleanupStore
{   Task<int> DeletePublishedOlderThan(TimeSpan age, int batchSize, CancellationToken ct = default);   // never Pending/Leased/DeadLettered
    Task<int> DeleteProcessedInboxOlderThan(TimeSpan age, int batchSize, CancellationToken ct = default); }
public static class OutboxDestinations { public const string PublishPrefix = "publish:"; public const string SendPrefix = "send:"; }
```
`error` bị cắt ≤ 4000 ký tự, chỉ chứa `exception.GetType().FullName` + mã lỗi transport (**không** message chứa payload).

### 3.2 `Aster.Messaging.Persistence.EFCore` (namespace `Aster.Messaging.Persistence.EntityFrameworkCore`)
```csharp
public sealed class OutboxMessage  { Guid Id; string MessageType; int SchemaVersion; string ContentType; string Payload; string Headers; DateTime CreatedAtUtc; string? CorrelationId; string? CausationId; string? TraceParent; string? TenantId; string? PartitionKey; ICollection<OutboxDelivery> Deliveries; }  // properties { get; set; }
public sealed class OutboxDelivery { Guid Id; Guid OutboxMessageId; string TransportName; string Destination; string? RoutingKey; OutboxDeliveryStatus Status; int AttemptCount; DateTime NextAttemptAtUtc; Guid? LeaseToken; DateTime? LeaseUntilUtc; DateTime CreatedAtUtc; DateTime? PublishedAtUtc; DateTime? DeadLetteredAtUtc; string? LastError; }
public sealed class InboxMessage   { string ConsumerName; string TransportName; string MessageId; string MessageType; DateTime ProcessedAtUtc; }

public static class AsterMessagingModelBuilderExtensions
{
    public static ModelBuilder ConfigureAsterOutboxEntities(this ModelBuilder modelBuilder, string schema = "messaging", bool excludeFromMigrations = true);
    public static ModelBuilder ConfigureAsterInboxEntities(this ModelBuilder modelBuilder, string schema = "messaging", bool excludeFromMigrations = true);
}
public interface IOutboxPublisher<TDbContext> where TDbContext : DbContext
{   Task EnqueueAsync<TMessage>(TMessage message, OutboxPublishOptions? options = null, CancellationToken cancellationToken = default) where TMessage : notnull; }
public sealed class OutboxPublishOptions : MessageOptions
{   public IList<string> Transports { get; }  // empty → AsterOutboxOptions.DefaultTransport
    public string? SendTo { get; set; } }     // null → publish (Destination "publish:<name>/v<n>"); else "send:<endpoint>"
public sealed class AsterOutboxOptions
{   public string Schema { get; set; } = "messaging"; public string? DefaultTransport { get; set; } }
public sealed class AsterInboxOptions
{   public string Schema { get; set; } = "messaging"; public ISet<Type> Consumers { get; } }   // consumers whose consume runs inside the inbox tx
public sealed class OutboxDispatcherOptions
{   int BatchSize = 50; TimeSpan LeaseDuration = 30s; TimeSpan PollInterval = 1s; int MaxAttempts = 10; TimeSpan InitialRetryDelay = 1s; TimeSpan MaxRetryDelay = 5min; double JitterFactor = 0.2; bool Enabled = true; }

namespace Microsoft.Extensions.DependencyInjection;
public static class AsterOutboxServiceCollectionExtensions
{
    public static IServiceCollection AddAsterOutbox<TDbContext>(this IServiceCollection services, Action<AsterOutboxOptions>? configure = null) where TDbContext : DbContext;
    public static IServiceCollection AddAsterInbox<TDbContext>(this IServiceCollection services, Action<AsterInboxOptions> configure) where TDbContext : DbContext;
    public static IServiceCollection AddAsterOutboxDispatcher(this IServiceCollection services, Action<OutboxDispatcherOptions>? configure = null); // needs an IOutboxStore (SqlServer package)
}
```
- `EnqueueAsync`: dựng envelope qua `IMessageEnvelopeFactory` (cùng validate như Publish), `db.Add(OutboxMessage)` + một `OutboxDelivery` (Pending, `NextAttemptAtUtc = now`) **mỗi transport**; **không** `SaveChanges`. Transport không tồn tại trong topology → `ArgumentException`. Không có transport nào (không DefaultTransport, không `Transports`) → `InvalidOperationException`. `Payload` = UTF-8 string của body serializer (content type JSON bắt buộc; serializer non-JSON → `NotSupportedException` ở Pha 5).
- `AddAsterOutbox` gọi 2 lần cho cùng `TDbContext` → `InvalidOperationException`. `TDbContext` không gọi `ConfigureAsterOutboxEntities` → lỗi rõ ràng khi enqueue lần đầu (`InvalidOperationException` "entity not mapped").
- **Dispatcher (`BackgroundService`):** vòng: `Claim(BatchSize, LeaseDuration)` → mỗi delivery: `ITransportEnvelopePublisher.Publish/Send` (theo prefix Destination) với timeout `< LeaseDuration` → `Confirmed && Routed` ⇒ `MarkPublished`; `Routed=false` (send) hoặc exception ⇒ `AttemptCount >= MaxAttempts` ? `MarkDeadLettered` : `Reschedule(delay = min(Max, Initial·2^(n-1)) ± jitter)`; trả `false` (lease mất) → log, bỏ qua. Không giữ transaction SQL khi chờ broker. Shutdown: `ReleaseLease` những delivery chưa xử lý trong batch. Không có việc → chờ `PollInterval` (qua `TimeProvider`). Lỗi store → log + backoff, không crash host. Crash sau confirm trước mark → lần sau publish lại (**duplicate, không mất**, ghi doc + test).
- **Inbox middleware** (`IConsumeMiddleware`, đăng ký bởi `AddAsterInbox`): chỉ áp cho consumer trong `Consumers`. Flow: lấy `TDbContext` từ scope → `CreateExecutionStrategy().ExecuteAsync` → `BeginTransaction` → add `InboxMessage(ConsumerName = endpoint name, TransportName, MessageId, MessageType)` → `SaveChanges`; vi phạm khoá (phân loại qua `IDbUniqueViolationClassifier`, SqlServer: 2627/2601) → rollback, **return** (duplicate ⇒ ACK) + log debug → `next()` (consumer dùng **cùng scoped DbContext** và có thể `EnqueueAsync` outbox) → `SaveChanges` → `Commit`. Exception → rollback (Inbox không commit) → ném tiếp (ack contract). Consumer có trong `Consumers` nhưng `TDbContext` không map inbox → lỗi lúc start. Consumer tự gọi `SaveChanges` vẫn nằm trong transaction.
- `TenantId` không phải authorization (doc).

### 3.3 `Aster.Messaging.Persistence.SqlServer` (namespace `Aster.Messaging.Persistence.SqlServer`)
```csharp
public sealed class AsterMessagingSchemaDbContext : DbContext   // owns messaging schema migrations; not a business context
{ public AsterMessagingSchemaDbContext(DbContextOptions<AsterMessagingSchemaDbContext> options); }
public static class AsterSqlServerMessagingServiceCollectionExtensions
{
    // registers IOutboxStore + IMessagingCleanupStore + IDbUniqueViolationClassifier backed by SQL Server
    public static IServiceCollection AddAsterSqlServerOutboxStore(this IServiceCollection services, string connectionString, string schema = "messaging");
    public static IServiceCollection AddAsterMessagingSchema(this IServiceCollection services, string connectionString, string schema = "messaging"); // registers AsterMessagingSchemaDbContext
}
public static class AsterMessagingSchemaMigrator
{   public static Task MigrateAsync(IServiceProvider services, CancellationToken cancellationToken = default); } // explicit call; never automatic
```
- `connectionString` không được log/đưa vào exception.
- Schema: đúng blueprint §6.1 + `OutboxDeliveries.CreatedAtUtc`; PK/FK (`ON DELETE CASCADE` từ Messages→Deliveries); unique `(OutboxMessageId, TransportName, Destination)`; index claim `(Status, NextAttemptAtUtc, LeaseUntilUtc, CreatedAtUtc)`; index cleanup `(Status, PublishedAtUtc)`, `InboxMessages(ProcessedAtUtc)`; `Status tinyint`; `datetime2`; độ dài nvarchar như §6.1.
- Migration EF (`Migrations/`) sinh bằng `dotnet ef` qua project design-time `eng/Aster.Messaging.Migrations.Design` (không packable, net10.0). Migration name `InitialMessagingSchema`. Schema name cấu hình được qua `IModelCacheKeyFactory`/`HasDefaultSchema` → **v1 chỉ hỗ trợ `messaging` cho migration** (schema khác → `NotSupportedException` ở `MigrateAsync`; mapping entity vẫn nhận schema) — ghi ADR-016.
- **Claim SQL** (một câu lệnh, transaction ngắn, `READCOMMITTEDLOCK` để không đọc snapshot khi bật RCSI):
```sql
WITH c AS (
  SELECT TOP (@batch) d.*
  FROM [messaging].[OutboxDeliveries] d WITH (UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK)
  WHERE (d.Status = 0 AND d.NextAttemptAtUtc <= SYSUTCDATETIME())
     OR (d.Status = 1 AND d.LeaseUntilUtc < SYSUTCDATETIME())
  ORDER BY d.NextAttemptAtUtc, d.CreatedAtUtc)
UPDATE c SET Status = 1, LeaseToken = NEWID(), LeaseUntilUtc = DATEADD(millisecond, @leaseMs, SYSUTCDATETIME()), AttemptCount = AttemptCount + 1
OUTPUT inserted.Id, inserted.LeaseToken, inserted.AttemptCount, inserted.TransportName, inserted.Destination, inserted.RoutingKey, inserted.OutboxMessageId;
```
  rồi đọc `OutboxMessages` theo các `OutboxMessageId`. Mọi completion: `UPDATE … WHERE Id=@id AND LeaseToken=@token AND Status=1` → rows=1 ⇒ true. Thời gian lease theo **UTC của DB**. Tham số hoá toàn bộ (không nối chuỗi trừ tên schema đã validate `^[A-Za-z_][A-Za-z0-9_]{0,127}$`).
- Cleanup: `DELETE TOP (@n)` chỉ `Status = 2` (Published) và message không còn delivery nào khác `≠ 2`; inbox theo `ProcessedAtUtc`. Không bật tự động (không có hosted cleanup mặc định ở Pha 5).

### 3.4 Sample `samples/ModularMonolith.Sample` (net10.0, console + Generic Host)
Hai module `Orders` và `Inventory`, mỗi module một DbContext (schema `orders` / `inventory`) cùng một DB, cả hai map bảng `messaging.*` với `excludeFromMigrations: true`; `AsterMessagingSchemaDbContext` tạo schema messaging. Orders tạo đơn + `EnqueueAsync(OrderCreated)` + `SaveChanges`; dispatcher publish qua RabbitMQ (hoặc InMemory với `--in-memory`); Inventory consumer qua Inbox giảm tồn kho. Đọc connection string từ cấu hình (`ConnectionStrings:Sql`, `RabbitMQ:Uri`) — không hardcode secret; README hướng dẫn chạy với `docker compose` (file `samples/ModularMonolith.Sample/docker-compose.yml`, mật khẩu chỉ đọc từ biến môi trường `.env` không commit, có `.env.example` placeholder).

## 4. Test (Testcontainers; Docker có sẵn)
- `tests/Integration/RabbitMQ/Aster.Messaging.Transport.RabbitMQ.IntegrationTests`: `RabbitMqTransportContractTests : TransportContractTests` (**cùng suite** với InMemory; test không áp dụng ghi `Skip` kèm lý do khác biệt ngữ nghĩa) + riêng: unroutable send (mandatory return) dù confirm dương; publisher confirm; broker đóng mọi connection (`rabbitmqctl close_all_connections`) → tự recover, publish/consume tiếp; initial connect thất bại (container chưa chạy, port cố định) → retry rồi thành công khi broker lên; abandon khi Stop → message được giao lại; dead-letter có header lý do; channel publisher không bị dùng đồng thời (publish song song 500 message, tất cả confirm). Image `rabbitmq:4-management` pin tag.
- `tests/Integration/SqlServer/Aster.Messaging.Persistence.SqlServer.IntegrationTests` (image `mcr.microsoft.com/mssql/server:2022-latest` pin tag): migration tạo đúng bảng/index; outbox atomic (business row + outbox commit/rollback cùng nhau); 2 module DbContext map chung bảng, migration module không chứa bảng messaging; N dispatcher đồng thời không cùng giữ một lease còn hạn; stale lease không mark được delivery đã bị reclaim; RCSI bật vẫn đúng; crash sau confirm trước mark → duplicate không mất; inbox: consumer lỗi trước commit → rollback inbox + business; duplicate sau commit bị inbox chặn; cleanup không xoá Pending/Leased/DeadLettered; retry backoff + dead-letter sau MaxAttempts; end-to-end với RabbitMQ container.
- Integration tests multi-target net8/10/11; container dùng chung theo collection fixture; mỗi test DB/queue riêng (tên ngẫu nhiên).
- Architecture tests mở rộng allow-list cho 4 project mới.

## 5. Ngoài phạm vi lượt này
Pha 6 (retry policy abstraction/redelivery delay RabbitMQ, OpenTelemetry package, health checks, cleanup hosted service), Pha 7–9.

---

## 6. [revise] Phản biện Plan vòng 1 — **ghi đè các mục trên**

Nguồn: `security-code-reviewer` (S4-B1..B14, S4-N1..20), `qa-verifier` (Q4-B1..B2, Q4-P1). Mọi BLOCKER/P1 **chấp nhận**; `[ruling]` cho các điểm cần chọn ghi ở cuối mục.

### 6.1 Dispatcher / Outbox
- **Confirm (S4-B1):** chỉ `Confirmed && Routed` ⇒ `MarkPublished`. `!Confirmed` = lỗi tạm thời (Reschedule). `AddAsterOutboxDispatcher` fail lúc start nếu transport đích có `PublisherConfirms == false`.
- **Lease theo batch (S4-B2):** `OutboxDispatcherOptions.PublishTimeout = 10s`; validate lúc start `PublishTimeout * 2 < LeaseDuration` (mặc định 30s). Stopwatch bắt đầu **trước** `Claim`; trước mỗi delivery nếu `elapsed + PublishTimeout ≥ LeaseDuration - 2s` → `ReleaseLease` phần còn lại của batch.
- **Claim SQL (S4-B3, S4-N1):** khi claim đặt luôn `NextAttemptAtUtc = LeaseUntilUtc`; predicate **chỉ** `d.Status IN (0,1) AND d.NextAttemptAtUtc <= SYSUTCDATETIME() AND d.TransportName IN (@t0..@tn)` `ORDER BY d.NextAttemptAtUtc, d.CreatedAtUtc`. Filtered index `IX_OutboxDeliveries_Claim (NextAttemptAtUtc, CreatedAtUtc) INCLUDE (TransportName) WHERE Status < 2` (lệch index blueprint §6.1 → ADR-016). Batch có `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`; command không enlist ambient transaction (`Enlist=false` trên connection riêng của store). `OUTPUT … INTO @claimed` rồi `SELECT` (an toàn với trigger). Test: backlog 100k + 8 worker, không có khoá `OBJECT` X trong `sys.dm_tran_locks`; token `NEWID()` khác nhau mỗi hàng.
- **Transport không sẵn sàng (S4-B4):** bus chưa Started/Stopping, lỗi kết nối, timeout ⇒ `ReleaseLease` cả batch **không tăng attempt** (Release trừ lại 1 attempt đã cộng khi claim — S4-N2) + backoff toàn dispatcher (circuit: 1s→30s). Chỉ lỗi gắn message (`Routed=false`, `ArgumentException` validate, `!Confirmed` nack) mới tính attempt. Dispatcher chờ tín hiệu bus started (`IMessagingTopology`/hosted service readiness — runtime thêm `internal`/public `IMessagingBusState { Task Started { get; } }`… **ruling: public `IMessageBusState` với `bool IsStarted` + `Task WhenStarted(CancellationToken)`**, additive).
- **Lọc transport (S4-B5):** `IOutboxStore.Claim(int batchSize, TimeSpan leaseDuration, IReadOnlyCollection<string> transportNames, CancellationToken)` — chỉ claim delivery thuộc transport mà tiến trình có. Transport lạ **không bao giờ** dead-letter. Doc: outbox + InMemory nhiều replica là vô nghĩa.
- **MessageId (S4-B6) [ruling]:** thêm cột `OutboxMessages.MessageId nvarchar(128) NOT NULL` + unique index; dispatch dùng đúng chuỗi đã enqueue. Ghi ADR-016 (lệch §6.1).
- **Poison crash-loop (Q4-P1):** delivery claim được với `AttemptCount > MaxAttempts` ⇒ `MarkDeadLettered("max-attempts-exceeded")` không publish. Delivery mồ côi / envelope không còn hợp lệ ⇒ dead-letter ngay (S4-N4).
- **Đồng hồ (Q4-P1, S4-N3):** `OutboxDeliveries.NextAttemptAtUtc` và `CreatedAtUtc` có `DEFAULT SYSUTCDATETIME()` (EF `HasDefaultValueSql`, giá trị CLR mặc định ⇒ dùng default DB); `Reschedule` tính `DATEADD(ms, @delayMs, SYSUTCDATETIME())` trong DB. `OutboxMessages.CreatedAtUtc` = `envelope.CreatedAtUtc`.
- Lỗi SQL trong `MarkPublished` ⇒ không Reschedule, để lease hết hạn (duplicate, không mất). Release lúc shutdown dùng token riêng timeout 5s.
- `Transports` trong `OutboxPublishOptions` được chuẩn hoá về tên canonical và loại trùng (S4-N10). Thêm overload `EnqueueAsync(TDbContext db, TMessage message, …)` cho trường hợp context không lấy từ DI.
- Cleanup xoá theo **message** khi **mọi** delivery `Published` và `PublishedAtUtc < cutoff` (S4-N19).

### 6.2 Inbox
- **Retry strategy (S4-B7):** mỗi lần thử trong `ExecuteAsync`: `ChangeTracker.Clear()` đầu lần thử; doc: consumer có thể chạy lại khi lỗi tạm thời được retry.
- **Phân loại duplicate (S4-B8):** chỉ là duplicate khi `DbUpdateException.Entries` gồm **đúng một** entry `InboxMessage` **và** lỗi SQL 2627/2601 trên constraint PK của inbox (tên constraint tường minh `PK_InboxMessages`). Insert inbox `SaveChanges` được gọi khi tracker chỉ chứa entry inbox (assert). Lỗi unique của nghiệp vụ ⇒ exception ⇒ dead-letter.
- `ConsumerName` = endpoint name; validate lúc start ≤ 200 ký tự (S4-N9). Một consumer thuộc 2 `AddAsterInbox` ⇒ fail start. Inbox middleware luôn là **trong cùng** (sát consumer), runtime tự giữ thứ tự (không lấy `IEnumerable<>` từ DI). `CommitAsync(CancellationToken.None)`.
- Schema được đối chiếu lúc start qua `FindEntityType(...).GetSchema()` giữa `ConfigureAster*`, options và store (S4-N11).

### 6.3 RabbitMQ
- **Queue type & DLX (S4-B9, S4-B12) [ruling]:** endpoint queue luôn **quorum, durable**, args cố định ngay Pha 4: `x-queue-type=quorum`, `x-dead-letter-exchange=aster.dead-letter`, `x-dead-letter-routing-key=<endpoint>`, `x-dead-letter-strategy=at-least-once`, `overflow=reject-publish`. Đường chính: republish có header lý do rồi ack; republish thất bại ⇒ `BasicReject(requeue:false)` (broker dead-letter nguyên tử, lý do trong `x-death`). Không bao giờ `Nack(requeue:true)` sau lỗi handler. 406 PRECONDITION_FAILED khi declare ⇒ `MessagingConfigurationException` rõ ràng. `Durable=false` tường minh ⇒ `UnsupportedTransportCapabilityException` (RabbitMQ 4 deprecate transient non-exclusive queue). Pha 6 retry dùng exchange/queue riêng, không đổi args queue chính. ADR-016.
- **Header broker (S4-B10):** mọi key `x-*` bị bỏ qua khi map sang envelope (`x-delivery-count` đọc riêng cho `DeliveryCount`) và không tính vào giới hạn header. Header `aster-*` lạ phía nhận bị bỏ.
- **Channel/consumer recovery (S4-B11):** nghe `ChannelShutdownAsync` + consumer cancel (`basic.cancel` từ broker) ⇒ tạo lại channel/consumer với backoff 1s→30s, xoá cache topology liên quan, log Error. `AutomaticRecovery=false` + mất kết nối ⇒ transport chuyển trạng thái Faulted, log Critical (S4-N16).
- **Startup (S4-B14) [ruling]:** `StartupConnectMode { Block = 0, Background = 1 }`, mặc định **Block** (fail-visible; huỷ bằng ct của host). `Background`: transport Started chưa kết nối, publish ném lỗi "transport unavailable" (dispatcher xử lý theo §6.1), consumer gắn khi kết nối được.
- Giới hạn AMQP: validate lúc start/publish shortstr ≤ 255 byte UTF-8 cho exchange/queue/routing key/`MessageId`/`CorrelationId`/`Type`; cấm tiền tố `amq.`; `MaxPayloadBytes = 16 MiB` (mặc định broker, cấu hình được `MaxMessageSizeBytes`); kiểm tra kích thước trước khi copy body (S4-N5, N6). `PrefetchCount` 1..65535 (N7).
- TLS: `amqps://` + `ConfigureTls(Action<RabbitMqTlsOptions>)` (`ServerName`, `SslProtocols`, client cert path/password provider callback); **không** có option tắt kiểm tra chứng chỉ. Exception bọc URI không giữ inner exception chứa URI (N8).
- `PublisherChannelCount` mặc định = `Environment.ProcessorCount` giới hạn 1..16 (N17); `ChannelGuard` internal đếm in-use để test.

### 6.4 Runtime additions (S4-B13, S4-N14)
- `ITransportEnvelopePublisher.Publish/Send` chạy **đúng** bộ validate envelope §8.3 (giới hạn, ký tự điều khiển, tiền tố dành riêng, body size, content type) + regex `EndpointAddress` cho `destination`; sai ⇒ `ArgumentException` (dispatcher: dead-letter ngay). XML doc "advanced / outbox infrastructure".
- Header dành riêng (`aster-` ignore-case, `traceparent`, `tracestate`) bị cấm trong `MessageOptions.Headers` ở **mọi** transport — thay đổi hành vi so với Pha 3 ⇒ cập nhật contract suite InMemory + CHANGELOG. `tracestate` được truyền từ `Activity.Current.TraceStateString` (header `tracestate`).

### 6.5 Test seams & quy tắc (Q4-B1, Q4-B2)
- `internal sealed class RabbitMqTestHooks { Func<TransportMessage,Task>? AfterHandlerBeforeAck; Func<Task>? BeforeDeadLetterPublish; Action<int>? OnConnectAttempt; }` + `internal RabbitMqTestHooks? TestHooks` trên transport. `internal sealed class SimulatedCrashException : Exception` (trong Transport.Abstractions, `InternalsVisibleTo` cho adapter + integration tests): transport gặp exception này ⇒ **không ack, không dead-letter**, `Nack(requeue:true)` (InMemory: re-enqueue với `DeliveryCount+1`). Không được public.
- Inbox middleware `internal Func<Task>? BeforeCommit / AfterCommit`; dispatcher `internal Task<int> RunOnceAsync(CancellationToken)` (vòng BackgroundService chỉ gọi hàm này); `internal static TimeSpan ComputeRetryDelay(int attempt, OutboxDispatcherOptions o, double jitterSample)`.
- Contract suite Skip: chỉ được skip test nằm trong whitelist `ContractSkipWhitelist` (lý do bắt buộc); meta-test `ContractSuite_SkippedTests_MatchWhitelist` dùng reflection so `[Fact(Skip=…)]` override với whitelist. Whitelist RabbitMQ: `Queue_Full_*`, `GetDeadLetters_*`, `QueueCapacity_*`, `Capabilities_InMemory_*`. `Send_UnknownEndpoint_RoutedFalse`, `PublishRacingStop_*` **không** được skip.
- Integration: collection fixture 1 container mỗi loại mỗi process; test phá broker (`close_all_connections`, stop/start, delete queue) dùng **container riêng** trong collection `DisableParallelization`; mỗi test DB `CREATE DATABASE aster_<guid>` riêng, exchange/queue/contract có hậu tố GUID. CI chạy integration tests tuần tự theo TFM. Image pin: `rabbitmq:4.1-management`, `mcr.microsoft.com/mssql/server:2022-CU20-ubuntu-22.04`. Startup fixture timeout 3 phút + probe.
- Schema assert trên **cả 3 TFM** (INFORMATION_SCHEMA + sys.indexes) + `#if NET9_0_OR_GREATER` `HasPendingModelChanges() == false`; bảng history `messaging.__EFMigrationsHistory`. Nếu net8/EF8 không dùng chung migration được ⇒ tách migration set theo TFM (ghi ADR-016) — builder quyết theo bằng chứng.
- Test bí mật: log capture + exception message không chứa password/URI/connection string (RabbitMQ URI hỏng, connect fail, SQL fail).
- Test sample `Sample_InMemoryMode_RunsEndToEnd` + E2E SQL+RabbitMQ; oracle migration module: `GenerateCreateScript()` của context module không chứa `messaging`.
- Danh mục test tối thiểu: QA round-1 list (lưu trong [test-plan-p4-p5.md](test-plan-p4-p5.md)).

### 6.6 CPM (S4-N12) [ruling]
`Microsoft.Extensions.*`: net8/net10 → 10.0.15, net11 → 11.0.0 (điều kiện theo TFM, áp mọi project, tránh NU1605 với EF 11). EF Core: net8 → 8.0.34, net10 → 10.0.15, net11 → 11.0.0. NuGetAudit bật (mặc định) — warning lỗ hổng là error.
