# 14 — Transactional Outbox, Inbox & Saga với MongoDB

Package `Aster.Messaging.Persistence.MongoDb` (kết hợp cùng `Aster.Messaging.Persistence`) cung cấp Transactional Outbox, Inbox chống xử lý trùng lặp và Saga store cho MongoDB dựa trên **multi-document transaction** (`MongoDB.Driver` 3.14.1, **không** dùng EF Core). Ngữ nghĩa giao nhận là **at-least-once**; ASTER **không** hỗ trợ exactly-once.

---

## 1. Cài đặt package

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.2" />
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.2" /> <!-- Bắt buộc để chạy AddAsterOutboxDispatcher -->
  <PackageReference Include="Aster.Messaging.Persistence.MongoDb" Version="1.0.0-rc.2" />
  <PackageReference Include="MongoDB.Driver" Version="3.14.1" />
</ItemGroup>
```

> [!IMPORTANT]
> `Aster.Messaging.Persistence.MongoDb` không phụ thuộc EF Core nên bạn cần cài rõ `Aster.Messaging.Persistence` nếu chạy `OutboxDispatcher` (`AddAsterOutboxDispatcher`). Public API của package chỉ lộ duy nhất `MongoDB.Driver.IClientSessionHandle` và **không** đăng ký `BsonSerializer` hay `BsonClassMap` toàn cục.

---

## 2. Yêu cầu Replica Set hoặc Sharded Cluster

Multi-document transaction trên MongoDB **bắt buộc** chạy trên **Replica Set** (kể cả replica set 1 node khi dev/test) hoặc **Sharded Cluster (`mongos`)**.

- Khi host khởi động, `MongoMessagingStartupValidator` gửi lệnh `hello` tới database `admin` và kiểm tra `setName` (replica set) hoặc `msg == "isdbgrid"` (`mongos`).
- Nếu kết nối tới **MongoDB standalone** (không hỗ trợ transaction nguyên tử), host sẽ fail-fast ngay lúc khởi động với `MessagingConfigurationException` và ghi log Error **EventId 3601** (không âm thầm mất tính nguyên tử).
- Mọi thao tác đọc/ghi ngoài user transaction dùng `ReadConcern.Majority`, `WriteConcern.WMajority` và `ReadPreference.Primary`. Các transaction do Inbox hoặc `CancelScheduled` mở dùng `ReadConcern.Snapshot`, `WriteConcern.WMajority`, `ReadPreference.Primary`.

---

## 3. Đăng ký DI (`AddAsterMongoMessaging`, `AddAsterMongoInbox`, `AddAsterMongoSagaStore`)

Ứng dụng tự đăng ký `IMongoClient` (singleton) vào `IServiceCollection` trước khi gọi các extension của MongoDB:

```csharp
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using MongoDB.Driver;

builder.Services.AddSingleton<IMongoClient>(_ =>
{
    var settings = MongoClientSettings.FromConnectionString(mongoConnectionString);
    settings.MaxConnectionPoolSize = 128; // Khuyến nghị >= MaxPublishConcurrency + kết nối ứng dụng
    return new MongoClient(settings);
});

builder.Services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t => { /* ... */ });
    m.AddConsumer<OrderCreatedConsumer>();
    m.ConfigureEndpoint<OrderCreatedConsumer>(ep =>
    {
        ep.Name = "orders-processor";
        ep.Retry = new RetryPolicyOptions
        {
            MaxAttempts = 5,
            AttemptTimeout = TimeSpan.FromSeconds(30) // Khuyến nghị <= 50s
        };
    });
});

builder.Services.AddAsterMongoMessaging(o =>
{
    o.DatabaseName = "orders_db";               // Bắt buộc: ^[A-Za-z0-9_-]{1,63}$
    o.CollectionPrefix = "aster_";              // Mặc định "aster_": ^[a-z0-9_]{1,32}$
    o.DefaultTransport = "rabbit";
    o.PublishedOutboxRetention = TimeSpan.FromDays(7);  // null = không tự xóa TTL
    o.ProcessedInboxRetention = TimeSpan.FromDays(7);   // null = không tự xóa TTL
    o.CompletedSagaRetention = TimeSpan.FromDays(30);   // null = giữ vĩnh viễn
    o.ReplayHorizon = TimeSpan.FromDays(3);
    o.CreateIndexes = true;
});

builder.Services.AddAsterMongoInbox(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst; // Hoặc InboxDuplicateCheck.CheckFirst
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});

builder.Services.AddAsterMongoSagaStore(o =>
{
    o.Sagas.Add(typeof(OrderFulfillmentSaga));
});

builder.Services.AddAsterOutboxDispatcher(o =>
{
    o.BatchSize = 100;
    o.MaxPublishConcurrency = 16;
});
```

### Ràng buộc tuỳ chọn (`AsterMongoMessagingOptions`)

| Tuỳ chọn | Mặc định | Ràng buộc |
|---|---|---|
| `DatabaseName` | `null` (bắt buộc) | Khớp `^[A-Za-z0-9_-]{1,63}$`; namespace `{DatabaseName}.{CollectionPrefix}outbox` ≤ `120` UTF-8 bytes |
| `CollectionPrefix` | `"aster_"` | Khớp `^[a-z0-9_]{1,32}$` |
| `DefaultTransport` | `null` | `null` hoặc chuỗi 1–128 ký tự in được |
| `PublishedOutboxRetention` | `null` | `null` (tắt TTL) hoặc `>= 1 giờ` (trong phạm vi giây `int`) |
| `ProcessedInboxRetention` | `null` | `null` (tắt TTL) hoặc `>= 1 giờ` |
| `CompletedSagaRetention` | `null` | `null` (tắt TTL) hoặc `> TimeSpan.Zero` |
| `ReplayHorizon` | `3 ngày` | `> TimeSpan.Zero` và `<= 3650 ngày` |
| `CreateIndexes` | `true` | `false` ⇒ chỉ validate index/TTL hiện có, thiếu hoặc lệch cấu hình sẽ fail khi start (`3603`) |

---

## 4. Enqueue Outbox trong cùng Transaction (`IMongoOutboxPublisher`)

Inject `IMongoOutboxPublisher` (lifetime **Scoped**) và truyền đúng `IClientSessionHandle` đang ở trạng thái transaction của chính `IMongoClient` đã đăng ký:

```csharp
public sealed class PlaceOrderHandler(
    IMongoClient mongoClient,
    IMongoOutboxPublisher outbox)
{
    public async Task HandleAsync(PlaceOrderCommand cmd, CancellationToken ct)
    {
        var orders = mongoClient.GetDatabase("orders_db").GetCollection<BsonDocument>("orders");

        using var session = await mongoClient.StartSessionAsync(cancellationToken: ct);
        await session.WithTransactionAsync(async (s, txCt) =>
        {
            await orders.InsertOneAsync(
                s,
                new BsonDocument { ["_id"] = cmd.OrderId, ["total"] = cmd.Total },
                cancellationToken: txCt);

            await outbox.EnqueueAsync(
                s,
                new OrderPlacedEvent(cmd.OrderId, cmd.Total),
                new MongoOutboxPublishOptions
                {
                    NotBefore = cmd.DeliverAtUtc, // Null hoặc <= hiện tại => dùng $$NOW phía server
                    SendTo = null                 // Nếu đặt, phải khớp quy tắc EndpointAddress
                },
                txCt);

            return true;
        }, cancellationToken: ct);
    }
}
```

- `session == null` ⇒ ném `ArgumentNullException`.
- `!session.IsInTransaction` ⇒ ném `InvalidOperationException`.
- `session.Client` không cùng tham chiếu với `IMongoClient` trong DI ⇒ ném `ArgumentException`.
- `NotBefore > now + 365 ngày` ⇒ ném `ArgumentOutOfRangeException`. Khi `NotBefore` là `null`, `nextAttemptAtUtc` dùng `$$NOW`; khi có `NotBefore`, server quyết định bằng `{ $max: ["$$NOW", notBefore] }` ngay trong pipeline `$set` (không phụ thuộc đồng hồ client; mọi phép so sánh thời gian hiện tại trong `Claim`, `MarkPublished`, `Reschedule`, `Replay`, `GetStatistics` đều dùng `$$NOW` và `$expr`).
- Để ghi theo lô trong cùng transaction mà chỉ tốn 1 lần `BulkWriteAsync`, inject `IMongoOutboxBatchPublisher` (cùng `Scoped` instance với `IMongoOutboxPublisher`) và gọi `EnqueueBatchAsync` (`1..1000` message và tổng `messages × transports <= 5000`; validate toàn phần trước khi ghi nên lỗi 1 item sẽ không ghi document nào; thứ tự giữ đúng trong phạm vi một lần `Claim`).

---

## 5. Collection, Index và Cơ chế TTL Cleanup

MongoDB không cần hosted service dọn dẹp nền (`IMessagingCleanupStore`/`ISagaCleanupStore`); việc xoá dữ liệu quá hạn dựa vào **TTL index** của MongoDB:

| Collection | Trường chính | Index |
|---|---|---|
| `{p}outbox` | `_id` (UUID Standard), `outboxMessageId`, `status`, `transportName`, `destination`, `attemptCount`, `nextAttemptAtUtc`, `leaseToken`, `leaseUntilUtc`, `publishedLeaseToken`, `createdAtUtc`, `publishedAtUtc`, `deadLetteredAtUtc`, `lastError` (≤ 4000), `env` | `ix_claim_v2` `{nextAttemptAtUtc:1, createdAtUtc:1, transportName:1, _id:1}` partial `status < 2`; `ix_msg` `{outboxMessageId:1}`; `ix_env_id` `{env.id:1}`; `ix_dlq` `{status:1, deadLetteredAtUtc:1}`; TTL `ix_ttl_published` `{publishedAtUtc:1}` partial `status = 2` |
| `{p}inbox` | `_id` `{c, t, m}`, `type`, `processedAtUtc` | TTL `ix_ttl_processed` `{processedAtUtc:1}` (khi cấu hình `ProcessedInboxRetention`) |
| `{p}sagas` | `_id` `{s, c}`, `state`, `data` (JSON string), `tenantId`, `version` (`long`), `createdAtUtc`, `updatedAtUtc`, `completedAtUtc` | TTL `ix_ttl_completed` `{completedAtUtc:1}` (khi cấu hình `CompletedSagaRetention`) |

- TTL outbox dùng `partialFilterExpression: { status: 2 }` nên **không bao giờ** xoá bản ghi `Pending`, `Leased` hoặc `DeadLettered`.
- Document saga đang hoạt động không có trường `completedAtUtc` nên TTL chỉ xoá saga đã hoàn tất (`CompletedAtUtc != null`).
- Khi thay đổi retention lúc `CreateIndexes = true`, `MongoMessagingStartupValidator` tự chạy `collMod` cập nhật `expireAfterSeconds` và ghi Warning **3602**. Khi đổi về `null`, index TTL cũ sẽ được drop (bắt qua `IndexNotFound` khi nhiều instance khởi động đồng thời). Nếu index `ix_claim_v2` có sẵn nhưng lệch key hoặc partial filter dù `CreateIndexes = true`, validator sẽ fail-fast (**3606**). Tương tự, theo quyết định `R11-02`, nếu index TTL (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed`) có sẵn nhưng lệch key hoặc `partialFilterExpression` dù `CreateIndexes = true`, validator cũng fail-fast trước khi chạy `collMod` (**3609**) để tránh MongoDB TTL monitor xóa nhầm bản ghi `Pending`/`Leased`/`DeadLettered` (khi xử lý, drop index TTL sai rồi khởi động lại hoặc tạo lại đúng định nghĩa, ví dụ `db.<prefix>outbox.dropIndex("ix_ttl_published")`). Các index phụ khác (`ix_msg`, `ix_env_id`, `ix_dlq`) lệch định nghĩa tiếp tục ghi Warning (**3607**). Nếu còn index cũ `ix_claim` trên collection outbox, validator không tự drop mà chấp nhận và ghi Warning (**3608**). Lưu ý TTL monitor của MongoDB chạy theo chu kỳ (~60 s) nên retention là **ngưỡng tối thiểu**.
- **Lưu ý nâng cấp `ix_claim` → `ix_claim_v2` (`1.0.0-rc.2`):**
  - Với collection lớn, nên tạo trước `ix_claim_v2` ngoài giờ cao điểm trước khi rollout vì `CreateIndexes = true` chờ build index ngay trong `StartAsync` (probe liveness/startup của orchestrator có thể restart pod nếu build index lâu); khi `CreateIndexes = false`, việc tạo trước là bắt buộc (`3603`):
    ```js
    db.<prefix>outbox.createIndex({nextAttemptAtUtc:1,createdAtUtc:1,transportName:1,_id:1},{name:"ix_claim_v2",partialFilterExpression:{status:{$lt:2}}})
    ```
  - **Giữ `ix_claim` khi còn khả năng rollback:** Nếu cần rollback về `1.0.0-rc.1` với `CreateIndexes = false`, host cũ vẫn yêu cầu `ix_claim`; **đừng** chạy `db.<prefix>outbox.dropIndex("ix_claim")` cho tới khi chắc chắn không rollback.

---

## 6. Transactional Inbox, `IMongoConsumeSession` và Saga Store

### Inbox Middleware (`AddAsterMongoInbox`)

1. Middleware đăng ký ở vị trí `ConsumeMiddlewarePosition.Innermost`. Nếu consumer không nằm trong `AsterMongoInboxOptions.Consumers`, middleware đi thẳng `next()`.
2. Nếu chọn `InboxDuplicateCheck.CheckFirst`: chạy một truy vấn kiểm tra tồn tại theo `_id = { c, t, m }` với `ReadConcern.Majority` và `ReadPreference.Primary` **ngoài transaction**; nếu đã có thì bỏ qua ngay. Lệnh insert bên trong transaction vẫn là chốt chặn quyết định cuối cùng.
3. Mở session và transaction (`Snapshot`, `WMajority`, `Primary`), chèn `{ _id: { c, t, m }, type, processedAtUtc }`. Nếu gặp DuplicateKey (`11000`), abort transaction, log Debug **3610** và return (không chạy consumer).
4. Cấp session hiện tại qua `IMongoConsumeSession.Session` (scoped) để consumer ghi dữ liệu nghiệp vụ và gọi `IMongoOutboxPublisher.EnqueueAsync(mongoSession.Session, ...)` trong **cùng transaction** với Inbox và Saga.
5. Nếu `CommitTransactionAsync` gặp nhãn `UnknownTransactionCommitResult`, middleware retry tối đa **3 lần** (`CancellationToken.None`) và log Warning **3611**. Các `TransientTransactionError` (ví dụ `WriteConflict` `112`) làm abort transaction và ném ra ngoài để retry policy của runtime xử lý lại toàn bộ attempt.
6. Truy cập `IMongoConsumeSession.Session` ngoài scope xử lý của consumer đã đăng ký inbox sẽ ném `InvalidOperationException`.

### Saga Store (`AddAsterMongoSagaStore`)

- `CanStore(Type)` trả về `true` khi type saga nằm trong `AsterMongoSagaStoreOptions.Sagas`.
- Nếu trong scope đang có transaction từ `IMongoConsumeSession`, `MongoSagaStore` tự động dùng chính session đó để Saga, Inbox và dữ liệu nghiệp vụ commit/rollback nguyên tử cùng nhau.
- `Insert` khởi tạo `version = 1`; trùng `_id = { s, c }` (`11000`) ném `SagaConcurrencyException`.
- `Update` tăng nguyên tử `$inc: { version: 1 }` với điều kiện `{ _id, version: expected, tenantId }`. Nếu không khớp: kiểm tra nếu khác `tenantId` thì ném `MessageRejectedException`, ngược lại ném `SagaConcurrencyException`.
- `data` lưu dưới dạng chuỗi JSON UTF-8 tối đa **1 MiB** (`1_048_576` byte); vượt ngưỡng ném `SagaDataTooLargeException`.

---

## 7. Giới hạn thời gian Transaction 60 giây (`transactionLifetimeLimitSeconds`)

> [!WARNING]
> MongoDB quy định giới hạn mặc định **`transactionLifetimeLimitSeconds = 60` giây** cho mỗi transaction đang mở. Mọi consumer có bật `AddAsterMongoInbox` chạy toàn bộ thân consumer bên trong một multi-document transaction.
>
> **Khuyến nghị:** Cấu hình `AttemptTimeout <= 50 s` trên các endpoint có inbox MongoDB để transaction kịp commit/abort trước khi server huỷ transaction ở mốc 60 s. Nếu phát hiện endpoint inbox có `AttemptTimeout > 50 s`, validator sẽ ghi cảnh báo **EventId 3604** lúc khởi động.

---

## 8. Cơ chế Claim, Failover & Giới hạn đã biết (Known Limitations)

- **Claim 3 bước & trường hợp process chết giữa bước 2 và bước 3:** `MongoOutboxStore.Claim` chạy bước 2 (`updateMany` gắn `leaseToken`, tăng `attemptCount` thêm 1) và bước 3 (`find` theo `leaseToken`) trong cùng một **causally-consistent session** (`CausalConsistency = true`) với `ReadConcern.Majority` + `ReadPreference.Primary`, bảo đảm đọc thấy bản ghi vừa lease ngay cả khi replica set failover. Vì hai bước không nằm trong multi-document transaction (tránh `WriteConflict` giữa nhiều worker), nếu process bị tắt/crash **giữa bước 2 và bước 3**, các delivery vừa được bước 2 cập nhật sẽ **kẹt ở trạng thái `Leased` với `attemptCount + 1` cho tới khi hết hạn lease (`leaseUntilUtc` / `nextAttemptAtUtc`)**, sau đó worker khác sẽ claim lại được (hoặc đưa vào DLQ nếu vượt `MaxAttempts`).
- **Batch `LeaseToken` & `MarkPublishedBatch`:** `Claim` cấp một `LeaseToken` chung cho mỗi batch claim; `MarkPublished` và `MarkPublishedBatch` ghi `publishedLeaseToken: token` và xác định các delivery thành công qua `find({ _id ∈ ids, status: 2, publishedLeaseToken: token })` (phần còn lại là lost, chính xác không phụ thuộc đồng hồ/thời gian).
- **Known Limitations:**
  - **Document outbox có `_id` không phải UUID:** Bước 1 của `Claim` lọc trực tiếp `_id: { $type: "binData" }` trên MongoDB, nên các bản ghi chèn ngoài luồng với `_id` không phải `binData` (`ObjectId`, `string`, `int`, v.v.) bị bỏ qua ngay ở tầng truy vấn mà **không** làm nghẽn lô hợp lệ và **không** phát Warning **3613**. Nếu bản ghi có `_id` dạng `binData` nhưng không phải UUID hợp lệ (`UuidStandard`/`UuidLegacy`, sai subtype hoặc độ dài), `Claim` sẽ bỏ qua (tối đa 3 vòng/lượt) và ghi Warning **3613** (giới hạn tần suất mỗi 30 giây, chỉ ghi tên collection và số **lượt bỏ qua** (`skip events`) tích lũy trong cửa sổ cooldown — không phải số document duy nhất, và tuyệt đối không ghi `_id` hay payload). Kiểm tra và xử lý thủ công ngoài luồng bằng MongoDB shell (chỉ project metadata, không đọc `env.body`):
    ```js
    db.<prefix>outbox.find({ _id: { $not: { $type: "binData" } } }, { _id: 1, status: 1, transportName: 1, createdAtUtc: 1 })
    ```
    *(Nếu Warning **3613** vẫn xuất hiện, lọc thêm các document `status < 2` có `_id` kiểu `binData` nhưng subtype khác `3`/`4` hoặc kích thước khác `16` byte.)*
  - **`AsterMongoInboxOptions.DuplicateCheck` áp dụng toàn cục:** `DuplicateCheck` là tuỳ chọn toàn cục trên `AsterMongoInboxOptions` áp dụng cho mọi consumer trong `AddAsterMongoInbox` (không cấu hình riêng theo từng consumer; gọi `AddAsterMongoInbox` nhiều lần sẽ ghi đè bằng giá trị cấu hình sau cùng).
  - **Không hỗ trợ MongoDB standalone:** bắt buộc Replica Set hoặc `mongos`.

---

## 9. Bảng EventId & Lỗi thường gặp

| EventId / Lỗi | Mức | Nguyên nhân & Cách xử lý |
|---|---|---|
| **3201** | `Warning` | `ProcessedInboxRetention` ngắn hơn `ReplayHorizon` (hoặc 2× tổng chu kỳ redelivery). Tăng `ProcessedInboxRetention` để tránh xử lý lặp message được replay. |
| **3601** | `Error` | Kết nối tới MongoDB standalone không có `setName` / `isdbgrid`. Bật replica set (vd. `--replSet rs0` + `rs.initiate()`) hoặc dùng sharded cluster. |
| **3602** | `Warning` | Index TTL đã được cập nhật bằng `collMod` khi giá trị retention thay đổi. |
| **3603** | `Error` | Thiếu collection, thiếu index hoặc index lệch cấu hình khi `CreateIndexes = false`. Chạy provisioning index trước hoặc bật `CreateIndexes = true`. |
| **3604** | `Warning` | Endpoint có inbox cấu hình `AttemptTimeout > 50 s`, có nguy cơ chạm giới hạn transaction 60 s của MongoDB. |
| **3605** | `Error` | Gọi `AddAsterMongoInbox` hoặc `AddAsterMongoSagaStore` mà thiếu `AddAsterMongoMessaging`. |
| **3606** | `Error` | Index `ix_claim_v2` có sẵn nhưng khác key hoặc `partialFilterExpression` dù `CreateIndexes = true`. Sửa hoặc xoá index `ix_claim_v2` sai để validator tạo lại đúng định nghĩa. |
| **3607** | `Warning` | Index phụ không phải TTL (`ix_msg`, `ix_env_id`, `ix_dlq`) có sẵn nhưng lệch key / `partialFilterExpression` khi `CreateIndexes = true`. |
| **3608** | `Warning` | Index `ix_claim` cũ còn tồn tại song song với `ix_claim_v2`. Validator giữ nguyên không tự drop; có thể drop thủ công (`dropIndex("ix_claim")`) sau khi xác nhận nâng cấp xong để giảm chi phí ghi index. |
| **3609** | `Error` | (`R11-02`) Index TTL (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed`) có sẵn nhưng lệch key hoặc `partialFilterExpression` dù `CreateIndexes = true`. Drop index TTL sai (`db.<prefix>outbox.dropIndex("ix_ttl_published")`) rồi khởi động lại hoặc tạo lại đúng định nghĩa để tránh TTL monitor xoá nhầm dữ liệu chưa publish. |
| **3610** | `Debug` | Inbox đã chặn thành công một delivery trùng lặp. |
| **3611** | `Warning` | `CommitTransaction` của Inbox trả về `UnknownTransactionCommitResult` và đang được retry tự động (tối đa 3 lần). |
| **3612** | `Warning` | `CommitTransaction` của `IOutboxAdmin.CancelScheduled` trả về `UnknownTransactionCommitResult` và đang được retry tự động (tối đa 3 lần). |
| **3613** | `Warning` | `Claim` đã ghi nhận các lượt bỏ qua (`skip events`) đối với document outbox có `_id` dạng `binData` nhưng không phải UUID (log giới hạn 1 lần / 30 giây, chỉ ghi collection và tổng số lượt bỏ qua trong chu kỳ cooldown; bản ghi có `_id` không phải `binData` được lọc bỏ trực tiếp ở bước 1 mà không phát 3613). Kiểm tra và dọn ngoài luồng qua shell. |
| `InvalidOperationException` ở `EnqueueAsync` | Runtime | `session.IsInTransaction` là `false`. Luôn bọc thao tác trong `session.WithTransactionAsync(...)` hoặc `StartTransaction()`. |
| `ArgumentException` ở `EnqueueAsync` | Runtime | `IClientSessionHandle` tạo từ một `IMongoClient` khác với instance đã đăng ký trong DI. |
