# 16 — Hướng dẫn nâng cấp `1.0.0-rc.1` → `1.0.0-rc.2`

Tài liệu này tổng hợp toàn bộ breaking changes, thay đổi hành vi, bước nâng cấp dữ liệu/index và các package mới khi nâng cấp từ **`1.0.0-rc.1`** lên **`1.0.0-rc.2`**.

---

## 1. Tách `OutboxDispatcher` sang package `Aster.Messaging.Persistence` (Breaking Binary)

`OutboxDispatcher`, `OutboxDispatcherOptions`, telemetry/log của dispatcher và extension `AddAsterOutboxDispatcher` đã được tách khỏi `Aster.Messaging.Persistence.EFCore` sang package mới không phụ thuộc EF Core là **`Aster.Messaging.Persistence`**:

- **Xóa method ở `EFCore`:** `AsterOutboxServiceCollectionExtensions.AddAsterOutboxDispatcher` đã bị **xóa** khỏi `Aster.Messaging.Persistence.EFCore` và thay bằng `AsterOutboxDispatcherServiceCollectionExtensions.AddAsterOutboxDispatcher` trong `Aster.Messaging.Persistence` (vẫn giữ namespace `Microsoft.Extensions.DependencyInjection`).
- **Tương thích mã nguồn vs. nhị phân:** `OutboxDispatcherOptions` giữ nguyên namespace `Aster.Messaging.Persistence.EntityFrameworkCore` và có `[TypeForwardedTo]` trong `Aster.Messaging.Persistence.EFCore`.
  - Nếu project của bạn vẫn tham chiếu `Aster.Messaging.Persistence.EFCore`, code nguồn **vẫn compile bình thường** vì `EFCore` kéo theo `Aster.Messaging.Persistence` bắc cầu.
  - Binary đã compile sẵn trên `1.0.0-rc.1` gọi vào extension cũ **bắt buộc phải recompile** với `1.0.0-rc.2`.
  - Nếu bạn dùng persistence không qua EF Core (ví dụ `Aster.Messaging.Persistence.MongoDb` hoặc custom `IOutboxStore`) và chạy dispatcher, phải thêm `<PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.2" />`.

```xml
<ItemGroup>
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.2" />
  <!-- Tự có qua EFCore; bắt buộc khai báo rõ khi dùng MongoDB hoặc custom store -->
  <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-rc.2" />
</ItemGroup>
```

---

## 2. `Aster.Messaging.Transport.Kafka`: Deny-list `ClientProperties` & `PartitionQueueCapacity`

### A. Deny-list 5 khóa tuning trong `ClientProperties` (Breaking config)

Để mỗi tham số tuning chỉ có một nguồn cấu hình được kiểm tra biên hợp lệ, `KafkaTransport.ClientProperties` hiện **từ chối** 5 khóa sau lúc khởi động (`MessagingConfigurationException`):
- `linger.ms`
- `queue.buffering.max.ms`
- `batch.size`
- `compression.type`
- `compression.codec`

**Trước (`1.0.0-rc.1`):**

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("localhost:9092");
    t.ClientProperties["linger.ms"] = "5";
    t.ClientProperties["batch.size"] = "65536";
    t.ClientProperties["compression.type"] = "lz4";
});
```

**Sau (`1.0.0-rc.2`):**

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("localhost:9092");
    t.ProducerLinger = TimeSpan.FromMilliseconds(5); // 0..1000 ms (số ms nguyên)
    t.ProducerBatchSizeBytes = 65_536;               // 1024..MaxMessageBytes
    t.ProducerCompression = KafkaCompression.Lz4;    // None | Gzip | Snappy | Lz4 | Zstd
});
```

### B. Consumer `PartitionQueueCapacity` (Thay đổi hành vi bộ đệm)

- Bộ đệm 1+1 cũ trong `PartitionWorker` được thay bằng hàng đợi FIFO có giới hạn theo từng partition: `KafkaTransport.PartitionQueueCapacity` (mặc định **`256`**, hợp lệ **`1..65_536`**), dùng hysteresis pause tại `PartitionQueueCapacity` và resume trực tiếp tại `PartitionQueueCapacity / 2` (không chờ `PollTimeout`, không gọi `Seek` trên đường chạy bình thường).
- Thứ tự tuần tự trong từng partition và ngữ nghĩa **at-least-once** không thay đổi; `ITransportCapabilities.Prefetch` vẫn là `false`.
- **Lưu ý RAM:** Tổng bộ nhớ managed cho hàng đợi consumer vào khoảng `số partition được gán × (PartitionQueueCapacity + 1) × kích thước message trung bình` (xấu nhất nhân với `MaxMessageBytes`). Nếu hệ thống xử lý payload lớn trên nhiều partition với RAM hạn chế, hãy hạ `PartitionQueueCapacity` (ví dụ `16`–`64`).

---

## 3. `Aster.Messaging.Persistence.MongoDb`: Package mới & Upgrade `ix_claim` → `ix_claim_v2`

`Aster.Messaging.Persistence.MongoDb` là package mới trong `1.0.0-rc.2` (chạy trên `MongoDB.Driver` `3.14.1`, không dùng EF Core, yêu cầu Replica Set hoặc Sharded Cluster).

### Lưu ý nâng cấp index `ix_claim` → `ix_claim_v2` (ADR-033)

Index claim outbox đã đổi từ `ix_claim` (`{ status: 1, nextAttemptAtUtc: 1, createdAtUtc: 1 }`) sang **`ix_claim_v2`** (`{ nextAttemptAtUtc: 1, createdAtUtc: 1, transportName: 1, _id: 1 }`, partial `status < 2`) để loại bỏ thao tác `SORT` trong RAM trên toàn bộ backlog.

1. **Tạo trước index trên collection lớn trước khi rollout:** Ngay cả khi bật `CreateIndexes = true`, `MongoMessagingStartupValidator` chờ build index đồng bộ ngay trong `StartAsync` (có thể làm probe liveness/startup của container restart pod); khi tắt `CreateIndexes = false`, thiếu `ix_claim_v2` sẽ fail-fast với EventId **`3603`**. Chạy lệnh sau trên MongoDB ở giờ thấp điểm trước khi deploy `1.0.0-rc.2`:

```js
db.<prefix>outbox.createIndex(
  { nextAttemptAtUtc: 1, createdAtUtc: 1, transportName: 1, _id: 1 },
  { name: "ix_claim_v2", partialFilterExpression: { status: { $lt: 2 } } }
)
```

*(Thay `<prefix>` bằng `CollectionPrefix`, mặc định là `aster_`, tức `db.aster_outbox.createIndex(...)`.)*

2. **An toàn rollback:** `MongoMessagingStartupValidator` **không** tự xóa `ix_claim` cũ mà chấp nhận nó kèm Warning **`3608`**. Giữ `ix_claim` cho đến khi chắc chắn không phải rollback về bản trước (với `CreateIndexes = false`), sau đó mới xóa thủ công để giảm chi phí ghi index:

```js
db.<prefix>outbox.dropIndex("ix_claim")
```

Xem chi tiết tại [14 — Outbox, Inbox & Saga với MongoDB](14-mongodb.md).

---

## 4. Thay đổi `IBatchPublishEndpoint`, EFCore Dialect & Các package mới

### A. `IBatchPublishEndpoint` & Decorator

`AddAsterMessaging` đăng ký `IBatchPublishEndpoint` trỏ trực tiếp tới `RuntimePublishEndpoint` mặc định (cùng lifetime singleton với `IPublishEndpoint`). Nếu ứng dụng của bạn đang decorate hoặc thay thế `IPublishEndpoint` trong DI, decorator đó **không** áp dụng cho `IBatchPublishEndpoint`; cần đăng ký decorator riêng cho `IBatchPublishEndpoint` nếu muốn chặn/bổ sung logic cho đường batch.

### B. `Aster.Messaging.Persistence.EFCore` (`AsterStoreDialect`) & `Aster.Messaging.Persistence.PostgreSql`

- `AsterMessagingModelBuilderExtensions` thêm `AsterStoreDialect` (`SqlServer = 0`, `PostgreSql = 1`) cho `ConfigureAsterOutboxEntities`, `ConfigureAsterInboxEntities` và `ConfigureAsterSagaEntities` (overload cũ giữ nguyên hành vi SQL Server).
- `EfCoreSagaStore` tự động tạo và xoay vòng token concurrency `bytea` 16 byte mỗi lần `Insert`/`Update` khi dùng `AsterStoreDialect.PostgreSql`.
- Package mới `Aster.Messaging.Persistence.PostgreSql` dùng `FOR UPDATE SKIP LOCKED`, `unnest` batch mark, ép `Include Error Detail=false` & `Enlist=false`, giới hạn schema/identifier 63 byte UTF-8. Lưu ý PostgreSQL so sánh tên transport và `MessageId` phân biệt hoa thường (`Ordinal`), khác collation mặc định của SQL Server. Xem [12 — PostgreSQL](12-postgresql.md).

### C. `Aster.Messaging.Transport.Redis` (Mới)

Transport Redis Streams trên `StackExchange.Redis` `3.4.35`, hỗ trợ `PublishBatch` pipeline, heartbeat `XCLAIM 0 JUSTID`, `XAUTOCLAIM`, probe `maxmemory-policy noeviction` và DLQ stream `{p}:{e:<ep>}:dlq`. Không hỗ trợ `DelayedRedelivery`, `TemporaryEndpoints` (Request/Reply), hoặc Outbox/Inbox/Saga trên Redis; kiểm chứng trên Redis standalone (`7.4-alpine`). Xem [13 — Redis Streams](13-redis-streams.md).

### D. `Aster.Messaging.Serialization.NewtonsoftJson` (Mới)

Package mở rộng tùy chọn cho hệ thống legacy cần giữ wire format PascalCase, `[JsonProperty]`, hoặc custom `Newtonsoft.Json.JsonConverter` (`UseNewtonsoftJson(...)`), **không** đưa phụ thuộc `Newtonsoft.Json` vào `Aster.Messaging` core. Mặc định khóa an toàn deny-all đối với mọi `$type` (`DenyAllSerializationBinder`) và cung cấp `AllowListSerializationBinder`, ép `MaxDepth = 64`, từ chối trailing content và byte UTF-8 không hợp lệ. Xem [15 — Serializer `Newtonsoft.Json`](15-newtonsoft-json.md).

---

## 5. `Aster.Messaging.Transport.RabbitMQ`: Cumulative Ack Batching & Prefetch mặc định mới (ADR-035)

Consumer RabbitMQ sử dụng `ChannelAckBatcher` để gộp `BasicAckAsync(multiple: true)` theo dải `DeliveryTag` liên tục (chỉ tiến watermark qua các tag đã hoàn tất hoặc đã xử lý non-ack xong; không bao giờ ack vượt qua tag đang chạy dở, nack/DLQ hoặc `LeftUnacked`), đồng thời tự mở kẹt head-of-line bằng ack đơn khi có message chậm/đang retry.

### Option mới và thay đổi mặc định trên `RabbitMqTransport`

- **`ConsumerAckBatchSize`:** mặc định **`32`** (hợp lệ **`1..4096`**). Ngưỡng batch hiệu dụng của mỗi consumer được tự động chặn theo `Math.Min(ConsumerAckBatchSize, Math.Max(1, prefetch / 2))` để không làm nghẽn consumer có prefetch nhỏ.
- **`ConsumerAckFlushInterval`:** mặc định **`5 ms`** (hợp lệ **`> 0` và `<= 30 s`**).
- **Prefetch mặc định (`EndpointDefinition.PrefetchCount == null`):** tăng từ `Math.Max(16, concurrency)` lên **`Math.Clamp(Math.Max(64, concurrency * 4), 1, 65535)`**. Giá trị `PrefetchCount` đặt tường minh và `ConsumerDispatchConcurrency = ConcurrentMessageLimit ?? 1` được giữ nguyên.

### Hành vi người dùng cần lưu ý

1. **Độ trễ ack ở tải thấp:** Khi lưu lượng thấp hơn ngưỡng batch hiệu dụng, broker có thể nhận `basic.ack` trễ tối đa `ConsumerAckFlushInterval` (mặc định `5 ms`), hoặc được flush ngay khi `Stop()`/`DisposeAsync()`. Nếu cần ack tức thì cho từng message, đặt `ConsumerAckBatchSize = 1`.
2. **Ngữ nghĩa at-least-once không đổi:** Nếu kênh/kết nối sập trước khi lô ack được flush tới broker (hoặc `Stop()`/`FlushAndDisposeAsync` hết timeout), các message chưa được broker ack sẽ được redeliver (consumer vẫn phải idempotent).
3. **Bộ nhớ khi dùng prefetch mặc định:** Vì prefetch mặc định tăng lên ít nhất `64` (và `4 × ConcurrentMessageLimit`), hãy đặt `PrefetchCount` tường minh trên endpoint nếu payload rất lớn hoặc chạy nhiều endpoint trên máy giới hạn RAM.

---

## 6. `OutboxDispatcher`: Native-Batch Chunking & `PublishTimeout` (ADR-034)

Trong `Aster.Messaging.Persistence`, `OutboxDispatcher.RunNativeBatchTransportAsync` không còn cắt kích thước chunk theo `Math.Min(MaxPublishConcurrency, TransportBatch.MaxItems)` mà dùng trọn **`TransportBatch.MaxItems` (`1000`)**, trong khi `MaxPublishConcurrency` dùng để giới hạn số permit semaphore (`Math.Min(chunk.Count, MaxPublishConcurrency)`). Các chunk trên cùng transport vẫn chạy tuần tự.

### Hành vi người dùng cần lưu ý

1. **`PublishTimeout` áp dụng cho cả chunk:** Một deadline `PublishTimeout` giờ bao phủ toàn bộ native-batch chunk (tối đa `min(BatchSize, 1000)` message thay vì từng lô `<= MaxPublishConcurrency`). Cần bảo đảm `(BatchSize × kích thước payload trung bình) / băng thông khả dụng < PublishTimeout` (và vẫn giữ `PublishTimeout * 2 < LeaseDuration`).
2. **Phạm vi ảnh hưởng khi lỗi giữa chunk (`R10-1`):** Nếu một item gặp lỗi retryable/reschedule ở giữa chunk, các item cùng `PartitionKey` đứng sau nó **trong cùng chunk** vẫn có thể được gửi đi trong lần `PublishBatch` đó; các chunk tiếp theo trong pass sẽ bỏ qua và nhả lease toàn bộ item còn lại cùng `PartitionKey` mà không tăng `AttemptCount`.
