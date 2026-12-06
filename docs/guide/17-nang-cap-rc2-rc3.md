# 17 — Hướng dẫn nâng cấp `1.0.0-rc.2` → `1.0.0-rc.3`

Tài liệu này tổng hợp toàn bộ thay đổi hành vi, bước nâng cấp schema/index cơ sở dữ liệu, các interface mở rộng mới và điểm lưu ý vận hành khi nâng cấp từ **`1.0.0-rc.2`** lên **`1.0.0-rc.3`**.

> **Lưu ý về ngữ nghĩa giao nhận:** ASTER chỉ cung cấp **at-least-once** trên mọi transport (không hỗ trợ `exactly-once`). Mọi consumer, saga và `IDeadLetterObserver` vẫn phải đảm bảo idempotent (hoặc bật Transactional Inbox).

---

## 1. `RabbitMqTransport.SeparateConsumerConnection` (Mặc định `true`, ADR-038)

Từ `1.0.0-rc.3`, `RabbitMqTransport` mặc định **tách riêng hai kết nối AMQP độc lập** theo khuyến nghị chính thức của RabbitMQ:

- **`<baseName>-publish`:** phục vụ kênh publisher (`_publisherSlots`), kênh DLQ/redelivery (`_deadLetterSlots`, gồm cả `DeadLetterAndAckAsync`, `ScheduleRedelivery`, `IDeadLetterQueueAdmin`) và khai báo topology durable.
- **`<baseName>-consume`:** phục vụ toàn bộ kênh consumer và các temporary reply endpoint (`Endpoint.Temporary = true`, queue `exclusive`).
*(Trong đó `<baseName>` là `ClientProvidedName` hoặc `aster-<transportName>`; URI/secret không bao giờ được đưa vào tên kết nối.)*

### Tác động kết nối & ngữ nghĩa vận hành

- **Số kết nối TCP trên broker tăng gấp đôi:** Mỗi instance `RabbitMqTransport` mặc định mở **2** kết nối tới broker thay vì **1**. Nếu hạ tầng giới hạn chặt số connection mỗi pod/service, đặt `SeparateConsumerConnection = false` để quay lại hành vi dùng chung 1 kết nối như `1.0.0-rc.2`.
- **Cô lập backpressure & recovery độc lập:** Khi publisher kích hoạt TCP backpressure / credit flow phía broker hoặc mất kết nối tạm thời, luồng `basic.deliver` và `basic.ack` trên kết nối consumer không bị xếp hàng sau frame publish lớn. Cả hai kết nối đều hỗ trợ `AutomaticRecovery` độc lập và cùng được kiểm tra qua `ITransportHealthProbe.GetHealth()`.
- **An toàn at-least-once khi dead-letter:** `DeadLetterAndAckAsync` vẫn publish-confirm sang `<endpoint>.dead-letter` trên kết nối `-publish` **trước khi** `BasicAckAsync` bản gốc trên kết nối `-consume` (nếu publish DLQ lỗi, consumer rơi về `BasicRejectAsync(requeue: false)` qua broker DLX).

```csharp
messaging.AddTransport<RabbitMqTransport>("rabbit", t =>
{
    t.ConnectionString(rabbitUri);
    // Mặc định là true trong 1.0.0-rc.3; chỉ đặt false nếu cần dùng chung 1 connection như rc.2
    t.SeparateConsumerConnection = true;
});
```

---

## 2. `R11-01`: Prefetch mặc định mới cho Quorum Queue (`Clamp(Max(256, concurrency * 64), 1, 1024)`)

Khi `EndpointDefinition.PrefetchCount` để `null` (mặc định), `RabbitMqTransportConsumer` nâng prefetch mặc định từ `Math.Clamp(Math.Max(64, concurrency * 4), 1, 65535)` lên:

```csharp
Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)
```

| `ConcurrentMessageLimit` | `rc.2` mặc định | `rc.3` mặc định (`R11-01`) |
|---:|---:|---:|
| `1` (mặc định) | `64` | **`256`** |
| `4` | `64` | **`256`** |
| `8` | `64` | **`512`** |
| `16` | `64` | **`1024`** |
| `32` | `128` | **`1024`** *(trần)* |

### Căn cứ đo lường (`rabbitmq.e2e`, quorum queue, `SeparateConsumerConnection = true`, `concurrency = 16`)

Với **quorum queue**, mỗi xác nhận ghi/ack đều đi qua vòng Raft phía broker nên độ trễ cao hơn classic queue; prefetch `64` khiến consumer bị đói pipeline. Đo đạc thực tế bằng `Aster.LoadHarness` (100k message, batch `100`, payload `512 B`, 3 lần lặp, `artifacts/p11-step4/load/`):

| Cấu hình prefetch | Median thông lượng | Min–Max | Median `p50` | `p99` (median) | Ghi chú |
|---|---:|---:|---:|---:|---|
| `prefetch = 64` | **10,684.9 msg/s** | 9,139.9–11,328.7 | 4,481.02 ms | 6,201.34 ms | Nút cổ chai pipeline quorum queue |
| `prefetch = 256` | **21,106.5 msg/s** | 19,277.8–21,496.3 | — | — | Tăng ~2× |
| `prefetch = 512` | **21,316.0 msg/s** | 19,995.5–22,051.7 | — | — | Bão hòa dần |
| **`prefetch = 1024`** | **22,156.7 msg/s** | 21,477.9–25,039.8 | **197.89 ms** | **495.10 ms** | Peak RAM broker ~`185.1 MiB`, `0` missing, `0` duplicate |

- **Khuyến nghị bộ nhớ:** Nếu endpoint xử lý payload lớn (nhiều MiB) trên nhiều queue hoặc container RAM thấp, hãy đặt tường minh `ep.PrefetchCount` (hỗ trợ `1..65535`) để giới hạn số message chưa ack giữ trong RAM.

---

## 2A. `R11-03`: Trần `PublisherChannelCount` mở rộng `1..128` (mặc định giữ nguyên `Clamp(ProcessorCount, 1, 16)`)

Từ `1.0.0-rc.3`, giới hạn cấu hình của `RabbitMqTransport.PublisherChannelCount` được nâng từ `1..16` lên **`1..128`**, trong khi **giá trị mặc định giữ nguyên `Math.Clamp(Environment.ProcessorCount, 1, 16)`**:

- **Vì sao giữ mặc định `<= 16`:** Mỗi `PublisherChannelSlot` giữ 1 `SemaphoreSlim(1, 1)` (tối đa 1 `BasicPublishAsync` confirm đang bay trên mỗi kênh). Vì `1.0.0-rc.3` đã mặc định tách 2 kết nối (`SeparateConsumerConnection = true`), việc tự động nhân đôi hoặc nhân bốn mặc định số kênh publisher lên `32`/`64` sẽ tăng tương ứng số kênh AMQP mở trên broker cho mỗi pod/service trong khi kịch bản single-hop `16` producer (C1) đã bão hòa ở `16`–`32` kênh (`3,799.1` vs `4,055.9` msg/s, chồng lấn).
- **Khi nào nên tăng lên `32` hoặc `64`:** Ở workload nhiều chặng (multi-hop) hoặc publish đơn (`PublishMode.Single`) có `> 16` luồng gọi `Publish`/`Send` đồng thời trên cùng transport — ví dụ kịch bản C2 (`16` producer + `16` consumer bước 1 = `32` caller đồng thời, `artifacts/p11-step5/load/compare-wave2-pubchan/`) — nâng `PublisherChannelCount` từ `16` lên `32` tăng thông lượng **+70.5%–+71.2%** (`1,996.7 → 3,417.6` ở `p64`; `2,018.0 → 3,440.6` ở `p1024`) và giảm độ trễ `p50` **-86.8%–-92.0%** (`1,759.23 → 232.70 ms`; `1,513.47 → 120.70 ms`), không chồng lấn trên cả 7 chỉ số; nâng lên `64` tiếp tục cắt `p50` xuống `71.55–76.16 ms` (`-95%–-96%` so với `16`), đánh đổi bằng `2×`–`4×` số kênh AMQP phía broker mỗi instance.
- **Lộ trình `1.0.0-rc.4` (hoãn pipelining trên 1 kênh):** Cơ chế cho phép nhiều `BasicPublishAsync` confirm song song trên cùng một `IChannel` (bỏ giới hạn 1-in-flight/slot) **không** đưa vào `1.0.0-rc.3` mà hoãn sang **`1.0.0-rc.4`**, bắt buộc vượt qua đủ 5 cổng kiểm định trước khi merge: (1) viết RED test trước, (2) xử lý reset kênh khi có nhiều publish đang pending (mọi caller đang chờ phải fail đúng, không bao giờ ghi nhận confirm giả), (3) bảo toàn tính đúng đắn của cache `_declaredExchanges` (tránh hồi quy lỗi P1 Phase 10 khi exchange bị xóa ngoài luồng), (4) integration test ngắt kênh RabbitMQ giữa chừng khi đang publish đồng thời, và (5) review concurrency độc lập.

---

## 3. `ChannelAckBatcher`: Phục hồi kênh sau Recovery (ADR-035 N1) & Chống trôi bộ đếm

1. **Khôi phục batch ack sau mất kết nối (`ADR-035 N1`):** Ở `1.0.0-rc.2`, khi kết nối rớt và `RabbitMQ.Client` tự phục hồi `AutorecoveringChannel`, consumer giữ kênh cũ ở trạng thái ack đơn vĩnh viễn (`_permanentlyIndividualAck = true`). Từ `1.0.0-rc.3`, sau khi connection recovery hoàn tất, consumer chủ động đóng kênh cũ và tạo **`IChannel` mới** + **`ChannelAckBatcher` mới** để khôi phục cumulative `basic.ack(multiple: true)`.
   - Hàng rào thế hệ (`IsGenerationActive` được kiểm tra lại bên trong `_channelOpGate`) ngăn tuyệt đối việc gửi `BasicAck`/`BasicNack`/`BasicReject` bằng delivery tag của kênh cũ sang kênh mới. Các delivery đang in-flight/unacked trên kênh cũ tại thời điểm recovery sẽ được broker redeliver một lần sang kênh mới (giữ nguyên **at-least-once**).
2. **Sửa lỗi trôi `_aboveWatermarkReadyCount`:** `ChannelAckBatcher.DrainAboveWatermarkReadyToAckLocked` nay luôn đồng bộ `_aboveWatermarkReadyCount` và biên `_readyMinTag`/`_readyMaxTag` về `0`, đồng thời `FlushLoopAsync` xóa sạch cờ chờ khi hết việc, loại bỏ nguy cơ spin loop hoặc treo khi `Stop()`/`DisposeAsync()`.

---

## 4. Transactional Outbox Batch Enqueue (`IOutboxBatchPublisher<TDbContext>` & `IMongoOutboxBatchPublisher`, ADR-036)

Để ghi nhiều message nguyên tử trong một round-trip giao dịch mà không phá vỡ tương thích các interface đã ship (`IOutboxPublisher<TDbContext>` và `IMongoOutboxPublisher` giữ nguyên không đổi):

- **EF Core (`Aster.Messaging.Persistence.EFCore`):** Inject `IOutboxBatchPublisher<TDbContext>` (cùng lifetime `Scoped` với `IOutboxPublisher<TDbContext>`) và gọi `EnqueueBatchAsync` (hỗ trợ cả overload dùng scoped `TDbContext` và truyền tường minh `dbContext`), sau đó gọi `await db.SaveChangesAsync(ct)`.
- **MongoDB (`Aster.Messaging.Persistence.MongoDb`):** Inject `IMongoOutboxBatchPublisher` và gọi `EnqueueBatchAsync(session, messages, ...)` trong transaction đang mở; thực thi bằng một lệnh `BulkWriteAsync` có thứ tự, vẫn giữ nguyên biểu thức `$$NOW` phía server.
- **Quy tắc chung:**
  - Kích thước lô `1..1000` message (`<= 5000` tổng delivery trên MongoDB khi fan-out nhiều transport).
  - Kiểm tra hợp lệ toàn phần (contract, header, kích thước, `NotBefore`, trùng `MessageId` trong lô, `CancellationToken`) **trước khi** stage vào EF `ChangeTracker` hoặc ghi sang MongoDB — lỗi một phần tử sẽ hủy cả lô.
  - ID delivery trong cùng lô dùng UUIDv7 tăng đơn điệu theo thứ tự chỉ số `0..N-1` (giữ thứ tự trong phạm vi một lần claim).

```csharp
// EF Core
await outboxBatch.EnqueueBatchAsync(
    ordersDb,
    events,
    evt => new OutboxPublishOptions { PartitionKey = evt.OrderId.ToString("N") },
    ct);
await ordersDb.SaveChangesAsync(ct);

// MongoDB (bên trong session.WithTransactionAsync)
await mongoOutboxBatch.EnqueueBatchAsync(session, events, cancellationToken: txCt);
```

---

## 5. `OutboxDelivery.Sequence`: Migration IDENTITY & Lưu ý khóa bảng lớn

Để bảo đảm thứ tự claim FIFO tất định khi nhiều bản ghi trùng `NextAttemptAtUtc` và `CreatedAtUtc` (khắc phục hoàn toàn lỗi `R10-26` do độ phân giải đồng hồ ~4 ms trong container SQL Server), `OutboxDelivery` bổ sung thuộc tính `Sequence` (`long`) kèm migration **`AddOutboxDeliverySequence`** trong cả `Aster.Messaging.Persistence.SqlServer` và `Aster.Messaging.Persistence.PostgreSql`:

- Nếu bạn dùng `AsterMessagingSchemaMigrator.MigrateAsync(...)` hoặc `AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(...)`, migration mới sẽ áp dụng khi chạy bước nâng cấp schema.
- **Nếu ứng dụng tự map outbox trong `DbContext` riêng** (tức gọi `modelBuilder.ConfigureAsterOutboxEntities(..., excludeFromMigrations: false)` để EF Core của `DbContext` nghiệp vụ tự quản lý schema thay vì dùng `AsterMessagingSchemaMigrator`): bạn **bắt buộc phải tự sinh và áp dụng EF Core migration** cho `DbContext` đó (`dotnet ef migrations add ...`) để bổ sung cột `Sequence` và tạo lại index `IX_OutboxDeliveries_Claim`.
- Khóa index lọc `IX_OutboxDeliveries_Claim` đổi từ `(NextAttemptAtUtc, CreatedAtUtc)` sang **`(NextAttemptAtUtc, CreatedAtUtc, Sequence)`** (`INCLUDE (TransportName)` trên SQL Server; `WHERE "Status" < 2` trên PostgreSQL).

### Lưu ý khóa bảng khi bảng `OutboxDeliveries` đã có dữ liệu lớn

- **SQL Server:** `ALTER TABLE [messaging].[OutboxDeliveries] ADD [Sequence] bigint NOT NULL IDENTITY(1,1)` điền giá trị cho toàn bộ dòng hiện có dưới khóa **`Sch-M`**, đồng thời `DROP INDEX` / `CREATE INDEX` trên `IX_OutboxDeliveries_Claim`.
- **PostgreSQL:** `ALTER TABLE "messaging"."OutboxDeliveries" ADD COLUMN "Sequence" bigint GENERATED ALWAYS AS IDENTITY NOT NULL` giữ khóa **`ACCESS EXCLUSIVE`** trong lúc điền identity cho các dòng cũ, và `CREATE INDEX` giữ khóa **`SHARE`** (chặn ghi đồng thời).
- **Khuyến nghị triển khai production:**
  1. Chạy dọn dẹp / xóa bớt các dòng `Published` (`Status = 2`) cũ trước giờ bảo trì để thu nhỏ bảng `OutboxDeliveries`.
  2. Xuất thử script SQL qua `dotnet ef migrations script` và chạy đo thời gian khóa trên bản sao staging có kích thước tương đương.
  3. Thực hiện trong cửa sổ bảo trì (hoặc trên PostgreSQL có thể tách bước tạo index bằng `CREATE INDEX CONCURRENTLY` rồi đồng bộ lịch sử migration).
  4. Không truyền giá trị `Sequence` vào lệnh `INSERT` / `SqlBulkCopy` thủ công vì cột do DB tự sinh (`IDENTITY` / `GENERATED ALWAYS AS IDENTITY`).

Chi tiết xem thêm tại [06 — Outbox, Inbox & SQL Server](06-outbox-inbox-sqlserver.md#7-nâng-cấp-bảng-lớn-có-sẵn-dữ-liệu-addoutboxdeliverysequence) và [12 — PostgreSQL](12-postgresql.md#6-nâng-cấp-bảng-lớn-có-sẵn-dữ-liệu-addoutboxdeliverysequence).

---

## 6. ADR-037: Tối ưu Inbox `OUTPUT 1` / `RETURNING 1` & Bỏ `SaveChangesAsync` thừa

`InboxConsumeMiddleware<TDbContext>` tối ưu đường chèn chống trùng lặp trên SQL Server và PostgreSQL mà không làm thay đổi ngữ nghĩa giao dịch của Inbox:

- **Chèn có điều kiện bỏ qua `ChangeTracker`:**
  - **SQL Server:** dùng `INSERT ... OUTPUT 1 SELECT ... WHERE NOT EXISTS (...)` với **`ExecuteScalarAsync`** (trả về `1` nếu chèn thành công, `null` nếu trùng) — miễn nhiễm với **`SET NOCOUNT ON`** hoặc trigger làm `ExecuteNonQueryAsync` trả `-1`.
  - **PostgreSQL:** dùng `INSERT ... ON CONFLICT ("ConsumerName", "TransportName", "MessageId") DO NOTHING RETURNING 1` với **`ExecuteScalarAsync`** — không còn ném `23505` hay đưa transaction sang trạng thái lỗi `25P02` ở đường trùng bình thường.
  - **Provider EF Core khác:** tự động fallback về `dbContext.Add(...)` + `SaveChangesAsync()`.
- **Hành vi cần lưu ý khi nâng cấp:**
  1. **Consumer không thay đổi entity EF (`!dbContext.ChangeTracker.HasChanges()`):** Sau khi `next()` hoàn tất, `InboxConsumeMiddleware` **bỏ qua** lời gọi `SaveChangesAsync` dư thừa. Nếu ứng dụng của bạn dùng `ISaveChangesInterceptor` (`SavingChanges`/`SavedChanges`) và kỳ vọng hook luôn chạy cả với message chỉ đọc (read-only), hãy gọi `await dbContext.SaveChangesAsync(ct)` tường minh trong consumer.
  2. **PostgreSQL `REPEATABLE READ` / `SERIALIZABLE`:** Khi hai giao dịch đồng thời chạy ở mức cô lập cao chạm xung đột tuần tự hóa (`40001`), lỗi được phân loại là transient để retry chính sách runtime thay vì coi là duplicate.
  3. **`CheckFirst` & `ExecutionStrategy`:** Khi `RetriesOnFailure == false`, middleware bỏ qua closure `strategy.ExecuteAsync`; chế độ `CheckFirst` dùng truy vấn tham số hóa `SELECT TOP (1) 1` / `SELECT 1 ... LIMIT 1` thay cho LINQ `AnyAsync`.

---

## 7. MongoDB: `R11-02` Fail-Fast Sai Định Nghĩa TTL (`3609`) & Cảnh Báo Document Non-UUID (`3613`)

### A. `R11-02` — Fail-fast khi index TTL sai định nghĩa (`EventId 3609`)

Từ `1.0.0-rc.3`, ngay cả khi bật **`CreateIndexes = true`**, `MongoMessagingStartupValidator` sẽ **fail-fast ngay lúc khởi động** (`MessagingConfigurationException`, EventId **`3609`**) nếu một trong các index TTL (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed`) đã tồn tại trên MongoDB nhưng **lệch key hoặc `partialFilterExpression`** (kiểm tra **trước** khi chạy `collMod`).

- **Lý do:** Nếu index `ix_ttl_published` bị tạo thiếu `partialFilterExpression: { status: 2 }`, TTL monitor của MongoDB có thể xóa nhầm các bản ghi outbox đang ở trạng thái `Pending`, `Leased` hoặc `DeadLettered`.
- **Các index phụ không phải TTL** (`ix_msg`, `ix_env_id`, `ix_dlq`) khi lệch định nghĩa vẫn chỉ ghi Warning **`3607`** như trước.
- **Cách xử lý nếu gặp lỗi `3609` khi nâng cấp:** Drop index TTL bị sai định nghĩa trên collection tương ứng rồi khởi động lại ứng dụng (hoặc tự tạo lại đúng định nghĩa):

```js
db.<prefix>outbox.dropIndex("ix_ttl_published")
```

### B. Cảnh báo `EventId 3613` — Document outbox có `_id` không phải UUID

Bước 1 của `MongoOutboxStore.Claim` lọc trực tiếp `_id: { $type: "binData" }` trên MongoDB nên các bản ghi chèn ngoài luồng có `_id` không phải `binData` (`ObjectId`, `string`, `int`, ...) được loại bỏ ngay ở tầng truy vấn mà **không** làm nghẽn batch hợp lệ và **không** phát Warning `3613`. Chỉ những document có `_id` kiểu `binData` nhưng không phải UUID hợp lệ (`UuidStandard`/`UuidLegacy`) mới bị bỏ qua ở bước đọc và ghi Warning **`3613`** (giới hạn tần suất **1 lần / 30 giây**, chỉ ghi tên collection và số **lượt bỏ qua** (`skip events`) tích lũy trong cửa sổ cooldown — không phải số document duy nhất, tuyệt đối không ghi `_id` hay payload).

- **Truy vấn kiểm tra ngoài luồng (chỉ đọc metadata, không đọc `env.body`):**

```js
db.<prefix>outbox.find(
  { _id: { $not: { $type: "binData" } } },
  { _id: 1, status: 1, transportName: 1, createdAtUtc: 1 }
)
```

*(Nếu Warning `3613` vẫn tiếp tục xuất hiện, kiểm tra thêm các bản ghi `status < 2` có `_id` kiểu `binData` nhưng subtype khác `3`/`4` hoặc không đủ `16` byte.)*

Chi tiết đầy đủ xem tại [14 — Outbox, Inbox & Saga với MongoDB](14-mongodb.md).

---

## 8. Các sửa lỗi & cải tiến khác trong `1.0.0-rc.3`

- **Kafka (`Aster.Messaging.Transport.Kafka`):** Khắc phục nhánh `seekConfirmed` trong `PartitionWorker` khi log bị cắt ngắn sau unclean leader election (`offset < _rewindTarget`) để xóa mục tiêu seek cũ thay vì lặp lại tới khi rebalance; lưu ý kịch bản unclean leader election có thể khiến consumer **replay lại từ offset bị cắt cụt (thậm chí toàn bộ partition còn lưu trên leader mới)**, do đó consumer vẫn phải idempotent hoặc bật Transactional Inbox.
- **Redis (`Aster.Messaging.Transport.Redis`):** `GetHealth()` ưu tiên báo `Unhealthy("auth-failed")` ngay sau `LifecycleState.Stopping`; giới hạn tần suất cảnh báo `ConsumerGroupMissing` (30 giây); ẩn thông tin nhạy cảm trong `ResolvedRedisSecurity.ToString()`.
- **RabbitMQ (`PublishBatchCore`):** Khi `attempt == 0` gặp refusal trì hoãn nhưng không thể retry do timeout hoặc đang stop (`!canRetryRefusal`), evict cache exchange và trả về timeout/`TransportUnavailableException` thay vì `MessagingException` (tránh phạt oan `AttemptCount` trong `OutboxDispatcher`); bỏ `Debug.Fail` khỏi `FinalizeBatchResults`.
- **SQL Server Validator & `Newtonsoft.Json`:** `SqlServerStoreSchemaValidator` kiểm tra thêm annotation `"Aster:StoreDialect"`; `NewtonsoftJsonMessageSerializer` map thêm `ArgumentException`/`InvalidOperationException` sang `MessageRejectedException` không rò rỉ dữ liệu.
- **Tối ưu hiệu năng in-process (`Aster.Mediator`, `Aster.Mapping`, `Aster.Messaging`):** Giảm cấp phát bộ nhớ và thời gian cold-start khi gửi mediator, map compile-time và `PublishBatch`.
