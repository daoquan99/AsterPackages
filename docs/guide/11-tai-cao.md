# 11 — Hướng dẫn cấu hình tải cao (`1.0.0-rc.5`)

Tài liệu này hướng dẫn các cơ chế tăng thông lượng (mục tiêu dải **chục nghìn – trăm nghìn msg/s** trên hạ tầng phù hợp), quy tắc đánh đổi bộ nhớ/độ trễ/thứ tự, và cách chạy bộ đo tải `Aster.LoadHarness` trong ASTER `1.0.0-rc.5`.

> **Lưu ý về ngữ nghĩa giao nhận:** Mọi đường dẫn batch và song song trong ASTER đều giữ nguyên ngữ nghĩa **at-least-once**. Khi có lỗi hoặc timeout giữa lúc xác nhận và cập nhật trạng thái, hệ thống có thể phát sinh bản ghi trùng lặp (chống trùng ở consumer bằng Transactional Inbox hoặc handler idempotent), không làm mất message đã confirm.

---

## 1. Publish Batch (`IBatchPublishEndpoint.PublishBatch`)

Khi ứng dụng cần phát nhiều event cùng lúc (không qua Outbox), dùng `IBatchPublishEndpoint.PublishBatch` thay cho vòng lặp `await publishEndpoint.Publish(...)` từng message để giảm số lần chờ round-trip xác nhận với broker:

```csharp
using Aster.Messaging;

public sealed class TelemetryIngestService(IBatchPublishEndpoint batchPublisher)
{
    public async Task IngestAsync(IReadOnlyList<MetricSampled> events, CancellationToken ct)
    {
        // Tối đa 1000 message mỗi lần gọi (TransportBatch.MaxItems = 1000)
        await batchPublisher.PublishBatch(
            events,
            msg => new PublishOptions
            {
                PartitionKey = msg.DeviceId,
            },
            ct);
    }
}
```

### Quy tắc & cơ chế theo transport

- **Giới hạn & kiểm tra trước khi phát:** `messages` nhận `1..1000` phần tử (`TransportBatch.MaxItems = 1000`). Mọi message trong một lần gọi phải nhắm **cùng một transport**; runtime serialize, kiểm tra hợp đồng, header, kích thước và trùng `MessageId` trong batch cho **tất cả** phần tử trước khi phát bất kỳ item nào (lỗi validate ném ngay và không gửi gì).
- **Xử lý lỗi từng phần (`BatchPublishException`):** Khi một phần tử bị từ chối/không routable/timeout, runtime vẫn hoàn tất các phần tử còn lại và ném `BatchPublishException` chứa danh sách `BatchPublishFailure` (theo thứ tự `Index` tăng dần, `SucceededCount`, EventId `2190`).
- **Decorator trên `IPublishEndpoint`:** `AddAsterMessaging` đăng ký `IBatchPublishEndpoint` trỏ trực tiếp vào `RuntimePublishEndpoint` mặc định (cùng lifetime singleton). Nếu bạn bọc decorator cho `IPublishEndpoint` trong DI, decorator đó **không** tự áp dụng cho `IBatchPublishEndpoint` trừ khi bạn đăng ký decorator riêng cho `IBatchPublishEndpoint`.

| Transport | Cơ chế `ITransportBatchPublisher` | Ghi chú hiệu năng & an toàn |
|---|---|---|
| **RabbitMQ** | Chọn slot qua `SelectIdleFirstSlot`, khai báo exchange thiếu (nếu có) dưới write gate ngắn, và pipeline đồng thời tối đa `MaxInFlightPublishesPerChannel` (`128` mặc định) `BasicPublishAsync` confirm trên mỗi kênh với deadline `PublishTimeout` chung (ADR-040). | Khi batch bị timeout, transport đóng/reset channel để các confirm kẹt thất bại với `TransportUnavailableException`. Tăng `PublisherChannelCount` (`1..128`, mặc định `Math.Clamp(ProcessorCount, 1, 16)`) hoặc `MaxInFlightPublishesPerChannel` (`1..4096`) cho tải song song cao. |
| **Kafka** | Kiểm tra trước tất cả item (mỗi đích `Send` kiểm tra topic 1 lần qua cache), gọi `ProduceAsync` liên tiếp không `await` từng item (producer `enable.idempotence=true`, `MaxInFlight=5` giữ thứ tự theo partition), rồi `Task.WhenAll` với `PublishTimeout` chung. | Kết hợp với `ProducerLinger` + `ProducerBatchSizeBytes` + `ProducerCompression` để `librdkafka` gom thành các RecordBatch lớn gửi broker. |
| **Redis Streams** | Kiểm tra và định tuyến toàn bộ item trước, rồi pipeline mọi lệnh `XADD` trong một `IBatch` duy nhất của `StackExchange.Redis`. | Giảm mạnh chi phí RTT mạng so với `XADD` đơn lẻ. |
| **Transport không hỗ trợ native** (vd. `InMemory`) | Fallback gọi đường đơn tuần tự cho từng item và gom kết quả/exception từng phần tử tương đương. | Giữ đúng hành vi ngoại lệ từng item (`ArgumentException` / `BatchPublishException`). |

---

## 2. Tinh chỉnh Kafka Producer & Consumer (`Aster.Messaging.Transport.Kafka`)

### A. Kafka Producer Knobs (`ProducerLinger`, `ProducerBatchSizeBytes`, `ProducerCompression`)

Từ `1.0.0-rc.2`, 5 khóa `linger.ms`, `queue.buffering.max.ms`, `batch.size`, `compression.type` và `compression.codec` bị chặn trong `KafkaTransport.ClientProperties` (`MessagingConfigurationException` lúc khởi động). Hãy cấu hình qua 3 property có kiểu mạnh trên `KafkaTransport`:

```csharp
messaging.AddTransport<KafkaTransport>("kafka", t =>
{
    t.BootstrapServers("kafka-1:9092,kafka-2:9092");
    t.DefaultPartitionCount = 6;
    t.ProducerLinger = TimeSpan.FromMilliseconds(5);     // null (mặc định) | 0..1000 ms (số ms nguyên)
    t.ProducerBatchSizeBytes = 65_536;                   // null (mặc định) | 1024..MaxMessageBytes
    t.ProducerCompression = KafkaCompression.Lz4;        // None (mặc định), Gzip, Snappy, Lz4, Zstd
});
```

- **`ProducerLinger` (`TimeSpan?`, `0..1000 ms`):** Mặc định `null` (dùng mặc định `librdkafka`, hành vi giống hệt `rc.1`). Đặt `2`–`10 ms` cho tải cao để `librdkafka` gom thêm bản ghi vào cùng batch, đánh đổi thêm tối đa `ProducerLinger` vào độ trễ phát.
- **`ProducerBatchSizeBytes` (`int?`, `1024..MaxMessageBytes`):** Mặc định `null`. Khi bật `ProducerLinger > 0` với lưu lượng lớn, đặt `65_536` (64 KiB) hoặc `131_072` (128 KiB) giúp batch đạt kích thước hiệu quả trước khi flush. Giá trị lớn hơn `MaxMessageBytes` bị từ chối lúc `Start`.
- **`ProducerCompression` (`KafkaCompression`):** Mặc định `None`. Với payload JSON lặp lại nhiều trường, `Lz4` hoặc `Zstd` giảm đáng kể băng thông mạng và dung lượng I/O broker, đổi lấy một phần CPU nén/giải nén ở producer và consumer.

### B. Kafka Consumer `PartitionQueueCapacity` & Công thức bộ nhớ (ADR-032)

`PartitionWorker` của `KafkaTransport` sử dụng hàng đợi FIFO có giới hạn theo từng partition (`PartitionQueueCapacity`, mặc định **`256`**, hợp lệ **`1..65_536`**) thay cho bộ đệm 1+1 cũ:

```csharp
t.PartitionQueueCapacity = 256; // High-water = 256, Low-water = 128
```

- **Hysteresis & Pause/Resume trực tiếp:** Khi hàng đợi của một partition chạm ngưỡng **high-water** (`PartitionQueueCapacity`), poll thread gọi `Pause` đồng bộ ngay tại chỗ; khi worker rút hàng đợi xuống ngưỡng **low-water** (`PartitionQueueCapacity / 2`, bằng `0` nếu `PartitionQueueCapacity == 1`), worker gọi `Resume` trực tiếp mà **không** chờ hết `PollTimeout` (50 ms) và **không** gọi `Seek` trên đường chạy bình thường.
- **Bảo toàn ngữ nghĩa:** Mỗi partition vẫn xử lý **tuần tự nghiêm ngặt** từng message, chỉ `StoreOffset` liên tục sau khi xử lý xong (hoặc produce DLQ thành công) với epoch guard. `ITransportCapabilities.Prefetch` vẫn là `false` (không hỗ trợ `PrefetchCount` kiểu AMQP).
- **Công thức ước tính bộ nhớ managed:**
  $$\text{Bộ nhớ trung bình} \approx \text{số partition được gán} \times (\text{PartitionQueueCapacity} + 1) \times \text{kích thước message trung bình}$$
  $$\text{Bộ nhớ xấu nhất} \approx \text{số partition được gán} \times (\text{PartitionQueueCapacity} + 1) \times \text{MaxMessageBytes}$$
  - Ví dụ (ADR-032): Với payload `512 B` và mặc định `PartitionQueueCapacity = 256`, mỗi partition tốn khoảng **128 KiB** (~768 KiB cho 6 partition).
  - Tuy nhiên, nếu mọi message đều chạm ngưỡng `MaxMessageBytes` mặc định (~4.3 MiB), trường hợp xấu nhất có thể tới **~1.1 GiB / partition** (chưa kể bộ đệm C `queued.max.messages.kbytes` mặc định 64 MiB của `librdkafka`). Trong container giới hạn RAM hoặc khi payload lớn, hãy giảm `PartitionQueueCapacity` xuống `16`–`64` và điều chỉnh `queued.max.messages.kbytes` qua `ClientProperties`.
- **Tăng song song consumer:** Kết hợp `DefaultPartitionCount` (hoặc số partition thực tế trên topic) ≥ `ConcurrentMessageLimit` và gán `PartitionKey` phân tán đều để nhiều partition chạy song song trên cùng worker hoặc nhiều replica.

---

## 3. Outbox Dispatcher: `MaxPublishConcurrency`, Batch Mark & Hợp đồng Lease (ADR-026)

Trên `OutboxDispatcherOptions` (package `Aster.Messaging.Persistence`):

```csharp
services.AddAsterOutboxDispatcher(o =>
{
    o.BatchSize = 200;                             // Mặc định 50
    o.MaxPublishConcurrency = 16;                  // Mặc định 1 (hợp lệ 1..256)
    o.LeaseDuration = TimeSpan.FromSeconds(30);    // Bắt buộc > 2 * PublishTimeout
    o.PublishTimeout = TimeSpan.FromSeconds(10);
});
```

### Khi nào nên tăng `BatchSize` và `MaxPublishConcurrency`

- Khi dùng mặc định `MaxPublishConcurrency = 1`, `OutboxDispatcher` phát từng delivery tuần tự và gọi `MarkPublished` từng dòng; thông lượng bị chặn bởi `1 / (RTT broker + RTT DB)`.
- Đặt `MaxPublishConcurrency > 1` (ví dụ `8`–`32`) cùng `BatchSize` tương ứng (`100`–`500`) khi cần đẩy backlog lớn hoặc đạt thông lượng cao.
- **Yêu cầu `IOutboxBatchStore`:** `MaxPublishConcurrency > 1` chỉ có hiệu lực khi store implement `IOutboxBatchStore` (các provider chính thức **SQL Server**, **PostgreSQL**, **Dapper** và **MongoDB** đều implement sẵn). Nếu store không hỗ trợ `IOutboxBatchStore`, dispatcher ghi **Warning `3063`** và tự chạy với `MaxPublishConcurrency = 1`.
- **Cơ chế batch mark:** Các delivery confirm thành công được gom vào bộ đệm và flush qua `IOutboxBatchStore.MarkPublishedBatch` (tối đa **500** dòng/round-trip) khi đạt **100** item, khi không còn item đang bay, hoặc trước bước release cuối. Nếu `MarkPublishedBatch` thất bại (Warning `3061`), dispatcher **không** reschedule mà để lease hết hạn để claim lại (tối đa gây trùng lặp, không mất message) và ghi nhận `outcome="completion_failed"` (`lease_lost` chỉ dùng khi store báo token lease của dispatcher không còn sở hữu dòng, Warning `3062`, hoặc `mark_outcome_unknown` Information `3066`/`3067` nếu lần thử trước đó đã timeout/gián đoạn sau khi gửi truy vấn nên không rõ server đã commit hay chưa; các lỗi ghi `Reschedule`/`MarkDeadLettered` trong deferred failure flush được cô lập từng item kèm Warning `3068` và `outcome="completion_failed"`). Toàn bộ permit của `MaxPublishConcurrency` được giải phóng **trước** bước DB completion (`MarkPublishedBatch` / `Reschedule` / `MarkDeadLettered`) để các transport/lane khác không bị treo theo SQL retry (đánh đổi: khi SQL chập chờn, các lane khác vẫn tiếp tục phát nên có thể tăng cửa sổ trùng lặp và số lệnh mark đồng thời bị chặn bởi số worker đang chạy thay vì `C`; xem ADR-041).

### Công thức Lease & Budget thời gian

- Cấu hình tĩnh bắt buộc: `LeaseDuration > 2 × PublishTimeout`.
- Trong lúc chạy `RunOnceAsync`, trước khi khởi chạy một item hoặc chunk batch mới, dispatcher kiểm tra ngân sách lease với đồng hồ đo `elapsed` tính từ **trước** lúc gọi `Claim`:
  $$\text{elapsed} + \text{PublishTimeout} < \text{LeaseDuration} - \text{safetyMargin}$$
  $$\text{safetyMargin} = \max(1\text{ s},\ 10\% \times \text{LeaseDuration})$$
- Các item còn lại chưa kịp khởi chạy sẽ được `Release` ngay để worker/vòng sau claim lại **mà không bị tăng `AttemptCount`**.

### Cảnh báo thứ tự khi `MaxPublishConcurrency > 1` (ADR-026 §3)

| Chế độ | Thứ tự giữa các message **không** `PartitionKey` hoặc **khác** `PartitionKey` | Thứ tự trong cùng `(transport, PartitionKey)` trong 1 batch |
|---|---|---|
| `MaxPublishConcurrency = 1` (mặc định, 1 replica) | Tuần tự theo thứ tự claim `(NextAttemptAtUtc, CreatedAtUtc)` | Tuần tự theo thứ tự claim |
| `MaxPublishConcurrency > 1` | **Không bảo đảm thứ tự** (các lane chạy song song) | **Chỉ bảo đảm cho một chuỗi thành công liên tiếp** (Info **`3060`**). Khi 1 item trong lane lỗi, mọi item chưa bắt đầu của cùng key (hoặc các item cùng key ở chunk native phía sau) bị **release không tính attempt**. |

- **Cách opt-out / giữ thứ tự nghiêm ngặt:** Giữ nguyên `MaxPublishConcurrency = 1` (mặc định) và chạy một replica dispatcher, hoặc luôn gán `PartitionKey` cho các sự kiện cần thứ tự cục bộ (vẫn tuân theo quy tắc chuỗi thành công liên tiếp khi có lỗi).

### Sizing Connection Pool cơ sở dữ liệu

- **PostgreSQL (`Npgsql`):** Đặt `Max Pool Size >= MaxPublishConcurrency + 4` (cộng thêm headroom cho truy vấn nghiệp vụ, Inbox, Saga và Cleanup).
- **SQL Server (`SqlClient`):** Đảm bảo `Max Pool Size` (mặc định `100`) lớn hơn `MaxPublishConcurrency` cộng tổng kết nối đồng thời từ consumer/API trong cùng process.
- **MongoDB (`MongoClientSettings.MaxConnectionPoolSize`):** Mặc định driver là `100`; khuyến nghị đặt `>= MaxPublishConcurrency + kết nối ứng dụng` (ví dụ `128`).

---

## 4. Transactional Inbox: `InsertFirst` vs `CheckFirst` (`InboxDuplicateCheck`)

Cả `AsterInboxOptions` (EF Core: SQL Server / PostgreSQL) và `AsterMongoInboxOptions` (MongoDB) đều hỗ trợ chọn chế độ kiểm tra trùng lặp:

```csharp
// EF Core (SQL Server / PostgreSQL)
services.AddAsterInbox<OrdersDbContext>(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst; // Mặc định: InsertFirst
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});

// MongoDB
services.AddAsterMongoInbox(o =>
{
    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst; // Mặc định: InsertFirst
    o.Consumers.Add(typeof(OrderCreatedConsumer));
});
```

| Chiến lược | Cơ chế | Khi nào nên dùng |
|---|---|---|
| **`InsertFirst`** *(mặc định)* | Mở transaction ngay và `INSERT` vào bảng/collection Inbox; khóa chính / unique index chặn trùng. | **Hệ thống thông thường (tỉ lệ trùng lặp thấp, < 5%).** Chỉ tốn 1 round-trip DB cho mỗi message mới hợp lệ. |
| **`CheckFirst`** | Chạy truy vấn đọc kiểm tra tồn tại **ngoài transaction** (`AnyAsync().AsNoTracking()` trên EF Core; `find` theo `_id` với `ReadConcern.Majority` + `ReadPreference.Primary` trên MongoDB) trước khi mở transaction. Nếu đã có bản ghi, bỏ qua ngay không mở transaction; nếu chưa có, vẫn chạy `InsertFirst` làm chốt chặn cuối cùng. | **Khi tỉ lệ redelivery/trùng lặp cao** (replay DLQ hàng loạt, bão retry do sập downstream), giúp tránh chi phí mở transaction và rollback exception duplicate key. Không có lợi nếu gần như mọi message đều là mới (tốn thêm 1 query đọc). |

---

## 5. MongoDB Outbox Index `ix_claim_v2` (ADR-033)

Từ `1.0.0-rc.2`, `Aster.Messaging.Persistence.MongoDb` thay index claim cũ `ix_claim` bằng **`ix_claim_v2`**:

- **Định nghĩa:** `{ nextAttemptAtUtc: 1, createdAtUtc: 1, transportName: 1, _id: 1 }` với `partialFilterExpression: { status: { $lt: 2 } }`.
- **Tác dụng hiệu năng:** Đưa `nextAttemptAtUtc` và `createdAtUtc` lên đầu khóa index để MongoDB quét trực tiếp theo thứ tự claim (`IXSCAN -> FETCH -> LIMIT`) và dừng ngay tại kích thước batch, **loại bỏ** bước `SORT` trong RAM trên toàn bộ backlog đang chờ (`O(N²/batch)` ở `ix_claim` cũ), đồng thời vẫn giữ bộ lọc thời gian phía server `$expr: { $lte: ["$nextAttemptAtUtc", "$$NOW"] }`.
- **Lưu ý nhiều transport:** Vì `transportName` ở vị trí thứ 3, nếu có backlog đến hạn của transport khác có `nextAttemptAtUtc` sớm hơn, MongoDB vẫn quét các key index đó (index-only scan, không `FETCH`).
- **Rollout trên collection lớn:** Nếu collection `{p}outbox` đang chứa nhiều dữ liệu, hãy tạo trước `ix_claim_v2` ngoài giờ cao điểm trước khi khởi động `1.0.0-rc.2` (xem chi tiết lệnh `createIndex` tại [Hướng dẫn nâng cấp `rc.1 → rc.2`](16-nang-cap-rc1-rc2.md)).

---

## 6. Redis Streams: `MaxMessageBytes`, Poll, Claim & Trim (ADR-029)

- **`MaxMessageBytes`:** Mặc định `4_202_496` bytes (`4 MiB + 8 KiB` header budget, khớp `AsterMessagingBuilder.MaxMessageBodyBytes = 4 MiB` để cấu hình mặc định khởi động được ngay). Tuy nhiên, **Redis giữ toàn bộ stream trong RAM** — với tải cao hoặc payload lớn, hãy giảm `MaxMessageBytes` (và `MaxMessageBodyBytes`) để tránh cạn RAM hoặc chạm ngưỡng `maxmemory`.
- **Bắt buộc `maxmemory-policy noeviction`:** Không dùng chính sách eviction tự xóa key (`allkeys-lru`, `volatile-lru`...). Lúc `Start`, `RedisTransport` kiểm tra `INFO memory` bằng một kết nối admin ngắn hạn và ghi Warning `2802` (`eviction-policy-unsafe`) nếu khác `noeviction`.
- **`MaxPollInterval` (mặc định `100 ms`, `10 ms..5 s`):** Do `StackExchange.Redis` không dùng `XREADGROUP BLOCK`, mỗi consumer backoff từ `1 ms` lên tới `MaxPollInterval` khi stream rỗng. Giảm `MaxPollInterval` xuống `10`–`20 ms` nếu cần độ trễ thấp khi tải thưa (tăng nhẹ số lệnh `XREADGROUP` khi rảnh).
- **`ClaimIdleTime` & `ClaimInterval`:** Giữ `ClaimIdleTime` (mặc định `60 s`) lớn hơn thời gian xử lý thực tế tối đa của consumer; heartbeat `XCLAIM 0 JUSTID` gia hạn mỗi `ClaimIdleTime / 3` cho mọi ID đang giữ trong PEL (gồm cả prefetch buffer).
- **`TrimInterval` & Orphan group:** `XTRIM MINID ~` chỉ cắt tới mốc nhỏ nhất của `LowestPendingId` / `LastDeliveredId` qua mọi consumer group. Hãy xóa các consumer group không còn sử dụng để không ghim RAM stream vô hạn.

---

## 7. Tinh chỉnh RabbitMQ: Tách kết nối, Confirm Pipelining, Ack Batching & Prefetch (ADR-035, ADR-038, ADR-040)

```csharp
messaging.AddTransport<RabbitMqTransport>("rabbitmq", t =>
{
    t.ConnectionString(rabbitUri);
    t.SeparateConsumerConnection = true;                  // Mặc định true (<name>-publish / <name>-consume; 2 connection/instance)
    t.PublisherChannelCount = 16;                         // 1..128, mặc định Clamp(ProcessorCount, 1, 16)
    t.MaxInFlightPublishesPerChannel = 128;               // 1..4096, mặc định 128 (ADR-040 pipelining)
    t.ConsumerPrefetchMemoryBudgetBytes = null; // Mặc định null (tắt, opt-in; ví dụ 256L * 1024 * 1024 để bật giới hạn)
    t.ConsumerAckBatchSize = 32;                          // 1..4096, mặc định 32
    t.ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5); // >0..30s, mặc định 5 ms
});
```

- **Tách kết nối Publish/Consume (`SeparateConsumerConnection = true`, ADR-038):** Mặc định mở **`2` kết nối độc lập mỗi instance** (`<ClientProvidedName>-publish` cho publish/send/redelivery/DLQ/admin và `<ClientProvidedName>-consume` cho consumer và temporary reply queue), tránh tình trạng `basic.ack` xếp sau frame publish lớn hoặc bị nghẽn theo TCP backpressure/credit-flow của publisher. Lưu ý tính gấp đôi số kết nối vào giới hạn `max-connections` của broker (hoặc đặt `SeparateConsumerConnection = false` nếu cần giữ hành vi dùng chung 1 kết nối như `1.0.0-rc.2`). Khi tăng `PublisherChannelCount` lên mức lớn (`32`–`128`), cần bảo đảm `channel_max` của broker lớn hơn `PublisherChannelCount + 2` (kênh DLQ/redelivery) `+ 1` (provision/admin); lúc `Start`, transport kiểm tra `IConnection.ChannelMax` và ghi Warning `4020` nếu vượt ngưỡng. Khi publish connection mất, bị `connection.blocked` (kèm thời gian tạm dừng tối thiểu `1 s` và hysteresis tới `8 s` nếu cảnh báo dao động), hoặc gặp publish-confirm timeout, consumer bền vững tự tạm dừng (`Degraded` `"durable-consumer-paused"`) để không đẩy message sang DLQ vì lỗi hạ tầng và tự phục hồi khi publish hoạt động lại ở cả hai chế độ `SeparateConsumerConnection = true` và `false` (còn temporary reply consumer vẫn chạy bình thường).
- **Cumulative Ack Batching & Phục hồi kênh (ADR-035):** Consumer gom `basic.ack(multiple: true)` theo dải `DeliveryTag` liên tục theo `ConsumerAckBatchSize` (tự giới hạn `<= Math.Max(1, prefetch / 2)`) và `ConsumerAckFlushInterval`, tự mở kẹt head-of-line khi có handler chậm. Kết nối consume đặt `TopologyRecoveryFilter { ConsumerFilter = _ => false }` để sau khi kết nối phục hồi, consumer chỉ đóng kênh cũ và tạo `IChannel` mới + `ChannelAckBatcher` mới mà không bị requeue hai lần (`x-delivery-count` chỉ +1).
- **Prefetch cho Quorum Queue & Giới hạn bộ nhớ client (`ConsumerPrefetchMemoryBudgetBytes`):** Khi `PrefetchCount == null`, quorum queue bền vững hướng tới `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` và temporary exclusive reply queue dùng `Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)`. `ConsumerPrefetchMemoryBudgetBytes` mặc định là **`null`** (tắt, opt-in), giữ mô hình **count-bounded như phần do ASTER quản lý ở Kafka và Redis** *(lưu ý `librdkafka` tự có giới hạn byte `queued.max.messages.kbytes`)*. Nếu bật `ConsumerPrefetchMemoryBudgetBytes`, giá trị mục tiêu được chặn trên theo `(int)Math.Clamp(budget / MaxMessageBytes, 1L, ushort.MaxValue)` trước khi lấy `Math.Clamp(Math.Max(..., concurrency), 1, ushort.MaxValue)` (giữ sàn `ConcurrentMessageLimit` và ghi `EventId 4024` một lần mỗi endpoint/instance khi bị chặn; `EventId 4025` `Debug` mỗi lần mở kênh). Vì `RabbitMQ.Client` 7.x lắp ráp và đệm toàn bộ body trong hàng đợi dispatcher không giới hạn trước khi ASTER kiểm `MaxMessageBytes`, chi phí bộ nhớ đệm tệ nhất mỗi endpoint xấp xỉ `effectivePrefetch × min(broker max_message_size, actual message size)` (mặc định `1024 × broker max_message_size`, ví dụ `16 GiB/endpoint` trên RabbitMQ 4.x `16 MiB`); `ConsumerPrefetchMemoryBudgetBytes` chỉ là hard byte bound khi `broker max_message_size <= MaxMessageBytes` (hãy cấu hình `max_message_size` trên broker tương ứng, hoặc giới hạn bằng `Endpoint.PrefetchCount` tường minh / `ConsumerPrefetchMemoryBudgetBytes`). Kết quả đo trên `rabbitmq.e2e` với `SeparateConsumerConnection = true` và `PrefetchCount` tường minh (batch `100`, `concurrency = 16`, 512 B payload):
  - `prefetch = 64`: `10.7k–11.5k msg/s`, `p50 ~4.1–4.5 s`
  - `prefetch = 256`: `21.1k msg/s`
  - `prefetch = 512`: `21.3k msg/s`
  - `prefetch = 1024`: `22.2k msg/s` (`25.0k msg/s` peak), `p50 197.9 ms`, `p99 495.1 ms`, broker RAM `185 MiB`.

---

## 8. Khuyến nghị cấu hình theo mục tiêu chục–trăm nghìn msg/s

| Kịch bản | Mục tiêu gợi ý | Cấu hình khuyến nghị |
|---|---|---|
| **Kafka Publish / E2E** | Hàng chục nghìn msg/s | `IBatchPublishEndpoint.PublishBatch` (`batch-size` ~`100`–`500`), `ProducerLinger = 5 ms`, `ProducerBatchSizeBytes = 65_536`–`131_072`, `ProducerCompression = Lz4`, `DefaultPartitionCount >= 6`, gán `PartitionKey` phân tán đều, `PartitionQueueCapacity = 256` (giảm nếu payload lớn), `ConcurrentMessageLimit = 8`–`16`. |
| **RabbitMQ Publish / E2E** | Chục nghìn msg/s | `IBatchPublishEndpoint.PublishBatch` (`batch-size` `100`), `SeparateConsumerConnection = true` (mặc định), `PublisherChannelCount = 8`–`16`, `ConsumerAckBatchSize = 32`, `ConcurrentMessageLimit = 16`–`32`; mặc định `PrefetchCount == null` (với `ConsumerPrefetchMemoryBudgetBytes = null`) tự động dùng `prefetch = 1024` ở `concurrency = 16` (đặt tường minh `PrefetchCount` hoặc `ConsumerPrefetchMemoryBudgetBytes` nếu payload lớn) — `prefetch = 1024` ở `concurrency = 16` đạt `22.2k msg/s`, peak `25.0k msg/s`, `p50 197.9 ms`, `p99 495.1 ms`, broker RAM `185 MiB` trên quorum queue. |
| **Redis Streams Publish / E2E** | Chục nghìn – trăm nghìn msg/s | `IBatchPublishEndpoint.PublishBatch`, `PrefetchCount = 64`–`256`, `ConcurrentMessageLimit = 8`–`32`, giảm `MaxMessageBytes` phù hợp kích thước payload thật, bật `noeviction` + AOF theo yêu cầu bền vững. |
| **Transactional Outbox (SQL Server / PostgreSQL / MongoDB)** | Hàng nghìn – chục nghìn msg/s relay | `OutboxDispatcherOptions.BatchSize = 100`–`500`, `MaxPublishConcurrency = 16`–`32`, tăng `Max Pool Size >= MaxPublishConcurrency + 4` (PG) / `MaxConnectionPoolSize = 128` (Mongo), dùng `ix_claim_v2` (Mongo), bật cleanup/TTL giữ bảng outbox gọn. |
| **Consumer Inbox dưới bão trùng lặp** | Giảm tải DB transaction | Bật `InboxDuplicateCheck.CheckFirst` khi tỉ lệ trùng lặp cao; giữ `InsertFirst` khi tỉ lệ trùng lặp thấp. |

---

## 9. Chạy Load Harness (`Aster.LoadHarness`) và Bảng kết quả

> **Giới hạn phạm vi đo:** `Aster.LoadHarness` chạy trên một máy trạm đơn lẻ với Docker Desktop (container broker/DB bị giới hạn **2 CPU / 2 GiB RAM**; `MSSQL_MEMORY_LIMIT_MB=1280` mặc định cho SQL Server). Client và container chạy chung host và mạng ảo, và Testcontainers không báo cáo CPU% của broker/DB. **Không** suy diễn các số đo này thành năng lực (capacity) môi trường production phân tán — chỉ dùng để so sánh trước/sau trên cùng máy và cùng cấu hình (ADR-025).

### Lệnh chạy chuẩn

```powershell
# Chạy 1 kịch bản cụ thể (lặp 3 lần, 100k message, batch 100)
pwsh eng/scripts/load.ps1 -Scenario kafka.e2e -Label after -Messages 100000 -Warmup 5000 -PublishMode batch -BatchSize 100 -KafkaLingerMs 5 -KafkaBatchBytes 65536 -KafkaCompression lz4 -Repeat 3

# Đo rabbitmq.e2e đối chứng tách/gộp connection (mặc định true)
dotnet run -c Release --project tests/Load/Aster.LoadHarness -- --scenario rabbitmq.e2e --messages 100000 --warmup 5000 --publish-mode batch --batch-size 100 --rabbit-separate-connections true --repeat 3

# Hoặc chạy toàn bộ kịch bản đã cài đặt
pwsh eng/scripts/load.ps1 -Scenario all -Label after -Repeat 3
```

File Markdown kết quả được xuất tại `docs/benchmarks/load-<label>-<sha>.md` (kèm dữ liệu thô JSONL trong `artifacts/load/<sha>/`).

### Bảng số đo chính thức (`1.0.0-rc.2`, median & `min–max` qua 3 lần lặp; cập nhật cuối `@49211db`, outbox tính theo *drain*)

| Scenario ID | Mô tả ngắn | Before (`rc.1` defaults) | After (`rc.2` tuned) | Báo cáo chi tiết |
|---|---|---:|---:|---|
| `rabbitmq.publish` | Publish RabbitMQ (16 producer) | **2,871.8 msg/s** (2,834.3–3,235.6) | **38,001.5 msg/s** (32,315.7–39,008.6) | [report-p10.md](../benchmarks/report-p10.md) |
| `rabbitmq.e2e` | Publish → Consume RabbitMQ | **2,691.4 msg/s** (2,537.0–2,745.8) | **11,607.1 msg/s** (10,952.3–11,774.3) | [report-p10.md](../benchmarks/report-p10.md) |
| `kafka.publish` | Publish Kafka (6 partition) | **1,031.1 msg/s** (1,028.5–1,047.9; *20k*) | **48,256.6 msg/s** (46,448.5–48,972.9; *100k*) | [report-p10.md](../benchmarks/report-p10.md) |
| `kafka.e2e` | Publish → Consume Kafka | **57.0 msg/s** (52.8–211.4; *20k*) | **38,451.9 msg/s** (12,719.8–38,492.5; *100k*) | [report-p10.md](../benchmarks/report-p10.md) |
| `redis.publish` | Publish Redis Streams | — *(19,240.3 msg/s single)* | **130,130.8 msg/s** (85,760.7–140,871.2) | [report-p10.md](../benchmarks/report-p10.md) |
| `redis.e2e` | Publish → Consume Redis Streams | — *(13,145.1 msg/s single)* | **19,405.0 msg/s** (14,378.2–20,848.0) | [report-p10.md](../benchmarks/report-p10.md) |
| `outbox.sqlserver.enqueue` | Enqueue Outbox SQL Server | **1,454.2 msg/s** (1,338.6–1,504.1) | **1,401.8 msg/s** (949.4–1,468.6) | [report-p10.md](../benchmarks/report-p10.md) |
| `outbox.sqlserver.rabbitmq` | Drain Outbox SQL Server → RabbitMQ | **TIMEOUT** *(>600s, C=1)* | **1,970.9 msg/s** (1,950.3–2,041.8; *drain*) | [report-p10.md](../benchmarks/report-p10.md) |
| `outbox.sqlserver.kafka` | Drain Outbox SQL Server → Kafka | **TIMEOUT** *(≈54 phút, 20k, C=1)* | **2,237.5 msg/s** (2,169.8–2,332.8; *drain*) | [report-p10.md](../benchmarks/report-p10.md) |
| `outbox.postgresql.enqueue` | Enqueue Outbox PostgreSQL | — *(2,322.7 msg/s C=1)* | **2,598.8 msg/s** (2,579.7–2,716.4) | [report-p10.md](../benchmarks/report-p10.md) |
| `outbox.postgresql.rabbitmq` | Drain Outbox PostgreSQL → RabbitMQ | — | **2,475.9 msg/s** (2,462.4–2,817.7; *drain*) | [report-p10.md](../benchmarks/report-p10.md) |
| `outbox.mongodb.enqueue` | Enqueue Outbox MongoDB | — *(1,798.6 msg/s C=1)* | **1,831.4 msg/s** (1,760.6–1,842.5) | [report-p10.md](../benchmarks/report-p10.md) |
| `outbox.mongodb.rabbitmq` | Drain Outbox MongoDB → RabbitMQ (`ix_claim_v2`) | — | **2,249.1 msg/s** (2,244.1–2,262.3; *drain*) | [report-p10.md](../benchmarks/report-p10.md) |
| `inbox.sqlserver` | Inbox SQL Server (`InsertFirst` vs `CheckFirst`) | **1,218.0 msg/s** (1,198.7–1,270.3; *InsertFirst*) | **1,172.9 msg/s** (1,166.4–1,201.5; *CheckFirst*) | [report-p10.md](../benchmarks/report-p10.md) |
