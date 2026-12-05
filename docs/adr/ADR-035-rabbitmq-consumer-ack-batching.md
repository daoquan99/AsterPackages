# ADR-035: RabbitMQ Consumer Contiguous Cumulative Ack Batching & Prefetch Tuning

**Status:** Accepted (2026-12-03, Phase 10)

## Bối cảnh & vấn đề

Trên baseline `4daf346` / `d24af85`, kịch bản `rabbitmq.publish` (batch 100) đạt **36,000 msg/s**, nhưng `rabbitmq.e2e` (16 consumer concurrency, prefetch 64, 512 B payload) chỉ đạt **10,020 msg/s** với độ trễ p50 ~4.7 s (hàng đợi dồn về phía consume).

Phân tích `RabbitMqTransportConsumer` và `RabbitMqEnvelopeMapper` cho thấy 4 nguyên nhân cộng hưởng:
1. **Ack đơn từng message tuần tự hoá sau `_channelOpGate` (`RabbitMqTransportConsumer.cs`):** mỗi delivery thành công đều chờ `_channelOpGate` (`SemaphoreSlim(1, 1)`) và đợi `channel.BasicAckAsync(deliveryTag, multiple: false)` hoàn tất *trước khi* thoát `OnMessageReceivedAsync`, khiến toàn bộ 16 worker tranh chấp trên 1 semaphore, giữ slot `ConsumerDispatchConcurrency` trong lúc chờ I/O và ép quorum queue trên broker xử lý 1 lệnh `basic.ack` riêng lẻ cho từng message.
2. **Mặc định `PrefetchCount == null` quá thấp (`Math.Max(16, concurrency)`):** khi `ConcurrentMessageLimit = 16` và không cấu hình `PrefetchCount`, prefetch chỉ là `16` (`1x concurrency`), không đủ dư địa pipeline trong lúc handler chạy hoặc chờ batch ack.
3. **Cấp phát thừa mỗi delivery (`RabbitMqEnvelopeMapper`):** luôn cấp phát `Dictionary<string, string>` cho `userHeaders` kể cả khi không có user header, và cấp phát `string` trung gian khi parse `aster-schema-version` và `aster-created-at`.

## Quyết định

1. **`ChannelAckBatcher` — Cumulative Ack theo dải `DeliveryTag` liên tục (`multiple: true`):**
   - Mỗi kênh consumer gắn một `ChannelAckBatcher` dùng ring buffer (không cấp phát mỗi message) theo dõi trạng thái từng `DeliveryTag` trên kênh (`Empty` / `InFlight` / `ReadyToAck` / `SettledNonAck` / `AckedIndividually`).
   - Watermark liên tục chỉ tiến qua các tag **đã đi qua `BeginDelivery`** và đã hoàn tất (`ReadyToAck`), đã xử lý xong non-ack trên kênh (`SettledNonAck` sau khi `BasicNack`/`BasicReject`/DLQ `BasicAck` hoàn tất thành công), hoặc đã ack đơn khi mở kẹt (`AckedIndividually`). **Không bao giờ** nhảy watermark tới `_maxSeenTag`, và **không bao giờ** ack vượt qua tag chưa thấy (`Empty`), tag đang chạy dở (`InFlight`), tag chưa nack/DLQ xong, hoặc tag bị bỏ dở (`LeftUnacked`, vd. lỗi `AfterHandlerBeforeAck`, lỗi ngoại lệ trong `OnMessageReceivedAsync`, hoặc abandoned lúc `Stop`).
   - **Giải phóng head-of-line blocking khi watermark kẹt (P1-B):** khi một message chậm hoặc đang chạy retry delay trong handler (`MessagingRuntime` ngủ giữa các lần thử lại bên trong handler) làm kẹt watermark trong khi số tag `ReadyToAck` phía trên đạt `>= _effectiveBatchSize` hoặc `ConsumerAckFlushInterval` hết hạn, flusher gửi `BasicAckAsync(tag, multiple: false)` cho các tag đó và chuyển trạng thái trên ring sang `AckedIndividually`. Khi tag kẹt phía dưới settle sau đó, watermark bước qua các ô `AckedIndividually` nhưng **tuyệt đối không** dùng tag `AckedIndividually` làm tag `N` của `BasicAckAsync(N, multiple: true)` (tránh lỗi `406 PRECONDITION_FAILED` trên broker đối với tag đã settle).
   - **Gap mode (`LeftUnacked`) không phình ring:** khi một tag rơi vào `LeftUnacked`, cờ barrier `_hasUnackableGap` chặn mọi `multiple: true` vượt qua `_poisonedMinTag`; mọi tag `>= _poisonedMinTag` đi thẳng vào hàng đợi ack đơn (`multiple: false`) mà **không** ghi vào ring hay mở rộng ring (tránh cấp phát cỡ `tag - watermark`). Nếu có tag kẹt rất lâu làm ring vượt quá `MaxRingCapacity` (`262,144`), batcher chuyển an toàn sang chế độ ack đơn vĩnh viễn.
   - Một tác vụ flush nền duy nhất gửi `BasicAckAsync(tag, multiple: true)` khi đủ ngưỡng hiệu dụng hoặc hết `ConsumerAckFlushInterval` (khi idle không chạy timer nền), vẫn tuần tự qua `_channelOpGate` để không va chạm với `BasicNack`/`BasicReject`/`BasicCancel`.
   - `Stop()` và `DisposeAsync()` đợi handler in-flight drain xong rồi gọi `FlushAndDisposeAsync(ChannelCloseTimeout)` để flush lô ack cuối cùng **trước khi** đóng kênh (và luôn dispose `_wakeSignal` kể cả khi flush timeout).
   - **An toàn sau `OnChannelShutdown`:** khi `ChannelShutdownAsync` bất ngờ xảy ra (vd. rớt kết nối với `AutomaticRecoveryEnabled = true`), `OnChannelShutdown()` tăng `_generation` để bỏ qua các completion từ thế hệ cũ, huỷ các lô chưa flush (broker redeliver đầy đủ theo at-least-once), không nhảy watermark qua tag chưa thấy, và chuyển batcher của kênh đó sang **vĩnh viễn ack lẻ (`multiple: false`)** cho đến hết đời kênh. Nếu recovery tạo `IChannel` mới, kênh mới sẽ nhận `ChannelAckBatcher` mới với batching bật lại.
2. **Option tường minh với mặc định an toàn trên `RabbitMqTransport`:**
   - `ConsumerAckBatchSize` (`1..4096`, mặc định **32**). Ngưỡng hiệu dụng mỗi consumer tự động giới hạn bởi `Math.Min(ConsumerAckBatchSize, Math.Max(1, prefetch / 2))` để không làm nghẽn consumer có `PrefetchCount` nhỏ (vd. `PrefetchCount = 1` hoặc `2`).
   - `ConsumerAckFlushInterval` (`> 0` và `<= 30 s`, mặc định **5 ms**).
3. **Prefetch mặc định & `ConsumerDispatchConcurrency`:**
   - Giữ `ConsumerDispatchConcurrency = Endpoint.ConcurrentMessageLimit ?? 1` (bảo toàn FIFO khi limit = 1) và `BasicQosAsync(..., global: false)` (per-consumer).
   - Khi `Endpoint.PrefetchCount == null`, nâng mặc định từ `Math.Max(16, concurrency)` lên `Math.Clamp(Math.Max(64, concurrency * 4), 1, ushort.MaxValue)` để có dư địa pipeline cho batch ack; giữ nguyên giá trị `Endpoint.PrefetchCount` khi người dùng chỉ định tường minh.
4. **Giảm cấp phát nóng trong `RabbitMqEnvelopeMapper`:**
   - Dùng `ReadOnlyDictionary` rỗng dùng chung khi delivery không có user header; parse `aster-schema-version` qua `Utf8Parser` và `aster-created-at` ASCII qua `stackalloc char` trước khi fallback sang đường strict UTF-8.

## Hệ quả & Đánh đổi

- **At-least-once giữ nguyên (không phải exactly-once):** nếu kênh/kết nối sập trước khi lô ack được flush tới broker, các message trong lô chưa flush sẽ được redeliver; consumer vẫn phải idempotent.
- **Drain timeout hoặc `FlushAndDisposeAsync` timeout khi `Stop()`:** nếu caller huỷ `Stop(cancellationToken)` và `AbandonAckGracePeriod` (250 ms) hết trước khi handler hoàn tất, hoặc nếu `FlushAndDisposeAsync(ChannelCloseTimeout)` hết thời gian trước khi flush xong lô cuối, việc đóng kênh khiến broker **redeliver** toàn bộ các delivery chưa được ack trên kênh (tăng `x-delivery-count` trên quorum queue).
- **Lỗi bất ngờ khi flush (`catch (Exception)` trong `SendAckSafeAsync`):** nếu `BasicAckAsync` ném ngoại lệ ngoài `AlreadyClosedException`/`ObjectDisposedException`, flusher ghi log cảnh báo `MessageAckFailed` (`EventId 4012`) và **bỏ qua lô/ack đó** (không retry vòng lặp vô hạn). Các delivery chưa được broker ack sẽ giữ credit prefetch cho tới khi một lô `multiple: true` sau đó phủ qua (nếu có) hoặc tới khi kênh đóng, lúc đó broker sẽ redeliver đầy đủ.
- **Đánh đổi head-of-line unblocking (P1-B):** khi một message chậm hoặc đang retry vượt quá `ConsumerAckFlushInterval` hoặc để `>= _effectiveBatchSize` message phía sau hoàn tất trước, batcher chấp nhận quay về ack đơn (`multiple: false`) cho các message phía trên để tránh cạn prefetch credit và tránh đứng consumer (`0` throughput), đánh đổi bằng nhiều frame `basic.ack` hơn trong khoảng thời gian có message chậm/retry. Workload có độ lệch latency handler tự nhiên lớn hơn `5 ms` có thể tăng `ConsumerAckFlushInterval` hoặc `ConsumerAckBatchSize` nếu muốn ưu tiên gộp lô hơn.
- **Độ trễ ack ở tải thấp:** khi lưu lượng thấp hơn `effectiveBatchSize`, một message có thể chờ tối đa `ConsumerAckFlushInterval` (mặc định `5 ms`) trước khi broker nhận `basic.ack`, hoặc được flush ngay khi `Stop()`/`DisposeAsync()`. Người dùng cần ack tức thì có thể đặt `ConsumerAckBatchSize = 1`.
- **Bộ nhớ:** ring buffer mỗi kênh cấp phát ban đầu theo `prefetch * 2` (tối thiểu 256 phần tử) và tối đa `MaxRingCapacity` (`262,144` phần tử khi một tag kẹt lâu mà không bị `LeftUnacked`), không cấp phát theo từng message.

## Phụ lục cập nhật — `R11-01` (Phase 11, Prefetch mặc định cho Quorum Queue)

Sau khi tách kết nối publish/consume (ADR-038), đo kiểm chứng trên `rabbitmq.e2e` (quorum queue, `concurrency = 16`, 512 B payload) cho thấy mặc định cũ `Math.Clamp(Math.Max(64, concurrency * 4), 1, 65535)` (ra `64`) bị nghẽn vòng Raft confirm (`10.7k–11.5k msg/s`, `p50 ~4.1–4.5 s`). Các mốc cao hơn cho thấy `256` đạt `21.1k msg/s`, `512` đạt `21.3k msg/s`, và `1024` đạt `22.2k msg/s` (`25.0k` peak) với `p50 197.9 ms`, `p99 495.1 ms` và broker RAM `185 MiB`. Vì vậy công thức mặc định khi `Endpoint.PrefetchCount == null` được cập nhật thành `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` (trong khi `Endpoint.PrefetchCount` đặt tường minh vẫn giữ nguyên dải `1..65535`). Đồng thời `DrainAboveWatermarkReadyToAckLocked` trong `ChannelAckBatcher` được bổ sung cơ chế tự đối soát `_aboveWatermarkReadyCount` về `0` sau khi quét `[start..end]` để tránh lặp rỗng trong `FlushLoopAsync` nếu bộ đếm lệch.

## Phụ lục cập nhật — Bộ nhớ client & giới hạn prefetch mặc định (Phase 12)

1. **Tách công thức mặc định theo loại queue (`Endpoint.Temporary`):**
   - Công thức quorum queue `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` chỉ áp dụng cho **durable quorum queue** (`!Endpoint.Temporary`).
   - **Classic exclusive temporary reply queue** (`Endpoint.Temporary == true`) dùng mức nhẹ hơn: `Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)`.
2. **Giới hạn theo ngân sách bộ nhớ client (`RabbitMqTransport.ConsumerPrefetchMemoryBudgetBytes`):**
   - Ở `1.0.0-rc.3`, prefetch mặc định `1024` với `MaxMessageSizeBytes` mặc định `16 MiB` có thể cho phép client kéo tối đa `1024 × 16 MiB = 16 GiB / endpoint` nếu queue chứa nhiều message lớn, dễ gây OOM trong container.
   - Bổ sung option `public long? ConsumerPrefetchMemoryBudgetBytes { get; set; }` trên `RabbitMqTransport` với mặc định **`256 MiB` (`268,435,456` bytes)** (`> 0` hoặc `null` để tắt giới hạn ngân sách). Khi `Endpoint.PrefetchCount == null` và `ConsumerPrefetchMemoryBudgetBytes != null`, prefetch tự động bị trần bởi:
     $$\text{effectivePrefetch} = \min\Big(\text{desired},\ \max\big(1,\ \lfloor \text{ConsumerPrefetchMemoryBudgetBytes} / \text{MaxMessageSizeBytes} \rfloor\big)\Big)$$
     và không bao giờ đặt AMQP `prefetchCount: 0` (unbounded).
   - **Đánh đổi & cách tinh chỉnh:** Với `MaxMessageSizeBytes` mặc định `16 MiB`, ngân sách `256 MiB` giới hạn prefetch tự động ở `16` (`256 MiB` tối đa/endpoint). Các workload payload nhỏ (ví dụ `512 B`) muốn dùng lại `PrefetchCount == null` ở mức `256`–`1024` cho quorum queue nên giảm `MaxMessageSizeBytes` sát kích thước thực tế (ví dụ `<= 256 KiB` cho phép đủ `1024`), tăng/đặt `ConsumerPrefetchMemoryBudgetBytes = null`, hoặc cấu hình tường minh `EndpointDefinition.PrefetchCount` (`1..65535`, luôn được giữ nguyên theo chỉ định của người dùng).
3. **Chẩn đoán đối soát bộ đếm `ChannelAckBatcher`:** `DrainAboveWatermarkReadyToAckLocked` ghi nhận số phần tử thực tế rút ra từ ring trước khi đặt `_aboveWatermarkReadyCount = 0`, gắn `Debug.Assert` và `LogLevel.Debug` (`EventId 4021`) nếu phát hiện sai lệch bộ đếm.
