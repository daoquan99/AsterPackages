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
   - Mỗi kênh consumer gắn một `ChannelAckBatcher` dùng ring buffer (không cấp phát mỗi message) theo dõi trạng thái từng `DeliveryTag` trên kênh (`Empty` / `ReadyToAck` / `SettledNonAck` / `LeftUnacked`).
   - Chỉ đẩy watermark liên tục qua các tag đã hoàn tất (`ReadyToAck`) hoặc đã xử lý xong non-ack trên kênh (`SettledNonAck` sau khi `BasicNack`/`BasicReject`/DLQ `BasicAck` hoàn tất thành công). **Không bao giờ** ack vượt qua tag đang chạy dở (`Empty`), tag chưa nack/DLQ xong, hoặc tag bị bỏ dở (`LeftUnacked`, vd. lỗi `AfterHandlerBeforeAck` hoặc abandoned khi `Stop`).
   - Khi một tag rơi vào trạng thái `LeftUnacked`, cờ barrier `_hasUnackableGap` chặn mọi `multiple: true` vượt qua `_poisonedMinTag`; mọi tag cao hơn hoàn tất được ack riêng lẻ với `multiple: false`.
   - Một tác vụ flush nền duy nhất gửi `BasicAckAsync(tag, multiple: true)` khi đủ ngưỡng hiệu dụng hoặc hết `ConsumerAckFlushInterval` (khi idle không chạy timer nền), vẫn tuần tự qua `_channelOpGate` để không va chạm với `BasicNack`/`BasicReject`/`BasicCancel`.
   - `Stop()` và `DisposeAsync()` đợi handler in-flight drain xong rồi gọi `FlushAndDisposeAsync(ChannelCloseTimeout)` để flush lô ack cuối cùng **trước khi** đóng kênh. Khi `ChannelShutdownAsync` bất ngờ xảy ra giữa lô, `OnChannelShutdown()` huỷ các lô chưa flush (broker redeliver đầy đủ theo at-least-once) và bật resync ack đơn (`multiple: false`) cho đến khi `_inFlightInGen == 0` rồi mới khôi phục batch ack.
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
- **Độ trễ ack ở tải thấp:** khi lưu lượng thấp hơn `effectiveBatchSize`, một message có thể chờ tối đa `ConsumerAckFlushInterval` (mặc định `5 ms`) trước khi broker nhận `basic.ack`, hoặc được flush ngay khi `Stop()`/`DisposeAsync()`. Người dùng cần ack tức thì có thể đặt `ConsumerAckBatchSize = 1`.
- **Bộ nhớ:** ring buffer mỗi kênh cấp phát 1 lần theo `prefetch * 2` (tối thiểu 256 phần tử, mặc định ~256 byte + mảng ref 256 phần tử), không cấp phát theo từng message.
