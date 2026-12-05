# ADR-038: RabbitMQ Separate Publish/Consume Connections & Post-Recovery Ack Batching

**Status:** Accepted (2026-12-03, Phase 11)

## Bối cảnh & vấn đề

Sau ADR-035 (`ChannelAckBatcher` + nâng prefetch mặc định), thông lượng `rabbitmq.e2e` trên `1.0.0-rc.2` đạt **11,607 msg/s** (16 producer / 16 consumer concurrency / prefetch 64 / quorum queue), trong khi `rabbitmq.publish` đơn chiều đạt **36,000–38,000 msg/s**.

Phân tích đường truyền AMQP trong `RabbitMqTransport` và `RabbitMqTransportConsumer` cho thấy hai nút cổ chai kiến trúc:

1. **Dùng chung một `IConnection` cho cả publish và consume:** `RabbitMqTransport._connection` phục vụ đồng thời nhóm kênh publisher (`_publisherSlots`), nhóm kênh DLQ/redelivery (`_deadLetterSlots`), và toàn bộ kênh consumer (`RabbitMqTransportConsumer._channel`). Theo khuyến nghị chính thức của RabbitMQ:
   - Trên một kết nối TCP duy nhất, frame `basic.ack` / `basic.nack` của consumer phải xếp hàng sau các frame publish lớn/liên tục trong bộ đệm ghi socket.
   - Khi publisher kích hoạt cơ chế điều tiết băng thông phía broker (TCP backpressure / credit flow), **toàn bộ** kết nối bị chặn, làm nghẽn cả luồng `basic.deliver` và `basic.ack` của consumer dù phía consumer đủ năng lực xử lý.
2. **ADR-035 N1 — Kênh consumer sau connection recovery kẹt vĩnh viễn ở chế độ ack đơn:** Trong `1.0.0-rc.2`, khi kết nối rớt và `RabbitMQ.Client` `AutomaticRecoveryEnabled = true` tự phục hồi `AutorecoveringChannel`, `OnConnectionRecovered` bỏ qua nếu `_channel.IsOpen == true`, khiến `ChannelAckBatcher` bị giữ vĩnh viễn ở trạng thái `_permanentlyIndividualAck = true` (từ `OnChannelShutdown()`) cho hết vòng đời kết nối.

## Quyết định

1. **Tách connection consume mặc định BẬT (`RabbitMqTransport.SeparateConsumerConnection`):**
   - Thêm thuộc tính cấu hình trước `Start`: `public bool SeparateConsumerConnection { get; set; } = true;` (mặc định `true`). Đặt `false` để giữ nguyên hành vi dùng chung một connection như `1.0.0-rc.2`.
   - Khi `SeparateConsumerConnection = true`, `RabbitMqTransport` mở và phục hồi **hai kết nối độc lập** (đều bật `AutomaticRecoveryEnabled` và `TopologyRecoveryEnabled` theo `AutomaticRecovery`):
     - **Publish/Admin connection:** `ClientProvidedName = "<baseName>-publish"` — phục vụ `_publisherSlots`, `_deadLetterSlots` (bao gồm `PublishDeadLetterAsync`, `ScheduleRedelivery`, `IDeadLetterQueueAdmin`), và khai báo topology durable không tạm thời.
     - **Consumer connection:** `ClientProvidedName = "<baseName>-consume"` — phục vụ mọi `RabbitMqTransportConsumer._channel` và toàn bộ **temporary reply endpoint** (`Endpoint.Temporary = true`, do AMQP queue `exclusive: true` gắn chặt vào connection khai báo nó; tạo trên publish connection sẽ gây lỗi `405 RESOURCE_LOCKED`).
   - Khi `SeparateConsumerConnection = false`, chỉ tạo một kết nối duy nhất với `ClientProvidedName = "<baseName>"` (trong đó `<baseName>` là `ClientProvidedName` người dùng đặt hoặc `"aster-" + transportName`; không bao giờ đưa URI hoặc secret vào tên kết nối).

2. **DLQ publish từ consumer & giữ vững at-least-once:**
   - Khi consumer dead-letter (`DeadLetterAndAckAsync`) hoặc đặt lịch delayed redelivery (`ScheduleRedelivery`), thao tác ghi sang broker vẫn chạy trên kênh publish-confirms chuyên biệt (`_deadLetterSlots`) thuộc **publish connection**, tách biệt hoàn toàn khỏi kết nối consume để không gây backpressure ngược lên consumer `basic.ack`.
   - Bảo toàn **at-least-once** (không phải exactly-once): consumer chỉ gọi `BasicAckAsync` (chỉ khi thế hệ kênh còn hiệu lực) **sau khi** `PublishDeadLetterAsync` đã được broker confirm trên publish connection. Nếu `PublishDeadLetterAsync` lỗi (kể cả khi publish connection đang mất tạm thời), consumer rơi về `BasicRejectAsync(requeue: false)` trên consumer connection để broker DLX (`aster.dead-letter`) chuyển nguyên bản sang DLQ; nếu publish DLQ thành công nhưng consumer connection rớt trước khi ack, broker redeliver message gốc.

3. **Health probe & thứ tự Stop / Dispose:**
   - `ITransportHealthProbe.GetHealth()` kiểm tra trạng thái **cả hai** connection (`_connection` và, khi bật tách kết nối, `_consumerConnection`): nếu một trong hai chưa mở (hoặc đang recovery) trả về `Degraded ("transport-recovering")`; nếu `AutomaticRecovery = false` mà một trong hai mất kết nối, transport chuyển sang `Faulted` (`Unhealthy ("transport-faulted")`).
   - `Stop()` và `DisposeAsync()` giữ thứ tự đóng an toàn: ngừng nhận delivery mới (`BeginStopping()` + `CancelBrokerSubscriptionsAsync`), chờ publish đang bay (trong `Stop()`), drain các consumer handler đang chạy và flush lô ack cuối qua `ChannelAckBatcher.FlushAndDisposeAsync` trước khi đóng kênh consumer, giải phóng `_publisherSlots`/`_deadLetterSlots`, rồi mới đóng cả consumer connection và publish connection.

4. **ADR-035 N1 — Tạo `IChannel` mới và `ChannelAckBatcher` mới sau connection recovery:**
   - Khi `OnConsumerConnectionRecoverySucceededAsync` (hoặc `OnConnectionRecoverySucceededAsync` ở chế độ dùng chung) báo kết nối đã phục hồi với epoch mới lớn hơn `_attachedAtEpoch`, **mọi** consumer (`Started`, kể cả endpoint không tạm thời) kích hoạt `RecoverConsumerLoopAsync` để hủy/đóng kênh cũ (kể cả `AutorecoveringChannel` đã tự mở lại), tạo **`IChannel` mới** và **`ChannelAckBatcher` mới** (khôi phục batch `multiple: true`).
   - Hàng rào thế hệ (`ChannelAckBatcher.IsGenerationActive(deliveryGen)` và kiểm tra `ReferenceEquals(_channel, channel)` khi nhận delivery) bảo đảm mọi handler cũ hoàn tất/lỗi sau khi kênh cũ từng shutdown **tuyệt đối không** gửi `BasicAck`/`BasicNack`/`BasicReject` bằng delivery tag của kênh cũ lên kênh mới hoặc kênh vừa auto-recover; các message unacked trên kênh cũ được broker tự động redeliver sang kênh mới.

## Hệ quả & Đánh đổi

- **Số lượng kết nối TCP (`max-connections`) & `channel_max`:** Mỗi instance `RabbitMqTransport` mặc định mở `2` kết nối AMQP tới broker (`-publish` và `-consume`) thay vì `1`, làm gấp đôi số kết nối trên broker (`2 × số instance`); hãy tính lại giới hạn `max-connections` của RabbitMQ broker hoặc đặt `SeparateConsumerConnection = false` nếu bị giới hạn số kết nối. Ngoài ra, trên kết nối `-publish`, đặt `PublisherChannelCount` lớn (tới `128`) đòi hỏi `channel_max` của broker lớn hơn `PublisherChannelCount + 2` (nhóm kênh DLQ/redelivery) `+ 1` (kênh provision/admin); lúc `Start`, transport đối chiếu với `IConnection.ChannelMax` thương lượng được (nếu `> 0`) và ghi Warning `4020` nếu vượt ngưỡng.
- **Cô lập lỗi giữa hai chiều & tạm dừng consumer bền vững khi mất/nghẽn publish connection (cập nhật Phase 12):**
  - Mất hoặc nghẽn consumer connection không làm gián đoạn luồng publish.
  - Khi publish connection mất (`ConnectionShutdownAsync`) hoặc bị broker chặn theo ngưỡng RAM/đĩa (`ConnectionBlockedAsync` — `ITransportHealthProbe.GetHealth()` báo `Degraded` `"publish-connection-blocked"`, các lệnh publish/send/batch/admin fail-fast với `TransportUnavailableException`): kết nối TCP `-consume` và các **temporary reply endpoint (`Endpoint.Temporary = true`) vẫn giữ nguyên** để Request/Reply không mất response, trong khi toàn bộ **consumer bền vững (`!Endpoint.Temporary`) chủ động tạm dừng** (`basic.cancel`, đợi có giới hạn các handler đang chạy rồi đóng kênh consumer để broker requeue sạch) và tự động nối lại khi publish connection phục hồi (`RecoverySucceededAsync` / `ConnectionUnblockedAsync`). Các handler đang chạy dở bị lỗi do publish connection mất/bị chặn được giữ nguyên trạng thái unacked (requeue một lần khi đóng kênh) thay vì rơi vào `basic.reject(requeue: false)` đẩy message hợp lệ sang DLQ vì lỗi hạ tầng.
- **Độ trễ chuyển kênh sau recovery & chống requeue hai lần (Phase 12):** Kết nối phục trách consumer đặt `TopologyRecoveryFilter { ConsumerFilter = _ => false }` để `RabbitMQ.Client` không tự `basic.consume` lại trên kênh auto-recovered cũ trước khi `RabbitMqTransportConsumer` đóng kênh cũ và mở `IChannel` + `ChannelAckBatcher` mới. Nhờ đó các delivery chưa ack trên kênh cũ chỉ bị broker redeliver **một lần** (`+1` `x-delivery-count` trên quorum queue), giữ đúng ngữ nghĩa at-least-once và tránh lỗi `406 PRECONDITION_FAILED` lẫn hao hụt `delivery-limit`.

## Phụ lục cập nhật — `R11-01` (Phase 11, Nâng Prefetch mặc định trên Quorum Queue)

Sau khi bật `SeparateConsumerConnection = true`, đo đạc `rabbitmq.e2e` trên quorum queue (`concurrency = 16`, 512 B payload) xác nhận tách kết nối giúp loại bỏ tranh chấp write-buffer phía publisher nhưng prefetch mặc định cũ `64` (`max(64, concurrency * 4)`) vẫn ghìm thông lượng ở `10.7k–11.5k msg/s` (`p50 ~4.1–4.5 s`), trong khi `256` đạt `21.1k msg/s`, `512` đạt `21.3k msg/s`, và `1024` đạt `22.2k msg/s` (`25.0k` peak, `p50 197.9 ms`, `p99 495.1 ms`, broker RAM `185 MiB`). Do đó mặc định `Endpoint.PrefetchCount == null` được nâng lên `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` (`256` ở `concurrency = 1`, `1024` ở `concurrency = 16`, trần `1024`); `Endpoint.PrefetchCount` đặt tường minh vẫn giữ nguyên phạm vi `1..65535`.
