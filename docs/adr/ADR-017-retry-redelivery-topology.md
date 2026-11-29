# ADR-017: Retry tức thì, redelivery trễ và topology retry

**Status:** Proposed (2026-11-30, Pha 6), chờ plan debate.

**Bối cảnh:** Blueprint §7 tách ba khái niệm: retry tức thì, redelivery trễ và dead-letter. RabbitMQ không được giả định có plugin delayed-message. Topology phải tất định và idempotent. Ngoài ra, args của queue chính đã bị đóng băng (ADR-016 mục 5).

**Quyết định**

1. **Retry tức thì nằm trong runtime** (`Aster.Messaging`), không nằm trong transport. Mỗi lần thử chạy trong một DI scope mới, nên inbox transaction cũng mới. Giới hạn cứng là ≤10 lần và ≤30 s mỗi delay. Mặc định là tắt (`MaxAttempts=1`).
2. **Redelivery trễ** được thực hiện qua interface tuỳ chọn `ITransportRedeliveryScheduler` (capability `DelayedRedelivery`). Runtime chỉ return để transport ACK bản gốc **sau khi** bản sao đã được broker xác nhận. Nhờ vậy, nếu crash giữa chừng thì chỉ phát sinh duplicate chứ không mất message. Hợp đồng ack dựa trên exception của Pha 3 giữ nguyên.
3. **Topology RabbitMQ:** mỗi interval có một retry queue quorum tên `<endpoint>.retry.<ms>`, với `x-message-ttl=<ms>`. Queue này dead-letter theo chế độ at-least-once về exchange direct `aster.redelivery`, và exchange này bind tới queue endpoint. Tên queue chứa giá trị ms, nên đổi interval chỉ tạo queue mới chứ không gặp lỗi 406. Không dùng per-message TTL vì có head-of-line blocking. Vì vậy redelivery qua broker không có jitter.
4. **InMemory** dùng timer của `TimeProvider`, không bền vững.
5. **Kafka v1 không hỗ trợ** redelivery trễ (ADR-019). Nếu cấu hình thì fail lúc start.
6. Số lần redelivery truyền qua header dành riêng `aster-redelivery-count`, được map vào `TransportMessage.RedeliveryCount`. `MessageId` được giữ nguyên.

**Phương án bị loại:**
- Plugin `rabbitmq_delayed_message_exchange`: blueprint cấm giả định có plugin.
- `nack(requeue)` kèm delay phía client: gây hot loop và đốt `delivery-limit`.
- Đổi args queue chính: lỗi 406 với các queue đã tồn tại.
- Per-message TTL trong một queue chung: head-of-line blocking.

**Hệ quả:** Có thêm một exchange và N queue cho mỗi endpoint bật redelivery. Retry queue cũ phải dọn thủ công. Retry tức thì chiếm giữ prefetch slot hoặc partition trong lúc chờ.

**Revision R1 (2026-11-30, sau [challenge] vòng 1)**
- B5: thêm `MaxRetryBudget` (mặc định 15 phút, dưới `consumer_timeout` 30 phút của RabbitMQ). Budget được kiểm tĩnh trên options và cưỡng chế lúc chạy cho cả `IRetryPolicy` tuỳ chỉnh. Inbox dùng EF retrying execution strategy cùng `MaxAttempts > 1` thì log Warning 3005: số lần thử thực tế bằng tích hai lớp retry.
- NIT1: OCE do stop trong lúc `ScheduleRedelivery` thì abandon, không dead-letter. NIT2: từ attempt thứ 2 deserialize lại message. NIT3: khuyến nghị cấu hình nhiều interval.
- B1: requeue và inspect DLQ publish qua default exchange với `mandatory=true`. Nếu message bị return thì không ack, nên requeue không còn phụ thuộc vào `aster.redelivery`.
