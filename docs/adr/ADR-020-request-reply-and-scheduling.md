# ADR-020: Request/reply qua broker và scheduling

**Status:** Proposed (2026-11-30, Pha 8)

**Quyết định**

1. **`IRequestClient<TReq,TResp>`** nằm trong runtime (blueprint §5.7). Mỗi transport có một reply endpoint tạm, đặt tên `aster.reply.<32hex>`. RabbitMQ dùng queue classic exclusive auto-delete. Request được correlate qua header nội bộ `aster-reply-to` / `aster-in-reply-to`, với request id là `MessageId` của request.
   - Hết timeout thì ném `RequestTimeoutException`. Timeout **không** rollback phía remote.
   - Response đến muộn bị bỏ, có đếm số lượng.
   - Không có fault response ở v1.
   - Khi gọi `Respond`, reply-to phải khớp regex `aster.reply.<32hex>`. Mục đích là chặn confused deputy.
   - Transport không có `TemporaryEndpoints` (trường hợp của Kafka) sẽ fail lúc start.
2. **Scheduling và delayed delivery đi qua outbox**, không qua transport. `OutboxPublishOptions.NotBefore` ghi giá trị vào `NextAttemptAtUtc`, và claim SQL giữ nguyên như hiện tại. Huỷ bằng `IOutboxAdmin.CancelScheduled`: xoá nguyên tử khi mọi delivery còn ở trạng thái Pending. Cơ chế này bền vững, có transaction cùng dữ liệu nghiệp vụ, độc lập với transport và không đổi schema.

**Phương án bị loại:**
- RabbitMQ direct reply-to (`amq.rabbitmq.reply-to`): bắt buộc dùng cùng channel cho publish và consume, xung đột với mô hình channel của Pha 4.
- `IMessageScheduler` trên transport: cả RabbitMQ (không plugin) lẫn Kafka đều không có delay tuỳ ý. Nếu cố mô phỏng thì có head-of-line blocking hoặc thiếu bền vững.
- Thêm trạng thái `Cancelled`: phải đổi schema và logic cleanup.

**Hệ quả:** Scheduling yêu cầu dùng outbox (EF Core). Độ chính xác của thời điểm hẹn phụ thuộc chu kỳ poll của dispatcher và độ lệch đồng hồ giữa app và DB. Request/reply không có mặt trên Kafka ở v1.
