# ADR-016: Các tinh chỉnh blueprint cho Pha 4–5

**Status:** Accepted vào 2026-11-29 theo ruling của Coordinator sau vòng plan debate, tài liệu được ghi lại vào 2026-11-30.
`Directory.Build.targets`, `Directory.Packages.props` và `tech-design-p4-p5.md` đã tham chiếu số ADR này từ trước. File này ghi lại các quyết định đó.

**Quyết định**

1. **Phiên bản theo TFM trong CPM.** EF Core mỗi major chỉ ship một TFM: net8 dùng 8.0.34, net10 dùng 10.0.15, net11 dùng 11.0.0. `Microsoft.Extensions.*` dùng 10.0.15 cho net8/net10 và 11.0.0 cho net11. `Directory.Build.targets` sẽ fail build nếu một project nhắm tới TFM mà bảng version không phủ. ADR-022 mở rộng thêm: `netstandard2.0` được phép, nhưng chỉ cho Roslyn component.
2. **Migration schema messaging** chỉ hỗ trợ schema `messaging`. Mapping entity vẫn nhận schema tùy ý. Nếu net8/EF8 không dùng chung được một bộ migration thì tách bộ migration theo TFM, dựa trên bằng chứng thực tế.
3. **Index claim** dùng filtered index `IX_OutboxDeliveries_Claim (NextAttemptAtUtc, CreatedAtUtc) INCLUDE (TransportName) WHERE Status < 2`. Đây là điểm lệch so với index tổng hợp ở blueprint §6.1, lý do là claim predicate chỉ đọc `Status IN (0,1)` và `NextAttemptAtUtc`.
4. **Cột `OutboxMessages.MessageId nvarchar(128) NOT NULL`** có unique index. Dispatcher dùng đúng chuỗi id đã enqueue. Blueprint §6.1 không có cột này.
5. **RabbitMQ:** queue endpoint luôn là quorum và durable, với bộ args cố định (`x-dead-letter-exchange=aster.dead-letter`, `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish`). Args của queue chính **không bao giờ thay đổi**. Mọi tính năng về sau, ví dụ retry ở Pha 6, phải dùng exchange/queue riêng. Đặt `Durable=false` tường minh sẽ ném `UnsupportedTransportCapabilityException`.
6. **`StartupConnectMode`** có hai giá trị `Block` (mặc định) và `Background`.

**Hệ quả:** Các điểm trên lệch so với blueprint §6.1 và §5.5. Tất cả đã có tài liệu và test đi kèm.
