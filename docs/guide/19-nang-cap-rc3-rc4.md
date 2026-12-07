# 19 — Hướng dẫn nâng cấp `1.0.0-rc.3` → `1.0.0-rc.4`

Tài liệu này tổng hợp các thay đổi API trước GA, cấu hình RabbitMQ mới, bộ package Dapper không phụ thuộc EF Core, định dạng khóa chính `Outbox` theo `SqlGuid` trên SQL Server, và các cập nhật telemetry / retry của `OutboxDispatcher` khi nâng cấp từ **`1.0.0-rc.3`** lên **`1.0.0-rc.4`**. *(Xem thêm bản tiếng Anh chi tiết tại [`migration-guide.md`](../site/articles/migration-guide.md).)*

> **Lưu ý về ngữ nghĩa giao nhận:** ASTER chỉ cung cấp **at-least-once** trên mọi transport (không hỗ trợ `exactly-once`). Consumer, saga và `IDeadLetterObserver` vẫn phải idempotent hoặc dùng Transactional Inbox.

---

## 1. Đồng bộ tên API trước GA (`Aster.Messaging.Persistence.SqlServer`, `Aster.Messaging.Transport.RabbitMQ`)

Để thống nhất quy ước đặt tên trước bản `1.0.0` mà vẫn giữ nguyên tương thích nguồn và nhị phân cho `1.0.0-rc.1`–`rc.3`, các thành viên cũ được giữ lại dưới dạng `[Obsolete(..., error: false)]` (`[EditorBrowsable(EditorBrowsableState.Never)]`), forward trực tiếp sang API mới và sẽ **bị xóa ở `2.0`**:

| Package | Tên cũ (`[Obsolete]`, xóa ở `2.0`) | Tên mới | Ghi chú tương thích |
|---|---|---|---|
| `Aster.Messaging.Persistence.SqlServer` | `AddAsterMessagingSchema(...)` | `AddAsterSqlServerMessagingSchema(...)` | Forward trực tiếp sang helper mới. |
| `Aster.Messaging.Persistence.SqlServer` | `AsterMessagingSchemaMigrator` | `AsterSqlServerMessagingSchemaMigrator` | `AsterMessagingSchemaDbContext` **giữ nguyên tên** để không gãy EF Core `[DbContext]` discovery & `ModelSnapshot`. |
| `Aster.Messaging.Transport.RabbitMQ` | `StartupConnectMode` (`enum`) | `RabbitMqStartupConnectMode` (`enum`) | Enum không thể alias trực tiếp; enum cũ vẫn hoạt động song song. |
| `Aster.Messaging.Transport.RabbitMQ` | `RabbitMqTransport.StartupConnectMode` | `RabbitMqTransport.ConnectMode` (`RabbitMqStartupConnectMode`) | `StartupConnectMode` forward get/set sang `ConnectMode`. **Kế hoạch `2.0`:** khi gỡ alias cũ ở `2.0`, `ConnectMode` sẽ đổi tên lại thành `StartupConnectMode` (kiểu `RabbitMqStartupConnectMode`) để đồng bộ với Kafka/Redis. |
| `Aster.Messaging.Transport.RabbitMQ` | `RabbitMqTransport.MaxMessageSizeBytes` | `RabbitMqTransport.MaxMessageBytes` | Khớp với `KafkaTransport.MaxMessageBytes` và `RedisTransport.MaxMessageBytes`. |

---

## 2. RabbitMQ Confirm Pipelining, Prefetch & An Toàn Khi Mất Kết Nối Publish (`ADR-038`, `ADR-040`)

- **Pipelining publisher trên cùng một channel (`MaxInFlightPublishesPerChannel`):** `RabbitMqTransport.MaxInFlightPublishesPerChannel` mặc định là **`128`** (phạm vi hợp lệ `1..4096`, bất biến sau `Start()`), cho phép `BasicPublishAsync` / `PublishBatch` / DLQ-admin confirm đồng thời mà không giữ lock qua RTT. Đặt `1` nếu muốn quay lại tuần tự 1 confirm/channel.
- **Công thức prefetch mặc định & ngân sách bộ nhớ opt-in (`ConsumerPrefetchMemoryBudgetBytes`):**
  - Queue durable giữ nguyên công thức mặc định của `1.0.0-rc.3`: `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` (sàn `ConcurrentMessageLimit`).
  - Queue reply tạm (`Endpoint.Temporary = true`, `exclusive`) tách công thức riêng nhỏ gọn: `Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)`.
  - `RabbitMqTransport.ConsumerPrefetchMemoryBudgetBytes` (`long?`) mặc định **`null` (tắt, opt-in)**. Khi cấu hình, nếu `EndpointDefinition.PrefetchCount == null`, transport giới hạn prefetch tự động ở `(int)Math.Clamp(budget / MaxMessageBytes, 1L, ushort.MaxValue)` (giữ sàn `ConcurrentMessageLimit`), log `EventId 4024` (`ConsumerPrefetchCappedByMemoryBudget`, `Information`, mỗi endpoint một lần/transport) và `4025` (`ConsumerEffectivePrefetch`, `Debug`).
- **Quy hoạch RAM & `ConnectionBlocked`:** `RabbitMQ.Client` 7.x buffer toàn bộ body trong dispatcher trước khi ASTER kiểm tra `MaxMessageBytes`, nên mức đệm tối đa mỗi endpoint xấp xỉ `effectivePrefetch × min(broker max_message_size, payload)`. Hãy đặt broker `max_message_size <= MaxMessageBytes`, hoặc giới hạn `PrefetchCount` / `ConsumerPrefetchMemoryBudgetBytes` (ví dụ `256L * 1024 * 1024`) để tránh OOM gây requeue cả cửa sổ prefetch (`x-delivery-count` vượt `delivery-limit` `20` trên RabbitMQ 4.x).
- **Bảo vệ khi `connection.blocked` hoặc đứt kết nối publish:** Transport theo dõi `ConnectionBlockedAsync` / `ConnectionUnblockedAsync`, báo `Degraded` (`"publish-connection-blocked"` / `"durable-consumer-paused"`), tạm dừng durable consumer (`basic.cancel` + drain + đóng channel, không đẩy message đang xử lý sang DLQ khi hạ tầng gián đoạn) rồi tự phục hồi. Ngoài ra consumer đặt `TopologyRecoveryFilter { ConsumerFilter = static _ => false }` để tránh double requeue khi recovery và settlement luôn đi qua `ChannelAckBatcher` (thêm chẩn đoán `EventId 4021` `AckBatcherCounterDrift` ở mức `Debug`).

---

## 3. Bộ Package Dapper Thuần Không EF Core (`ADR-039`)

Thêm 3 package mới đa TFM (`net8.0`, `net10.0`, `net11.0`, dùng `Dapper`, không dùng thư viện thương mại):
- `Aster.Messaging.Persistence.Dapper`
- `Aster.Messaging.Persistence.Dapper.SqlServer`
- `Aster.Messaging.Persistence.Dapper.PostgreSql`

Hỗ trợ `IDapperOutboxPublisher`, `IDapperOutboxBatchPublisher` (`SqlBulkCopy` / `COPY BINARY`), `IDapperConsumeSession` (`InsertFirst` và `CheckFirst`), `AddAsterDapperSagaStore`, `AddAsterDapperMessagingCleanup`, và `IDapperMessagingSchemaInitializer.EnsureSchemaAsync` tương thích 100% schema `messaging` của EF Core (`EventId 3701`–`3717`). Xem hướng dẫn đầy đủ tại [`18-dapper.md`](18-dapper.md).

---

## 4. Định Dạng ID Outbox Trên SQL Server & Sửa Race Cleanup

- **ID monotonic theo `SqlGuid` trên SQL Server (`SqlServerOutboxIdGenerator`):** `Aster.Messaging.Persistence.EFCore` (SQL Server) và `Aster.Messaging.Persistence.SqlServer` chuyển `OutboxMessages.Id` & `OutboxDeliveries.Id` từ UUIDv7 sang ID 128-bit RFC 9562 v8 sắp xếp tăng dần theo so sánh `uniqueidentifier` (`SqlGuid`) của SQL Server (`bytes[10..15]` Unix ms, `bytes[8..9]` variant + sub-counter 14-bit, `bytes[0..7]` version `8` + 60-bit CSPRNG); gói mới `Aster.Messaging.Persistence.Dapper.SqlServer` sử dụng các ID sắp xếp theo SQL này ngay từ bản phát hành đầu tiên. PostgreSQL (`.PostgreSql` và `.Dapper.PostgreSql`) và MongoDB giữ nguyên UUIDv7.
- **Không cần migration / backfill:** Kiểu cột vẫn là `uniqueidentifier` 16 byte; dữ liệu UUIDv7 từ `rc.1`–`rc.3` sống chung bình thường với ID mới mà không gây downtime.
- **Sửa lỗi xóa nhầm cleanup ở `READ COMMITTED`:** `SqlServerMessagingCleanupStore.DeletePublishedOlderThan` materialize `@candidates` và kiểm tra lại điều kiện `NOT EXISTS` ngay trong câu `DELETE`; vẫn khuyến nghị bật `READ_COMMITTED_SNAPSHOT` trên SQL Server.

---

## 5. `OutboxDispatcher`: Retry Có Giới Hạn, `mark_outcome_unknown` & Nhả Permit (`ADR-041`)

- **Retry lỗi transient khi ghi `MarkPublished` / `MarkPublishedBatch`:** Thử lại có giới hạn theo ngân sách lease (`CompletionTimeout = 5 s`/lần, backoff `100 ms..1 s ± 20%`), dừng ngay khi host shutdown (`shutdown_cancelled`).
- **Tag telemetry mới `outcome = "mark_outcome_unknown"` (`EventId 3066`/`3067`):** Khi `MarkPublished` hoặc `MarkPublishedBatch` retry trả về not-found sau một lần thử trước đó từng bị timeout hoặc gián đoạn, metric `aster.messaging.outbox.dispatched` ghi nhận `outcome = "mark_outcome_unknown"` (`Information`) thay vì `lease_lost` (`Warning`). Hãy cập nhật dashboard/alert để không coi nhầm trường hợp này là mất lease thường hoặc bỏ sót khi lọc `"lease_lost"`.
- **Cô lập flush lỗi deferred (`EventId 3068`, `DeferredFailureFlushFailed`):** Trong `1.0.0-rc.4`, `FlushPendingFailuresAsync` (native-batch) cô lập exception khi gọi `Reschedule`/`MarkDeadLettered` từng item, log `Warning` `EventId 3068` và để delivery hết hạn lease tự nhiên mà không trừ `AttemptCount`. *(Lưu ý: ở `1.0.0-rc.4`, lỗi completion này phát `outcome = "lease_lost"`; từ các bản hậu-`rc.4` hướng tới `1.0.0`, lỗi completion ghi DB được tách sang `outcome = "completion_failed"`, mở rộng sang `RunKeyLaneAsync` và bổ sung SQL Server `701`/`802`/`8645`/`8651`, PostgreSQL `53200` — xem [`observability.md`](../site/articles/observability.md) và [`migration-guide.md`](../site/articles/migration-guide.md).)*
- **Nhả `InFlightPermits` trước I/O DB:** `OutboxDispatcher` nhả publish permit trong khối `finally` bên trong trước khi gọi DB mark/reschedule/DLQ, tránh một transport hoặc lane SQL chậm làm treo các transport khác.

---

## 6. MongoDB `Claim` & Lưu Ý Đóng Gói / Baseline

- `MongoOutboxStore` Step 1 chỉ nhận tài liệu `_id` kiểu `binData` UUID 16 byte để tránh document lạ chặn lô claim (`EventId 3613`).
- Với gói NuGet `1.0.0-rc.4` và bước chuyển sang `1.0.0`, xem quy trình `<PackageValidationBaselineVersion>` theo từng `.csproj` tại [`docs/release/release-process.md`](../release/release-process.md) và [`09-dong-goi-va-publish.md`](09-dong-goi-va-publish.md).
