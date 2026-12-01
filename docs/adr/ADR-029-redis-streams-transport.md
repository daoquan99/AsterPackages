# ADR-029: `Aster.Messaging.Transport.Redis` (Redis Streams)

**Status:** Proposed (2026-12-01, Pha 10)

## Bối cảnh
Người dùng đã vận hành Redis muốn có một transport nhẹ. Redis Streams có consumer group, cơ chế ACK (`XACK`), danh sách pending (PEL) và claim lại (`XAUTOCLAIM`). Nhưng Redis Streams **không** có độ trễ giao (delayed delivery) native, không có DLQ native, và `StackExchange.Redis` không hỗ trợ lệnh chặn (`XREADGROUP BLOCK`) trên multiplexer.

## Quyết định
1. **Package** `Aster.Messaging.Transport.Redis` (net8/10/11) dùng `StackExchange.Redis` **3.4.35**. Public surface không lộ kiểu nào của `StackExchange.Redis`. Phiên bản Redis tối thiểu là 6.2 (cần `XAUTOCLAIM` và `XTRIM MINID`); integration test chạy trên 7.4.
2. **Topology (key tất định, có hash tag để từng key nằm trọn trong một slot):**
   - Publish: một stream cho mỗi contract, `"{p}:{c:<type>/v<n>}"`. Mỗi endpoint đăng ký contract đó là **một consumer group** trên stream này. Một lệnh `XADD` là đủ để fan-out.
   - Send: stream của endpoint `"{p}:{e:<endpoint>}"`, với group cùng tên endpoint.
   - DLQ: `"{p}:{e:<endpoint>}:dlq"`.
   - `Provision` chạy `XGROUP CREATE … $ MKSTREAM` (idempotent, bỏ qua `BUSYGROUP`). Endpoint chỉ nhận message xuất hiện **sau** khi được provision, giống ngữ nghĩa binding của RabbitMQ.
3. **Consume:**
   - Mỗi (endpoint, stream) có một vòng đọc `XREADGROUP … COUNT prefetch >` **không chặn**, với backoff thích ứng từ 1 ms tới `MaxPollInterval` (mặc định 100 ms). Đánh đổi là độ trễ khi hệ thống rảnh có thể lên tới `MaxPollInterval`.
   - ACK bằng `XACK` sau khi handler thành công.
   - Khi stop/abandon thì **không ACK**: message nằm lại trong PEL.
4. **Giao lại:**
   - Định kỳ chạy `XAUTOCLAIM min-idle = ClaimIdleTime`.
   - Heartbeat (R10-4): mỗi `HeartbeatGranularity = ClaimIdleTime/3`, transport chạy `XCLAIM <s> <g> <me> 0 <id…> JUSTID` theo lô (≤ 100 id mỗi lệnh). Heartbeat phủ **mọi id mình sở hữu mà chưa ACK**, gồm cả id còn trong buffer prefetch lẫn id đang xử lý, và vẫn chạy trong lúc retry ghi DLQ bị chặn.
     - Lưu ý: vì min-idle là 0, heartbeat có thể giành lại một id vừa bị consumer khác `XAUTOCLAIM`. Rủi ro này được chấp nhận vì nó chỉ gây trùng lặp.
   - `DeliveryCount` lấy từ `XPENDING`. Nếu vượt `MaxDeliveryCount` thì message đi dead-letter với reason `delivery-limit`. Đây là cơ chế chặn crash-loop, tương tự `delivery-limit` của quorum queue.
5. **Dead-letter:** `XADD` vào DLQ trước, rồi mới `XACK` bản gốc. Nếu crash ở giữa thì DLQ có bản trùng, nhưng không mất message. DLQ chỉ chứa reason và exception type, không bao giờ chứa exception message.
   - `IDeadLetterQueueAdmin` có hai thao tác. `Inspect` dùng `XRANGE` và không trả body. `Requeue` chạy `XADD` vào stream endpoint rồi `XDEL` khỏi DLQ; crash ở giữa sẽ gây trùng.
6. **Trim an toàn:**
   - Mỗi `TrimInterval`, transport tính `MINID` an toàn cho từng stream, là giá trị nhỏ nhất qua các group của: entry pending cũ nhất (từ tóm tắt `XPENDING`), hoặc `last-delivered-id` nếu group không có pending. Sau đó chạy `XTRIM MINID ~`.
   - Thao tác này idempotent và replica nào chạy cũng được. Stream không có group thì bị trim hết, tương đương publish khi chưa có binding.
   - DLQ chỉ bị trim khi `DeadLetterMaxLength` được đặt; mặc định là không trim.
   - Consumer rảnh lâu hơn 1 giờ và không có pending sẽ bị xoá. Việc kiểm pending và `XGROUP DELCONSUMER` được làm **nguyên tử trong một Lua script** chỉ chạm một key (R10-3).
   - Group bị bỏ rơi (orphan) sẽ chặn trim, nên vận hành phải xoá group bằng tay (có ghi doc).
   - **Eviction (R10-5):** lúc start, đọc `INFO memory`. Nếu `maxmemory_policy ≠ noeviction` thì ghi Warning 2802 và health chuyển `Degraded`, vì eviction có thể xoá stream.
7. **Capabilities khai báo trung thực:**
   - `PublisherConfirms=true`: reply của `XADD` từ primary.
   - `Durable=true`, kèm cảnh báo về cấu hình persistence (AOF/RDB) và về replication bất đồng bộ (xem Hệ quả).
   - `Prefetch=true`, `ConcurrentConsumers=true`.
   - `Ordering=false`, `Partitioning=false`, `Transactions=false`.
   - `DelayedDelivery=false`, `DelayedRedelivery=false`.
   - `TemporaryEndpoints=false`, nên **không có request/reply**: Redis không có queue tự xoá gắn với kết nối, và nếu dùng stream tạm thì phải tự dọn rác.
   - `NativeDeadLettering=false`.
   - `MessagingSystem="redis"`.
8. **Bảo mật:**
   - Password lấy qua `PasswordProvider` một lần khi `Start`. Giá trị chỉ nằm trong config ở bộ nhớ: không log, không `ToString` (không bao giờ gọi `ConfigurationOptions.ToString()`).
   - Chuỗi endpoint không được chứa credential hay option nào (từ chối mọi `=` và `@`). Tên contract/endpoint chứa `{` hoặc `}` bị từ chối, để hash tag không bị lệch.
   - `BacklogPolicy = FailFast`: khi mất kết nối thì lệnh fail ngay thay vì xếp hàng chờ ngầm (R10-13).
   - Có credential mà không bật TLS thì phải đặt `AllowPlaintextCredentials=true`.
   - TLS bắt buộc kiểm tra chứng chỉ.
9. **Redis không được cung cấp làm store cho outbox, inbox hay saga:**
   - (a) Outbox cần commit nguyên tử cùng dữ liệu nghiệp vụ, mà dữ liệu đó nằm ở SQL/Mongo. Redis không thể tham gia transaction đó.
   - (b) Replication bất đồng bộ cộng failover có thể làm mất write đã ACK. Với inbox, điều đó làm dedupe mất bản ghi, dẫn tới xử lý trùng mà không ai biết. Với saga, nó dẫn tới lost update.
   - (c) `MULTI/EXEC` không rollback được, và chỉ dùng được trong một slot.
   - (d) Lưu trữ bị giới hạn bởi bộ nhớ, nên retention cho inbox và horizon replay không có bảo đảm.

## Hệ quả
- Contract suite chạy với whitelist skip, mỗi skip kèm test thay thế (§7.6 tech-design-p10).
- Topology đã kiểm chứng là standalone. Cluster và Sentinel **chưa test, không cam kết** (ghi Known limitation).
- `Durable` chỉ đúng khi Redis được cấu hình `appendonly yes` và `appendfsync` phù hợp. Failover có thể mất write đã ACK. Cả hai điều này đều được ghi trong doc.

## Phương án bị loại
- Mỗi endpoint một stream và publish bằng nhiều `XADD`: mất tính nguyên tử khi fan-out, và cần thêm registry binding.
- Pub/Sub: không bền và không có ACK.
- Dùng sorted set để làm delayed delivery: ngoài phạm vi; ghi vào backlog.
- `XADD … MAXLEN ~`: có thể xoá entry mà group chưa đọc, gây mất dữ liệu.
- Tuỳ chọn `ACKED` của Redis 8.2: nâng phiên bản tối thiểu lên quá cao. Có thể xem lại sau.
