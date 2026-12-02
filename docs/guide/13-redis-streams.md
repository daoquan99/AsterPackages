# Redis Streams Transport (`Aster.Messaging.Transport.Redis`)

Hướng dẫn này trình bày cách cài đặt, cấu hình và vận hành transport **Redis Streams** trong hệ sinh thái Aster Messaging (`Aster.Messaging.Transport.Redis`, sử dụng `StackExchange.Redis`).

## 1. Cài đặt và đăng ký DI

Cài đặt package adapter:

```bash
dotnet add package Aster.Messaging.Transport.Redis
```

Đăng ký transport và endpoint trong `AddAsterMessaging`:

```csharp
services.AddAsterMessaging(m =>
{
    m.AddTransport<RedisTransport>("redis", t =>
    {
        t.EndPoints("127.0.0.1:6379");
        t.KeyPrefix = "orders";
        t.MaxDeliveryCount = 10;
        t.ConfigureSecurity(sec =>
        {
            sec.User = "aster-service";
            sec.PasswordProvider = () => config["Redis:Password"];
            sec.UseTls = true;
            sec.TlsHost = "redis.internal";
        });
    });

    m.UseDefaultTransport("redis");
    m.AddConsumer<OrderCreatedConsumer>();
    m.ConfigureEndpoint<OrderCreatedConsumer>(ep =>
    {
        ep.Name = "orders-processor";
        ep.PrefetchCount = 32;
        ep.ConcurrentMessageLimit = 4;
    });
});
```

### Quy tắc chuỗi `EndPoints`

- `EndPoints(string)` chỉ chấp nhận danh sách địa chỉ dạng `host:port` hoặc `[ipv6]:port`, phân cách bởi dấu phẩy (ví dụ: `"redis-a:6379, [::1]:6380"`).
- Cấm mọi credential hoặc query option trong chuỗi endpoint (mọi ký tự `@`, `=`, `://`, `?`, `/`, `\`, `;` hoặc khoảng trắng bên trong một entry đều bị từ chối với `MessagingConfigurationException`).
- Mọi secret (`PasswordProvider`, `ClientCertificatePasswordProvider`) chỉ được đọc khi `Start`, lưu trong bộ nhớ và không bao giờ xuất hiện trong log hoặc message lỗi. Không bao giờ bật `AllowAdmin = true` trên multiplexer chính của transport.

## 2. Tuỳ chọn cấu hình và ngưỡng hợp lệ

Tất cả property trên `RedisTransport` kiểm tra ngưỡng ngay khi gán (`ArgumentException` / `ArgumentOutOfRangeException`) và khoá ghi sau khi gọi `Start` (`InvalidOperationException`):

| Tuỳ chọn | Mặc định | Ngưỡng hợp lệ | Ý nghĩa |
|---|---|---|---|
| `KeyPrefix` | `"aster"` | 1–32 ký tự `^[a-z0-9]+([.-][a-z0-9]+)*$` | Prefix dùng làm hash tag `{KeyPrefix}` cho mọi stream key |
| `Database` | `0` | `0` – `255` | Logical database Redis |
| `ClientName` | `null` | `null` hoặc 1–64 ký tự `[A-Za-z0-9._-]` | Tên client gửi lên Redis `CLIENT SETNAME` |
| `StartupConnectMode` | `Block` | `Block`, `Background` | `Block` chặn `Start` tới khi ping thành công; `Background` kết nối ở nền |
| `ConnectTimeout` | `5 s` | `1 s` – `60 s` | Timeout kết nối khởi tạo và kiểm tra eviction policy |
| `PublishTimeout` | `10 s` | `100 ms` – `5 min` | Timeout cho lệnh `Publish`, `Send`, `PublishBatch`, admin DLQ |
| `MaxPollInterval` | `100 ms` | `10 ms` – `5 s` | Trần backoff thích nghi khi stream rỗng (`1 ms` nhân đôi dần) |
| `ClaimIdleTime` | `60 s` | `5 s` – `1 h` | Thời gian idle tối thiểu trước khi `XAUTOCLAIM` thu hồi message treo |
| `ClaimInterval` | `5 s` | `1 s` – `1 h` (`<= ClaimIdleTime / 2`) | Chu kỳ quét `XAUTOCLAIM`; phải `<= ClaimIdleTime / 2` lúc `Start` |
| `MaxDeliveryCount` | `20` | `2` – `1000` | Số lần nhận tối đa trước khi đẩy vào DLQ với reason `delivery-limit` |
| `MaxMessageBytes` | `4_202_496` | `1024` – `67_108_864` | Kích thước wire tối đa (4 MiB + 8 KiB header budget); `Capabilities.MaxPayloadBytes = Max(0, MaxMessageBytes - 8192)` (mặc định `4_194_304`, khớp với `AsterMessagingBuilder.MaxMessageBodyBytes`). Redis giữ toàn bộ stream trong RAM — message lớn nên giảm giới hạn. |
| `TrimInterval` | `30 s` | `TimeSpan.Zero` hoặc `5 s` – `1 h` | Chu kỳ chạy `XTRIM MINID ~` an toàn (`Zero` để tắt) |
| `DeadLetterMaxLength` | `null` | `null` hoặc `1000` – `1_000_000_000` | Giới hạn xấp xỉ cho DLQ (`XTRIM MAXLEN ~`); mặc định không cắt DLQ |
| `HealthInterval` | `10 s` | `1 s` – `5 min` | Chu kỳ `PING` nền cập nhật `ITransportHealthProbe` |

### `RedisSecurityOptions`

- `User`: tài khoản ACL (tuỳ chọn).
- `PasswordProvider`: delegate cung cấp mật khẩu (bắt buộc không được toàn khoảng trắng nếu trả về chuỗi).
- `UseTls`: mặc định `false`. Bắt buộc bật `UseTls = true` (hoặc khai báo rõ ràng `AllowPlaintextCredentials = true`) khi sử dụng credential (`User` hoặc `PasswordProvider`).
- `TlsHost`, `CaCertificatePath`, `ClientCertificatePath`, `ClientCertificatePasswordProvider`: cấu hình xác thực TLS đầy đủ; các tuỳ chọn chứng chỉ chỉ hợp lệ khi `UseTls = true`.

## 3. Topology, Delivery, DLQ và Trim

### Key và Hash Tag

- **Publish (fan-out theo contract):** `{KeyPrefix}:{c:<MessageType>/v<SchemaVersion>}` — mỗi endpoint đăng ký contract là một consumer group `<endpointName>` tạo từ `$` (`createStream: true`). Một lệnh `XADD` đủ gửi tới tất cả endpoint đăng ký. `Publish` luôn trả `Confirmed = true`, `Routed = true` khi broker xác nhận ghi.
- **Send (gửi đích danh):** `{KeyPrefix}:{e:<endpointName>}` với group `<endpointName>`. Trước khi `XADD`, `Send` kiểm tra sự tồn tại group (cache dương 5 phút, cache âm 1 giây; lỗi tạm thời không làm nhiễm cache âm). Nếu không có group, `Send` trả `Confirmed = true, Routed = false` và không ghi stream.
- **Dead-letter stream:** `{KeyPrefix}:{e:<endpointName>}:dlq`.
- **Tên contract/endpoint:** bị từ chối bằng `MessagingConfigurationException` nếu chứa `{`, `}`, hoặc khi stream key đã format vượt quá **512 byte UTF-8**.

### Consume, Auto-Claim, Heartbeat và DLQ

1. Mỗi `(endpoint, stream)` đọc qua `XREADGROUP GROUP <ep> <consumer> COUNT <prefetch>` (không chặn với `BLOCK`, dùng backoff thích nghi `1 ms` đến `MaxPollInterval`). Giới hạn prefetch mặc định là `16` và độ song song handler mặc định là `1` (`ConcurrentMessageLimit`). Nếu gặp `NOGROUP`, consumer ghi cảnh báo EventId **2812**, chuyển health `Degraded` (`consumer-group-missing`) và tự tạo lại group theo cấu hình `Provision`.
2. **Heartbeat trên toàn bộ PEL đang giữ:** Cứ mỗi `ClaimIdleTime / 3`, transport kiểm tra `XPENDING` để chỉ giữ những ID còn nằm trong PEL của chính mình (bỏ và huỷ xử lý các ID chưa bắt đầu nếu đã bị peer chiếm), rồi thực hiện `XCLAIM <s> <g> <consumer> 0 <ids...> JUSTID` theo batch tối đa 100 ID cho **tất cả** entry đang giữ chưa `XACK` — bao gồm cả các message đã prefetch đang chờ concurrency slot và các message đang chờ retry ghi vào DLQ.
3. **Recovery và `MaxDeliveryCount`:** Mỗi `ClaimInterval`, `XAUTOCLAIM` thu hồi các entry idle lâu hơn `ClaimIdleTime`. Nếu `DeliveryCount > MaxDeliveryCount`, transport đưa entry vào đường worker với reason `delivery-limit` để ghi `:dlq` bất đồng bộ mà không chặn vòng heartbeat/claim của các endpoint khác.
4. **An toàn ghi DLQ:** Khi handler ném lỗi (`MessageRejectedException` -> `rejected`, ngoại lệ khác -> `consumer-faulted`), transport `XADD` sang `:dlq` **trước** khi `XACK` stream gốc. Nếu ghi DLQ lỗi, transport thử lại với backoff `1 s..30 s`, không `XACK`, đánh dấu health là `Degraded` (`dead-letter-blocked`), và vẫn tiếp tục gia hạn heartbeat.
5. **Admin DLQ (`IDeadLetterQueueAdmin`):** `Inspect` đọc qua `XRANGE` trả metadata (`DeadLetterMessageInfo`) mà **không** đọc/trả payload. `Requeue` chuyển entry về `{KeyPrefix}:{e:<endpoint>}` (bỏ các field `aster-dead-letter-*` và `aster-original-*`) rồi `XDEL` khỏi `:dlq`.

## 4. Cảnh báo vận hành và Giới hạn đã biết

> [!WARNING]
> **Bắt buộc cấu hình `maxmemory-policy noeviction`:** Ở `noeviction` trở xuống (ví dụ `allkeys-lru` hay `volatile-lru`), Redis có thể tự xoá stream key hoặc dữ liệu khi chạm ngưỡng `maxmemory`, gây mất tin nhắn chưa xử lý. Lúc `Start`, `RedisTransport` mở một kết nối ngắn hạn `AllowAdmin = true` để kiểm tra `INFO memory` rồi đóng ngay (multiplexer chính luôn đặt `AllowAdmin = false` và `BacklogPolicy = FailFast`). Nếu `maxmemory_policy != "noeviction"`, log cảnh báo **EventId 2802** và health chuyển `Degraded` (`eviction-policy-unsafe`). Nếu lệnh `INFO` bị tắt trên Redis managed, health báo `Degraded` (`eviction-policy-unknown`, EventId **2803**) nhưng `Start` không thất bại.

> [!NOTE]
> **Giới hạn RAM với `MaxMessageBytes`:** Redis giữ toàn bộ stream trong RAM — message lớn nên giảm giới hạn (`MaxMessageBytes` và `AsterMessagingBuilder.MaxMessageBodyBytes`) thay vì để mặc định 4 MiB nếu lưu lượng lớn hoặc dung lượng RAM hạn chế.

> [!IMPORTANT]
> **Persistence và Replication:** `Capabilities.Durable = true` chỉ đạt độ bền mong muốn khi Redis server bật AOF (`appendonly yes`) với `appendfsync everysec` hoặc `always`. Với topology primary-replica bất đồng bộ, sự cố failover vẫn có thể làm mất các bản ghi vừa được ACK trên primary trước khi nhân bản sang replica.

- **Cảnh báo nhóm consumer bị bỏ rơi (orphan group) khi Trim:** Transport tính `safeMinId` là ID nhỏ nhất giữa `LowestPendingId` (nếu có pending) hoặc `LastDeliveredId` qua mọi consumer group của stream trước khi gọi `XTRIM MINID ~`. Nếu một dịch vụ cũ ngừng hoạt động vĩnh viễn nhưng **chưa xoá consumer group** trên Redis, mốc `LastDeliveredId` của nhóm đó đứng yên và giữ lại toàn bộ entry phía sau trong RAM. Ngoài ra, stream không còn consumer group nào sẽ được kiểm tra và xoá nguyên tử trong một Lua script đơn-key (`XINFO GROUPS` rỗng mới `XTRIM MAXLEN 0`).
- **Xoá consumer rỗng an toàn:** Sau 1 giờ idle và chỉ khi `XPENDING` trống (`count = 1`), transport dọn consumer bằng một Lua script đơn-key kiểm tra nguyên tử `XPENDING` trước khi chạy `XGROUP DELCONSUMER`.
- **Rủi ro trùng lặp chấp nhận được ở Heartbeat (`XCLAIM 0`):** Khi node gặp tạm ngưng dài khiến instance khác kịp `XAUTOCLAIM`, chu kỳ heartbeat có thể gia hạn trước khi trạng thái đóng hoàn tất. Redis Streams transport đảm bảo ngữ nghĩa **at-least-once**; hãy luôn kết hợp với `Inbox` (EF Core) hoặc handler idempotent.
- **Không dùng Redis cho Outbox / Inbox / Saga:** `Aster.Messaging.Transport.Redis` chỉ là transport; Redis không hỗ trợ transaction nguyên tử cùng database nghiệp vụ (SQL Server / PostgreSQL) và không đáp ứng bảo đảm lưu trữ bền vững cho Inbox/Saga.
- **Giới hạn tính năng (`Capabilities`):** `Ordering = false`, `Partitioning = false`, `Transactions = false`, `DelayedDelivery = false`, `DelayedRedelivery = false`, `TemporaryEndpoints = false` (không hỗ trợ Request/Reply qua reply queue tạm), `NativeDeadLettering = false`. Topology đã kiểm chứng là **Redis standalone (`7.4-alpine`)**; **Redis Cluster và Redis Sentinel chưa được test và chưa cam kết hỗ trợ**.
