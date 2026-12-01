# ADR-026: Capability throughput — batch publish, outbox song song, batch store

**Status:** Proposed (2026-12-01, Pha 10)

## Bối cảnh
- `OutboxDispatcher` publish từng delivery **tuần tự** và chờ confirm của từng cái, rồi gọi `MarkPublished` cho từng hàng. Thông lượng vì vậy bị chặn ở khoảng `1 / (RTT broker + RTT DB)`.
- Ở RabbitMQ, mỗi publisher slot giữ gate trong suốt thời gian chờ confirm, nên mỗi channel chỉ có một confirm đang chờ. Ở Kafka, `ProduceAsync` được `await` từng message, nên `linger.ms` gần như không có tác dụng gom batch.
- API đã ship ở `1.0.0-rc.1`. Quy ước sau 1.0 (§R1.14, NIT17) là **không thêm member vào interface có thể bị implement bên ngoài**; muốn mở rộng thì dùng interface mới hoặc default interface member.

## Quyết định
1. **Interface capability mới**, phát hiện bằng type test (`is`). Transport/store không implement thì dùng đường cũ:
   - `ITransportBatchPublisher` (Transport.Abstractions), được implement trên đối tượng `IMessageTransport.Publisher`. Transport phát lệnh cho mọi item **theo đúng thứ tự index** rồi chờ confirm của cả nhóm. Kết quả trả theo từng item và **tương đương với kết quả của đường đơn** cho item đó.
   - `ITransportEnvelopeBatchPublisher` (Aster.Messaging), là facade runtime cho dispatcher, kèm `SupportsNativeBatch(transport)`.
   - `IOutboxBatchStore` (Persistence.Abstractions): `MarkPublishedBatch` dùng **một câu UPDATE cho mỗi chunk ≤ 500**, kiểm tra lease token, trả về danh sách delivery bị mất lease.
   - `IBatchPublishEndpoint` (Abstractions): API batch cho người dùng không qua outbox (1..1000 message mỗi lần gọi).
2. **Mặc định giữ nguyên hành vi:** `OutboxDispatcherOptions.MaxPublishConcurrency = 1` vẫn chạy đúng đường tuần tự hiện tại (mark từng hàng). Chỉ khi giá trị > 1 thì mới bật publish song song và batch mark. Kafka: `ProducerLinger`/`ProducerBatchSizeBytes` để `null` (dùng mặc định của librdkafka) và `ProducerCompression = None`, giống hệt config hiện tại. Inbox: `DuplicateCheck = InsertFirst`.
3. **Thứ tự (nêu rõ):**
   - Hiện nay outbox **không cam kết thứ tự**. Một dispatcher publish theo thứ tự claim `(NextAttemptAtUtc, CreatedAtUtc)`, nhưng delivery lỗi bị reschedule trong khi các delivery sau vẫn đi tiếp, và nhiều replica không phối hợp với nhau.
   - Khi `MaxPublishConcurrency > 1`, **mất** thứ tự claim giữa các delivery khác `PartitionKey`, và giữa các delivery không có `PartitionKey`.
   - **Vẫn giữ** thứ tự claim trong cùng `(transport, PartitionKey)` trong phạm vi một batch, nhờ một trong hai cơ chế: "key lane" tuần tự, hoặc chunk native được phát theo thứ tự rồi các chunk của cùng transport chạy nối tiếp nhau.
   - Ai cần thứ tự thì giữ `MaxPublishConcurrency = 1` và chạy một replica dispatcher, như hiện nay.
   - **R10-1:** thứ tự chỉ được bảo đảm cho **một chuỗi thành công liên tiếp**. Khi một item trong lane bị lỗi, mọi item chưa bắt đầu của cùng key bị release mà không tính attempt. Với chunk native, item đã phát thì không thu hồi được; các item cùng key nằm ở chunk sau bị release.
4. **An toàn lease:**
   - Một item/chunk chỉ được **bắt đầu** khi `elapsed + PublishTimeout < LeaseDuration − safetyMargin`, với `safetyMargin = max(1 s, 10% × LeaseDuration)` và `elapsed` tính từ thời điểm **trước** khi gọi `Claim` (R10-8). Phần chưa bắt đầu được release mà không bị tính thêm attempt.
   - `C > 1` chỉ có hiệu lực khi store implement `IOutboxBatchStore`. Đây cũng là interface duy nhất mang nghĩa vụ "an toàn khi gọi đồng thời". Nếu store không có, ghi Warning 3063 và chạy với `C = 1` (R10-9).
   - RabbitMQ batch bị timeout: đóng hoặc reset channel **trước khi** nhả slot gate (R10-6).
   - Mark được flush khi đủ 100 item, khi không còn item nào đang bay, và luôn flush trước bước release.
   - Mark lỗi thì không reschedule, để lease hết hạn. Hệ quả có thể là trùng lặp, không bao giờ là mất message.
5. **Kafka tuning có kiểu và có biên.** Các khoá `linger.ms`, `queue.buffering.max.ms`, `batch.size`, `compression.type`, `compression.codec` được thêm vào deny-list của `ClientProperties`, để mỗi tham số chỉ có một nguồn cấu hình. Thông báo lỗi nêu tên property có kiểu thay thế, và migration-guide có đoạn code before/after (R10-14).
6. **Inbox `CheckFirst`** chạy một truy vấn tồn tại, không cần transaction, trước khi đi vào đường insert-first. Insert vẫn là nguồn quyết định cuối cùng, nên tính đúng không đổi. Mục đích là giảm chi phí exception và transaction khi bị redelivery dồn dập.

7. **Tách package `Aster.Messaging.Persistence` (R10-7, W0).** Vì rc chưa được phát hành, việc tách được làm ngay ở W0.
   - Package này không phụ thuộc provider nào. Nó chứa `OutboxDispatcher`, `OutboxDispatcherOptions` (EFCore dùng `[TypeForwardedTo]`, type giữ nguyên namespace cũ để tương thích binary), telemetry/log của dispatcher và extension mới `AsterOutboxDispatcherServiceCollectionExtensions.AddAsterOutboxDispatcher`.
   - Extension cũ trong EFCore bị **xoá**. Nếu giữ một shim cùng chữ ký thì lời gọi sẽ mơ hồ (CS0121). PublicAPI ghi `*REMOVED*`. CHANGELOG ghi "Changed" và migration-guide có mục rc.1→rc.2.
   - Mongo tham chiếu package mới chứ không tham chiếu EFCore.
   - Hai package không dùng IVT. Mỗi package tự tạo `Meter`/`ActivitySource` riêng, cùng tên `Aster.Messaging.Persistence`.

## Hệ quả
- At-least-once vẫn giữ: publish đã confirm nhưng chưa mark thì bị publish lại. DLQ/attempt của outbox không đổi. Ngữ nghĩa DLQ của transport (§R2: requeue trên quorum, phân loại lỗi produce DLQ Kafka) không bị đụng tới, vì batch chỉ áp dụng cho publish/send thường.
- Nghĩa vụ "an toàn khi gọi đồng thời" chỉ gắn với `IOutboxBatchStore` (R10-9); hợp đồng của `IOutboxStore` không đổi. Store SQL Server đã thoả điều kiện này, vì mỗi lời gọi dùng một connection riêng.
- Binary của caller rc.1 đã gọi `AddAsterOutboxDispatcher` bị vỡ; code nguồn vẫn compile như cũ (R10-7).
- CHANGELOG mục "Changed": deny-list của Kafka `ClientProperties` có thêm 5 khoá.
- Batch thật sự (gom nhiều message cho một lần chạy consumer) **không** nằm trong Pha 10. Runtime vẫn chỉ consume từng message, nên "inbox batch" được hiện thực dưới dạng `CheckFirst` (Gate 2 G2).

## Phương án bị loại
- Thêm member vào `IOutboxStore`/`ITransportPublisher`: phá implementer bên ngoài.
- Bật song song theo mặc định: thay đổi thứ tự quan sát được mà không có opt-in.
- Cho phép nhiều confirm đang chờ trên mỗi channel cho cả lời gọi đơn đồng thời (RabbitMQ): chạm vào reset channel/khai báo topology. Đây là rủi ro P1 mà lợi ích lại trùng với batch. Hoãn lại.
- Batch reschedule/dead-letter: chỉ là đường lỗi hiếm, không đáng thêm API.
