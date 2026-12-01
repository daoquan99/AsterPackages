# ADR-028: `Aster.Messaging.Persistence.MongoDb`

**Status:** Proposed (2026-12-01, Pha 10)

## Bối cảnh
Người dùng lưu dữ liệu nghiệp vụ trong MongoDB vẫn cần outbox nguyên tử, inbox chống trùng và saga store. Họ không có EF Core. Dữ liệu nghiệp vụ và outbox phải commit trong **cùng một transaction đa document**.

## Quyết định
1. **Package** `Aster.Messaging.Persistence.MongoDb` (net8/10/11) dùng `MongoDB.Driver` **3.14.1** và không dùng EF.
   - Public surface chỉ được lộ **một** kiểu của driver là `MongoDB.Driver.IClientSessionHandle`.
   - Package resolve `IMongoClient` từ DI, do người dùng đăng ký.
   - Package tham chiếu package provider-neutral `Aster.Messaging.Persistence` (ADR-026 §7, R10-7) để dùng `AddAsterOutboxDispatcher`. Architecture test **cấm** Mongo tham chiếu EFCore và `Microsoft.EntityFrameworkCore*`.
2. **Unit of work dựa trên session:**
   - `IMongoOutboxPublisher.EnqueueAsync(IClientSessionHandle session, …)` yêu cầu `session.IsInTransaction == true`, nếu không sẽ ném `InvalidOperationException`. Nó cũng yêu cầu `ReferenceEquals(session.Client, IMongoClient đã đăng ký)`, nếu không sẽ ném `ArgumentException`. Người dùng dùng `session.WithTransactionAsync(...)` của driver.
   - Inbox middleware tự mở session/transaction, rồi cấp cho consumer qua `IMongoConsumeSession` (scoped).
3. **Bắt buộc replica set hoặc sharded cluster.** Một hosted service gọi `hello` lúc khởi động. Không có `setName` và không phải `isdbgrid` thì báo lỗi `MessagingConfigurationException` (fail fast).
   - Transaction dùng `ReadConcern.Snapshot`, `WriteConcern.WMajority`, `ReadPreference.Primary`.
   - Commit được retry tối đa 3 lần khi gặp nhãn `UnknownTransactionCommitResult`.
   - `TransientTransactionError` thì ném ra ngoài để retry policy của runtime xử lý; middleware **không** tự chạy lại consumer.
4. **Mô hình dữ liệu:** dùng `BsonDocument` map tay và **cấm** đăng ký serializer/class map toàn cục (`BsonSerializer.Register*`, `BsonClassMap.Register*`). GUID được ghi với `GuidRepresentation.Standard`.
   - `<prefix>outbox`: mỗi document là một delivery, nhúng envelope (body dạng `BinData`) và có `outboxMessageId` chung cho các delivery của cùng message.
   - `<prefix>inbox`: `_id = {c, t, m}`, nên duy nhất một cách tự nhiên.
   - `<prefix>sagas`: `_id = {s, c}`, `version: long`, `data: string` (JSON, ≤ 1 MiB).
5. **Claim theo lease** (đồng hồ DB qua `$$NOW`, R10-12):
   - Bước 1: `find` tối đa `batch` id đến hạn (`$expr: {$lte: ["$nextAttemptAtUtc", "$$NOW"]}`, kết hợp `status < 2` để dùng index), sort `{nextAttemptAtUtc, createdAtUtc}`.
   - Bước 2: `updateMany({_id ∈ ids, status < 2, $expr ≤ $$NOW}, pipeline $set: lease = $$NOW + lease với **một claim token cho cả batch**, attemptCount + 1)`.
   - Bước 3: `find({leaseToken: token})`.
   - Nếu số document lấy được ít hơn số yêu cầu và danh sách ứng viên đầy thì lặp lại, tối đa 3 vòng, loại trừ các id đã thấy.
   - Mọi cập nhật thời gian khác dùng pipeline update với `$$NOW`.
   - (Không dùng `findOneAndUpdate` cho từng document vì tốn N round-trip mỗi batch.)
6. **Saga:**
   - `version` được tăng có điều kiện: `updateOne({_id, version: expected}, {$set…, $inc: {version: 1}})`. Nếu `matched = 0` thì ném `SagaConcurrencyException`. Insert trùng `_id` (lỗi 11000) cũng ném `SagaConcurrencyException`.
   - Nếu scope đang có `IMongoConsumeSession`, store dùng session đó để saga, inbox và outbox nằm trong cùng một transaction.
7. **Cleanup bằng TTL index, không cần hosted service:**
   - Outbox: index TTL trên `publishedAtUtc` với `partialFilterExpression: {status: 2}`, nên **không bao giờ** xoá Pending/Leased/DeadLettered.
   - Inbox: index TTL trên `processedAtUtc`.
   - Saga: index TTL trên `completedAtUtc`. Document chưa có trường này không bị xoá. Index chỉ được tạo khi đã cấu hình retention.
   - Lúc khởi động, nếu retention đổi thì chạy `collMod`.
   - Cảnh báo 3201 (inbox retention so với horizon redelivery/replay) được áp dụng như với EF.

8. **Inbox `CheckFirst`:** truy vấn kiểm tra dùng `ReadConcern.Majority` + `ReadPreference.Primary`, không cần session. Nhờ vậy nó không thể thấy một bản ghi chưa majority-commit rồi về sau bị rollback (R10-2).
9. **Giới hạn thời gian transaction:** `transactionLifetimeLimitSeconds` của server mặc định là 60 s. Consumer có inbox Mongo phải xong trong thời hạn đó. Doc khuyến nghị đặt `AttemptTimeout ≤ 50 s`.

## Hệ quả
- Không còn kéo theo EF Core: dispatcher đã được tách sang package provider-neutral (R10-7).
- Delivery mất lease được xác định bằng **một** công thức duy nhất: `find({_id ∈ ids, leaseToken ≠ token})`.
- TTL monitor chạy khoảng 60 giây một lần, nên việc xoá bị trễ và có thể dồn thành đợt. Retention là **ngưỡng tối thiểu**, không phải thời điểm chính xác.
- Dùng một claim token cho cả batch thì `MarkPublishedBatch` chỉ còn là một `updateMany`.
- Phương án bị loại bổ sung: dùng `hello.localTime` (tốn thêm một round-trip mà vẫn lệch theo độ trễ mạng); tham chiếu EFCore để dùng dispatcher (đã có R10-7 thay thế).
- `IOutboxAdmin.GetStatistics` dùng `countDocuments` có filter khớp index (không collection scan). Test kiểm tra bằng `explain` không có `COLLSCAN`.

## Phương án bị loại
- Viết hosted service cleanup riêng: thêm code chạy nền và thêm options trùng lặp, trong khi TTL đã làm đúng việc đó.
- Đăng ký class map toàn cục: gây hiệu ứng phụ lên serializer của ứng dụng.
- Dùng change stream để giảm độ trễ dispatch: cần replica set (đã có) nhưng làm tăng độ phức tạp. Hoãn lại.
- Hỗ trợ standalone không transaction: mất tính nguyên tử, nên bị cấm.
