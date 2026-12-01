# ADR-027: `Aster.Messaging.Persistence.PostgreSql`

**Status:** Proposed (2026-12-01, Pha 10)

## Bối cảnh
- Hiện chỉ có store SQL Server. `Persistence.EFCore` hardcode kiểu cột theo SQL Server: `nvarchar`, `uniqueidentifier`, `datetime2`, `rowversion`, `SYSUTCDATETIME()`, filter `[..]`. Vì vậy một `DbContext` Npgsql không thể gọi `ConfigureAsterOutboxEntities()`.
- `SagaStateEntity.Version` (đã ship) có kiểu `byte[]` và đang được map thành `rowversion`, giá trị do DB sinh.

## Quyết định
1. **Package mới** `Aster.Messaging.Persistence.PostgreSql` (net8/10/11):
   - ProjectReference: `Persistence.EFCore` và `Persistence.Abstractions`.
   - NuGet: `Npgsql.EntityFrameworkCore.PostgreSQL` theo TFM, gồm **8.0.11 / 10.0.4 / 11.0.0** (biến CPM `AsterNpgsqlEfVersion`).
   - Không lộ kiểu `Npgsql*` ra public; chỉ lộ kiểu EF Core, như package SQL Server.
2. **Dialect trong EFCore:** thêm `public enum AsterStoreDialect { SqlServer = 0, PostgreSql = 1 }` và overload `ConfigureAster{Outbox|Inbox|Saga}Entities(this ModelBuilder, AsterStoreDialect, string schema = "messaging", bool excludeFromMigrations = true)`.
   - Overload cũ bằng `SqlServer`. EFCore **không** tham chiếu Npgsql; dialect chỉ là bảng chuỗi kiểu cột và SQL mặc định.
   - Model ghi annotation `Aster:StoreDialect` để store đọc lại khi chạy. Thiếu annotation thì coi là `SqlServer`. Validator kiểm tra mọi `DbContext` có outbox, inbox và saga dựa trên `context.Model` lúc chạy (R10-10).
   - Test `Migration_NoPendingModelChanges` chạy trên cả 3 TFM và cả hai provider. Schema context của SQL Server phải có `HasPendingModelChanges() == false`. Snapshot có thể có thêm một dòng annotation; điều này vô hại và có ghi doc.
3. **Tên định danh:** giữ PascalCase có quote (`"messaging"."OutboxDeliveries"`) và giữ nguyên tên PK/index/constraint như SQL Server, để dùng chung model EF và classifier.
   - Kiểu cột: `uuid`, `varchar(n)`, `text`, `smallint` (Status), `integer`, `timestamptz`, `bytea`, mặc định `now()`.
   - **Bất biến:** mọi `DateTime` được ghi phải có `Kind=Utc`.
   - Tên schema/identifier tối đa **63 byte** (giới hạn của PostgreSQL); vượt thì ném `ArgumentException`.
   - Connection string của store bị ép `Include Error Detail=false`. Nếu connection string của `DbContext` người dùng không đặt như vậy, ghi Warning 3504 (R10-11).
4. **Claim:** CTE `SELECT … ORDER BY "NextAttemptAtUtc","CreatedAtUtc" LIMIT @batch FOR UPDATE SKIP LOCKED` rồi `UPDATE … RETURNING`, nối với messages ngay trong cùng câu lệnh.
   - `now()` là đồng hồ DB; `gen_random_uuid()` cần PostgreSQL ≥ 13.
   - **Hỗ trợ PostgreSQL ≥ 14**; integration test chạy trên 17.
5. **Saga concurrency: cột version do ứng dụng sinh.** Không dùng `xmin`.
   - `Version` có kiểu `bytea(16)`, khai báo `IsConcurrencyToken()`. Mỗi lần Insert/Update, store gán 16 byte ngẫu nhiên mới (`Guid.NewGuid()`).
   - Lý do: (a) property đã ship có kiểu `byte[]`, còn `xmin` là `xid`/`uint`, phải thêm converter và lệch kiểu; (b) `xmin` là cột hệ thống, không nằm trong migration hay raw SQL cleanup và không chuyển sang provider khác được; (c) token do ứng dụng sinh hoạt động giống nhau ở mọi isolation level.
   - Store SQL Server giữ `rowversion` (do DB sinh); store chọn nhánh theo annotation dialect.
6. **Migration:**
   - `AsterPostgreSqlMessagingSchemaDbContext` có lịch sử migration riêng (`"messaging"."__EFMigrationsHistory"`), với **một** migration khởi tạo `InitialPostgreSqlMessagingSchema` gồm outbox, inbox và saga.
   - Migration được sinh qua `eng/Aster.Messaging.Migrations.Design`.
   - FK deliveries → messages có `ON DELETE CASCADE`. Hai index filter là `"Status" < 2` (claim) và `"CompletedAtUtc" IS NOT NULL`.
7. **Retry khi xung đột:** mã `40P01` (deadlock) và `40001` (serialization) được retry tối đa 3 lần, backoff 50/100/200 ms ± 50%, giống §R1.11. Unique violation được nhận diện bằng `23505` cùng tên constraint.
8. **Kiểm tra cùng DB target** (fail closed, tương tự #6 của SQL Server):
   - So chuẩn hoá `Host`/`Port`/`Database` trước.
   - Nếu khác nhau thì probe cả hai connection bằng `SELECT current_database(), (SELECT oid FROM pg_database WHERE datname = current_database()), pg_postmaster_start_time()`.
   - Thông báo lỗi không chứa tên host hay tên DB.
9. Package implement đủ `IOutboxStore`, `IOutboxBatchStore` (ngay từ đầu, bằng `UPDATE … FROM unnest(@ids,@tokens)`), `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore` và `IDbUniqueViolationClassifier`.

## Hệ quả
- Một bộ conformance test dùng chung cho store được viết **mới** (`tests/Shared/Aster.Messaging.Persistence.ConformanceTests`) và chạy trên cả SQL Server lẫn PostgreSQL. Các file test Pha 3–5 đã đóng băng không bị sửa.
- So sánh chuỗi trên PostgreSQL phân biệt hoa thường, trong khi collation mặc định của SQL Server thì không. Tên transport đã được chuẩn hoá lúc enqueue nên không ảnh hưởng. `MessageId` chỉ khác nhau về hoa/thường được coi là hai message khác nhau; điều này được ghi trong doc.
- `GetStatistics` phải dùng index. Test seed 20k hàng, chạy `ANALYZE`, rồi kiểm tra `EXPLAIN (FORMAT JSON)` không có `Seq Scan` trên `OutboxDeliveries`.

## Phương án bị loại
- Dùng `xmin` (lý do ở mục 5).
- Đổi sang snake_case: phải duy trì hai model và hai bộ SQL, classifier cũng phải khác.
- Dùng advisory lock thay cho `SKIP LOCKED`: phải tự quản lý khoá và khó chia sẻ giữa nhiều replica.
- Dời toàn bộ lịch sử migration của SQL Server sang: các migration đó dành riêng cho SQL Server.
