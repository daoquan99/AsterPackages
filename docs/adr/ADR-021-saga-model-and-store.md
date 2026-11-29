# ADR-021: Mô hình saga và store

**Status:** Proposed (2026-11-30, Pha 8)

**Quyết định**

1. **API state machine tối thiểu.** Saga được cấu hình qua `AddSaga<TSaga,TData>(cfg => cfg.Event<M>(m => id).StartsSaga()/InStates(...))`. Handler là `ISagaHandler<TData,M>`, resolve từ DI scope cho mỗi message. Cấu hình chỉ là metadata và không phụ thuộc instance. Trạng thái là chuỗi, có hai giá trị dành riêng `initial` và `completed`. Sự kiện không mong đợi mặc định là `Fault` (đi dead-letter), có thể đổi sang `Ignore`.
2. **Saga là một consumer endpoint.** Nó chạy qua middleware, inbox, retry và dead-letter như mọi consumer khác.
3. **Port `ISagaStore` đặt trong runtime.** Có hai implementation:
   - Store InMemory, dùng cho test.
   - Store EF Core (`AddAsterSagaStore<TDbContext>`), dùng bảng chung `messaging.SagaStates` với PK `(SagaName, CorrelationId)`, cột `Data` là JSON và cột `Version` kiểu `rowversion` làm optimistic concurrency. Store EF dùng `DbContext` của module, nên trạng thái saga, inbox và outbox nằm trong **cùng một transaction**. Start validation buộc inbox và store phải dùng cùng `DbContext`.
4. **Xung đột đồng thời** (rowversion lệch, hoặc trùng PK khi hai message cùng start) ném `SagaConcurrencyException`. Exception này được phân loại Transient, nên được retry tức thì và mỗi lần retry load lại trạng thái.
5. **Instance đã completed được giữ lại** để chặn event đến muộn khởi tạo lại saga. Việc xoá do cleanup đảm nhận theo `CompletedSagaRetention`, tính năng này tắt mặc định.
6. Migration `AddSagaStates` thuộc `AsterMessagingSchemaDbContext`.

**Phương án bị loại:**
- Mỗi saga một bảng riêng: cần sinh migration cho từng saga.
- Pessimistic lock: giữ khoá lâu và có nguy cơ deadlock.
- Saga dạng package riêng: chỉ thêm một package cho vài type.
- Định nghĩa saga bằng lớp cơ sở có `Configure` virtual: dễ capture nhầm instance DI.

**Hệ quả:** Dữ liệu saga lưu dưới dạng JSON, giới hạn 1 MiB. Endpoint saga nên đặt `Retry.MaxAttempts ≥ 3`; nếu không, startup ghi warning. Chưa có timeout tích hợp; muốn hẹn giờ thì dùng `NotBefore`.

**Revision R1 (2026-11-30)**
- B8: thêm cột `TenantId` (nullable), ghi lúc tạo instance. Khi load, `TenantId` của instance khác của envelope thì ném `MessageRejectedException`. Đây là kiểm tra nhất quán metadata, **không phải authorization**. PK giữ nguyên.
- NIT13/Q2.5: endpoint saga mặc định `MaxAttempts ≥ 5`. Saga EF không có inbox thì log Warning 3404. `UpdatedAtUtc` luôn được đặt. Thêm seam barrier sau Load để test xung đột một cách tất định.
