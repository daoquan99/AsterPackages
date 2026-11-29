# ADR-018: Vị trí đặt instrumentation và health checks

**Status:** Proposed (2026-11-30, Pha 6)

**Quyết định**

1. **Instrumentation đặt trong core và chỉ dùng BCL.** `ActivitySource` và `Meter` có tên `Aster.Messaging` (runtime cùng transport) và `Aster.Messaging.Persistence` (outbox/inbox). Hai kiểu này có sẵn trong `System.Diagnostics` từ net8, nên core không phải thêm dependency nào. Không có listener thì chi phí gần như bằng 0.
2. **`Aster.Messaging.OpenTelemetry`** chỉ phụ thuộc `OpenTelemetry.Api` (1.20.1), không phụ thuộc SDK. Package chỉ chứa `AddAsterMessagingInstrumentation()` cho `TracerProviderBuilder` và `MeterProviderBuilder`.
3. **Semantic convention theo OTel messaging (≥1.27).** Span được phép mang các attribute định danh như `messaging.message.id`. Metric chỉ được dùng tag thuộc một allow-list có giới hạn, lấy từ topology hoặc registry. Payload, header của user, `TenantId` và giá trị `PartitionKey` không bao giờ được ghi.
4. **Health checks đặt trong package mới `Aster.Messaging.HealthChecks`.** Package này phụ thuộc `Microsoft.Extensions.Diagnostics.HealthChecks`, theo cùng version với M.E.

**Lý do cho mục 4:** Extension method `IHealthChecksBuilder` nằm trong package đầy đủ, không có trong `.Abstractions`. Nếu chỉ phụ thuộc abstractions thì người dùng phải tự viết phần đăng ký. Còn nếu đưa package đầy đủ vào runtime thì mọi người dùng đều bị kéo theo dependency này, vi phạm blueprint §0 ("chỉ pull những gì cần"). Trạng thái cần cho health được lấy qua `ITransportHealthProbe`, `IMessageBusState.GetTransportHealth` và `IOutboxAdmin.GetStatistics`, tức là đều qua abstraction không có dependency.

**Phương án bị loại:**
- Runtime tham chiếu `HealthChecks.Abstractions`: vẫn phải có package thứ hai để đăng ký, nên không lợi gì.
- Core tham chiếu `OpenTelemetry`: bị khoá vào vendor và nặng hơn.
- Một ActivitySource riêng cho mỗi transport: tên span khó dự đoán.

**Hệ quả:** Có thêm hai package nhỏ. Gauge outbox chỉ phản ánh snapshot, độ trễ mặc định 30 s.

**Revision R1 (2026-11-30)**
- B7: giá trị tag metric (không chỉ key) phải thuộc một tập hữu hạn. Reply endpoint dùng hằng `aster.reply`, contract lạ dùng `_unknown`, send tới đích ngoài topology dùng `_other`, `error.type` ngoài tập cho phép dùng `_OTHER`. Có meta-test bắn contract giả mạo ngẫu nhiên để kiểm.
- NIT9: không đọc hay ghi baggage. `tracestate` dài quá 512 ký tự thì bỏ. Ràng buộc cardinality chỉ áp cho metric, không áp cho span.
- NIT6: health check outbox ưu tiên snapshot của dispatcher. Truy vấn trực tiếp chỉ được seek index, không scan, và check này chỉ dùng cho readiness.
