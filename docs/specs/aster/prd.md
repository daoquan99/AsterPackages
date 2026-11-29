# ASTER — PRD Gap Review (run 2026-11-29)

Nguồn sự thật: [`ASTER-Technical-Blueprint-v1.md`](../../../ASTER-Technical-Blueprint-v1.md). File này **không** viết lại yêu cầu; chỉ ghi phạm vi lượt giao, mâu thuẫn/lỗ hổng phát hiện và tiêu chí chấp nhận đã chốt.

## 1. Phạm vi lượt giao này

| Pha blueprint | Lượt này | Lý do |
|---|---|---|
| 0 — Repository foundation | **Có** | |
| 1 — Mediator MVP | **Có** | |
| 2 — Mapping MVP | **Có** | |
| 3 — Messaging Core + InMemory | **Có** | |
| 4 — RabbitMQ adapter | Không | Exit criteria bắt buộc chạy RabbitMQ thật; máy không có Docker |
| 5 — EF Core + SQL Server Outbox/Inbox | Không | Exit criteria bắt buộc SQL Server + crash-point integration tests; không có Docker |
| 6–9 | Không | Phụ thuộc Pha 4–5 |

Blueprint §3: "Do not create every project empty on day one" → chỉ tạo project của Pha 0–3.

## 2. Mâu thuẫn / lỗ hổng và cách xử lý

| # | Vấn đề | Xử lý (an toàn nhất) |
|---|---|---|
| G1 | §5.2 `IConsumer<in TMessage>` dùng `ConsumeContext<TMessage>` (abstract **class**, bất biến) ở vị trí input → lỗi CS1961, không compile được. | Bỏ `in`: `IConsumer<TMessage>`. Ghi ADR-015. |
| G2 | §2 sơ đồ phụ thuộc đặt `Transport.Abstractions` dưới `Aster.Messaging` (runtime) – nếu hiểu là "Transport.Abstractions → runtime" thì adapter kéo theo cả runtime, mâu thuẫn quy tắc "Core abstractions never reference a concrete transport" theo chiều ngược lại. | `Transport.Abstractions → Messaging.Abstractions`; `Messaging (runtime) → Messaging.Abstractions + Transport.Abstractions`; `Transport.InMemory → Transport.Abstractions`. Ghi ADR-015. |
| G3 | §2 có `Aster.Abstractions`, `Aster.DependencyInjection`, `Aster.Testing` nhưng chưa có nội dung nào thật sự dùng chung ≥2 sản phẩm ở Pha 0–3; blueprint cấm "dumping ground" và cấm project rỗng. | Chưa tạo 3 package này. Mediator/Mapping/Messaging.Abstractions độc lập. Tạo khi có abstraction dùng chung thật. ADR-015. |
| G4 | Pha 0 nói "no warnings treated as errors until baseline is stable". | Repo greenfield → baseline sạch ngay từ đầu → bật `TreatWarningsAsErrors=true` ngay. |
| G5 | Tên API Messaging/Mediator (`Send`, `Publish`, `Handle`, `Consume`) không có hậu tố `Async`. | Giữ đúng blueprint (blueprint là hợp đồng public). Tắt CA1849-style naming không cần; không có analyzer bắt `Async`. |
| G6 | `Guid.CreateVersion7()` không có trên net8.0. | MessageId mặc định: `#if NET9_0_OR_GREATER` dùng v7, ngược lại `Guid.NewGuid()`; định dạng `"N"`. |
| G7 | Thời gian: lib không có `IClock`. | Dùng `System.TimeProvider` (có sẵn net8+), `TryAddSingleton(TimeProvider.System)`. |
| G8 | Hành vi Mapping với null/số/enum chưa định lượng. | Chốt bảng quy tắc ở tech-design §3.4. |
| G9 | Endpoint `Durable = true` mặc định sẽ làm InMemory (không durable) fail. | `Durable`/`PrefetchCount`/`ConcurrentMessageLimit` là tuỳ chọn nullable; giá trị đặt tường minh mà transport không hỗ trợ → fail lúc start (không âm thầm làm yếu đảm bảo, §5.4). |
| G10 | `PackageLicenseExpression`: blueprint "proposed Apache-2.0", §15 "Repository license: Apache-2.0". | Dùng `Apache-2.0`. |
| G11 | Tên ASTER chưa clearance (§15). | `PackageId = Aster.*` cục bộ; **không** push NuGet. Ghi vào "Cần bạn quyết định". |
| G12 | Không có git remote → SourceLink/RepositoryUrl. | Bỏ SourceLink/RepositoryUrl tới khi có remote; vẫn `Deterministic`, `snupkg`. |

## 3. Tiêu chí chấp nhận (từ exit criteria Pha 0–3)

**Pha 0:** restore/build/test sạch trên net8.0/net10.0/net11.0; sơ đồ phụ thuộc có tài liệu; architecture tests scaffold; LICENSE/NOTICE/CONTRIBUTING/CODE_OF_CONDUCT; CI matrix.

**Pha 1 Mediator:** request/response + no-response; notifications; behaviors; scan assembly tường minh; DI built-in; sample + unit tests. Thứ tự behavior tất định (đăng ký trước = ngoài cùng); dependency scoped hoạt động; cancellation & exception lan truyền; không reflection mỗi lần `Send` sau khi cache dựng xong.

**Pha 2 Mapping:** CreateMap; convention; ForMember/Ignore; nested + collection; custom converter; validate cấu hình; delegate compile + cache. Thiếu map / cấu hình sai fail rõ ràng; test null, collection, nested, conversion; có benchmark; không claim ProjectTo.

**Pha 3 Messaging:** envelope + contract registry; consumer & publish/send; endpoint model; registry transport có tên; capability model; InMemory; scope/lifecycle consumer; transport contract tests. Core không phụ thuộc RabbitMQ/EF; InMemory pass contract suite; endpoint trùng và transport thiếu fail lúc startup.

## 4. Non-goals của lượt này
RabbitMQ, EF Core, SQL Server, Outbox/Inbox, retry/redelivery, OpenTelemetry package, source generators, broker request/reply, `IQueryable` projection, `Aster.Messaging.Testing` package, `nuget push`.
