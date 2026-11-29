# ADR-022: Hot path hiệu năng và chiến lược source generator

**Status:** Proposed (2026-11-30). Dựa trên quyết định của người dùng U3/U4. Thay thế phần "source generator later" trong ADR-012.

**Quyết định**

1. **Pipeline Mediator.** Giữ nguyên delegate public `RequestHandlerDelegate<TResponse>()`. Mỗi lần gọi chỉ tạo một invocation object; delegate cho từng tầng được bind vào các method `NextK` của chính object đó. Cách này giảm cấp phát từ 2+2N xuống 1+N mà vẫn đúng khi gọi `next` nhiều lần hoặc gọi song song. **Không** dùng pooling, vì có rủi ro rò dữ liệu giữa các request.
2. **Mapping inline.** Map lồng không đệ quy được inline vào map cha, xác định bằng SCC và giới hạn bằng ngân sách node. Map đệ quy vẫn đi qua slot delegate. Ngữ nghĩa `MaxDepth` và message lỗi giữ nguyên.
3. **Generator là package riêng** (`Aster.*.SourceGenerator`): `netstandard2.0`, `IsRoslynComponent`, `Microsoft.CodeAnalysis.CSharp` 4.14.0, yêu cầu SDK từ 9.0.300 / Roslyn 4.14 trở lên. Package chỉ chứa analyzer và là `DevelopmentDependency`. `Directory.Build.targets` chỉ cho phép `netstandard2.0` khi `IsRoslynComponent=true`.
4. **Cách cắm vào runtime, không phá đường reflection:**
   - Mediator: attribute assembly trỏ tới một module được sinh ra. `RegisterServicesFromAssembly` dùng module này nếu có, nếu không thì quay về reflection. Có thể tắt bằng `UseGeneratedRegistrations=false`. Factory dispatcher có kiểu cụ thể nên không cần `MakeGenericType`. Nếu handler nằm ngoài tầm truy cập thì cả assembly chuyển sang reflection.
   - Mapping: dùng partial method khai báo bằng attribute, rồi đăng ký qua `MappingConfiguration.AddGeneratedMap`. Code sinh ra áp **đúng** bảng quy tắc của runtime. Những trường hợp không hỗ trợ (`MapFrom` dạng biểu thức, converter, `ReverseMap`) sẽ báo diagnostic để người dùng chuyển về runtime.
5. **Parity là điều kiện bắt buộc.** Với cùng fixture, đường generated phải tương đương đường runtime cả về kết quả lẫn type và message của exception. Diagnostic dùng ID `ASTER1xxx` cho Mediator và `ASTER2xxx` cho Mapping, mỗi ID có snapshot test.
6. **Không làm source generator đăng ký consumer cho Messaging.** Đăng ký chỉ dùng reflection lúc startup, nằm ngoài hot path. Messaging còn dùng `MakeGenericType` ở nhiều chỗ khác, nên một generator như vậy không mang lại AOT. Đây là known limitation.
7. **Benchmark so sánh** đặt trong project riêng `Aster.Benchmarks.Comparison`, để cô lập generator của bên thứ ba và các `NuGetAuditSuppress` cục bộ. Các package so sánh chỉ được có mặt ở đó, architecture test kiểm tra điều này.

**Phương án bị loại:**
- Đổi delegate thành dạng có tham số state: phá API đã thiết kế ở Pha 1.
- Pooling invocation: không an toàn.
- Phân tích lambda `CreateMap` ở compile time: dễ vỡ.
- Gộp generator vào package runtime: ép mọi người dùng nhận analyzer.

**Hệ quả:** Có thêm hai package và ba test project. Tính năng của generator hẹp hơn runtime. AOT chỉ đạt được với Mediator khi dùng closed behavior và mọi assembly đều có module sinh sẵn.

**Revision R1 (2026-11-30)**
- B4: `Mediator.Send/Publish` **giữ `async`** để ExecutionContext/`AsyncLocal`/`Activity.Current` không rò ra caller. Mục tiêu "1+N" chỉ áp bên trong dispatcher. AC-P1 đo bằng byte (≤184 B/op, dung sai 10%) so với baseline chụp ở W0.
- B9: thống nhất hai đường: enum alias lấy tên khai báo đầu tiên theo metadata order; so tên không phân biệt hoa thường chỉ fold ký tự ASCII (vì case-folding khác nhau giữa .NET Framework và .NET); thêm differential test sinh tự động trên toàn ma trận primitive × primitive × Nullable.
- Q3/NIT15/NIT16: tên module là SHA-256 cắt ngắn; registrar runtime sắp theo `Type.FullName` thật; mỗi bước có `WithTrackingName`; model không chứa `ISymbol`; map generated mang fingerprint và bị phát hiện khi stale; package smoke trên SDK 9.0.300 và SDK 11.
