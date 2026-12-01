# ADR-024: Bộ đối thủ benchmark và phương pháp đo (Pha 10)

**Status:** Proposed (2026-12-01, Pha 10 / `1.0.0-rc.2`)

## Bối cảnh
- `MediatorComparisonBenchmarks` (Pha 6–9) dùng `[IterationSetup]`. BenchmarkDotNet khi đó ép `InvocationCount=1, UnrollFactor=1`: mỗi iteration đo **một** lời gọi vài trăm ns bằng đồng hồ có độ phân giải ~100 ns kèm overhead của harness. Số liệu Mediator trong `docs/benchmarks/report-p6.md` vì vậy **không có giá trị so sánh** và phải bị thay thế.
- Người dùng đã duyệt mở rộng bộ đối thủ: MassTransit Mediator, Foundatio.Mediator, Wolverine (bảng riêng), Mapster runtime + Mapster.Tool; thêm kịch bản mapping thực tế và đo cold start để thể hiện lợi ích source generator.

## Quyết định
1. **Bỏ `[IterationSetup]` khỏi mọi benchmark Mediator.** Thay bằng hai kịch bản, áp dụng giống hệt cho mọi thư viện:
   - **ResolveOnce** (`MediatorResolveOnceBenchmarks`): root provider, một scope sống suốt benchmark và `ISender`/`IPublisher` (hoặc tương đương) được tạo trong `[GlobalSetup]`. Phần đo chỉ là dispatch, gồm cả việc thư viện resolve handler transient cho mỗi lần gọi. Fixture handler/behavior **không** được implement `IDisposable`/`IAsyncDisposable` (assert ở setup) để scope dài hạn không tích luỹ instance.
   - **ScopePerRequest** (`MediatorScopePerRequestBenchmarks`): mỗi invocation gồm `CreateAsyncScope()` → resolve sender → `Send`/`Publish` → dispose. Chi phí tạo scope được đo **như nhau** cho mọi thư viện.
2. **Đối thủ và phiên bản (CPM, chỉ dùng trong `tests/Benchmarks/**`):**
   | Thư viện | Phiên bản | License | Bảng |
   |---|---|---|---|
   | MediatR | 12.5.0 | Apache-2.0 | Mediator |
   | Mediator (martinothamar) | 3.0.2 | MIT | Mediator |
   | MassTransit (Mediator in-process) | **8.5.12** | Apache-2.0 | Mediator |
   | Foundatio.Mediator | 1.3.3 | OSI (xác minh từ nuspec ở spike S1/S3) | Mediator (assembly cô lập) |
   | WolverineFx | 6.67.0 | MIT | **Framework reference** (bảng riêng) |
   | AutoMapper | 14.0.0 | (giữ như Pha 6) | Mapping |
   | Riok.Mapperly | 4.3.1 | Apache-2.0 | Mapping |
   | Mapster / Mapster.Tool | 10.0.14 / 10.0.14 | MIT | Mapping |
   - **MassTransit v9 trở lên là bản thương mại và bị cấm dùng.** Architecture test khoá major version đã restore phải là `8`.
   - Wolverine là framework messaging đầy đủ (codegen runtime, host). Nó được so trong một bảng riêng tên "framework reference" và **không** được xếp hạng chung với các mediator.
3. **Cô lập theo assembly** để generator và convention của bên thứ ba không quét nhầm fixture của nhau:
   - `Aster.Benchmarks.Comparison` (exe, đã có): ASTER, MediatR, Mediator, MassTransit, AutoMapper, Mapperly, Mapster.
   - `Aster.Benchmarks.Comparison.Foundatio` (lib): Foundatio dùng interceptor tại call site và nhận handler theo convention tên `*Handler`/`*Consumer`. Lib này chứa riêng fixture Foundatio, kèm baseline ASTER generated có tên `*Processor`. Comparison exe tham chiếu lib và chạy bằng `BenchmarkSwitcher.FromAssemblies`.
   - `Aster.Benchmarks.Frameworks` (exe): Wolverine, cùng baseline ASTER generated.
   - `Aster.Benchmarks.MappingModels` (lib): model mapping dùng chung, interface `[Mapper]` của Mapster và **mã Mapster.Tool đã sinh sẵn và commit**.
   - `Aster.Benchmarks.ColdStart` (exe): harness cold start (mục 5).
4. **Mapster.Tool:** codegen lúc build cần build hai pha (build DLL → chạy tool → build lại). Cách này không ổn định với CPM và `TreatWarningsAsErrors`, nên **sinh một lần rồi commit**. Header của file sinh ra ghi phiên bản tool, lệnh, ngày và cảnh báo "do not edit". Script `eng/scripts/mapster-regen.ps1` dùng để sinh lại. Architecture test so phiên bản trong header với CPM. Parity ở `[GlobalSetup]` sẽ phát hiện mã cũ.
5. **Cold start đo theo kiểu mỗi phép đo một process** bằng harness riêng, không dùng `RunStrategy.ColdStart` của BDN, vì giai đoạn jitting của BDN có thể gọi workload trước khi đo. Process cha chạy `dotnet <ColdStart.dll> --case <id>` N lần, tuần tự. Process con đo bằng `Stopwatch` từ đầu `Main` tới khi có kết quả `Send`/`Map` đầu tiên, gồm đăng ký DI, build provider/config, resolve và lời gọi đầu tiên. Nó cũng ghi thời gian kể từ `Process.StartTime`, rồi in một dòng JSON. Process cha báo cáo median, p90 và min.
6. **Công bằng:**
   - Mọi mediator dùng `ServiceCollection` với handler/behavior `Transient`, nếu thư viện cho phép. Khác biệt cố hữu được ghi vào bảng "khác biệt ngữ nghĩa", không được che đi. Ví dụ: MassTransit luôn tạo consume scope và `ConsumeContext`; Wolverine chạy qua `IMessageBus` và cần host.
   - Behavior/filter/middleware là pass-through có counter.
   - Mapping: config/compile nằm ngoài vùng đo. Fixture **không** có cặp tên nào có thể bị flatten (ví dụ không có `CustomerName` ở đích khi nguồn có `Customer.Name`). Thư viện nào có công tắc tắt flatten thì phải tắt. Parity JSON so với bản viết tay là điều kiện bắt buộc trước khi đo.
   - Kịch bản mà thư viện không hỗ trợ bằng API/cấu hình có sẵn sẽ ghi **`n/a` kèm lý do**. Không viết converter tay để "cho chạy được". Ngoại lệ là khi converter đó chính là cách dùng được thư viện tài liệu hoá; trường hợp này phải có footnote.
7. **Quy tắc diễn giải** (kế thừa §R1.12 của Pha 6–9): chỉ được viết "nhanh hơn" khi hai khoảng `Mean ± Error` không chồng nhau.

## Hệ quả
- Phần Mediator của `report-p6.md` bị đánh dấu là **superseded**. Báo cáo mới là `docs/benchmarks/report-p10.md`.
- Thêm 4 project benchmark. Package benchmark chỉ được xuất hiện dưới `tests/Benchmarks/**`; WolverineFx chỉ được nằm trong `Frameworks` và `ColdStart`.
- Mã Mapster sinh sẵn là artefact được commit. Phải sinh lại bằng tay khi đổi model hoặc nâng phiên bản.
- Kết quả cold start phụ thuộc đĩa/AV/JIT tier. Báo cáo phải ghi rõ máy đo, và chỉ so các thư viện với nhau trên cùng một lần chạy.

## Phương án bị loại
- Giữ `[IterationSetup]` rồi tăng `InvocationCount`: BDN không cho phép kết hợp này.
- Đặt mọi đối thủ trong một assembly: convention/generator của Foundatio và discovery của Wolverine quét nhầm fixture.
- Dùng MassTransit 9.x: license thương mại.
- Chạy Mapster.Tool trong `BeforeBuild`: build hai pha, cần mạng để restore tool và không tái lập được trong CI offline.
- Dùng BDN `ColdStart`: có rủi ro bị gọi trước ở giai đoạn jitting và không chắc mỗi phép đo một process.
