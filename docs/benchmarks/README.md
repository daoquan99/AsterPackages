# Benchmarks — ASTER

Các báo cáo benchmark và đo tải chính thức của hệ sinh thái ASTER (trên máy trạm đơn lẻ, không suy diễn capacity production):

| Tài liệu | Phạm vi | Trạng thái |
|---|---|---|
| [Báo cáo Phase 11 (`report-p11.md`)](report-p11.md) | Load Harness P-core affinity (`rabbitmq.e2e` prefetch sweep `64..1024`, `outbox.*.enqueue-batch`, `inbox.sqlserver` `ADR-037`, `kafka.e2e`), Messaging BDN 5× (`12baef7`), A4 `Newtonsoft`, so sánh RabbitMQ thật C1/C2 vs `MassTransit`/`Wolverine`, tối ưu vi mô & Cold Start Step 5.3 | **Chính thức (`1.0.0-rc.3`)** |
| [Báo cáo Phase 10 (`report-p10.md`)](report-p10.md) | Load Harness (`RabbitMQ`, `Kafka`, `Redis`, `SQL Server`, `PostgreSQL`, `MongoDB` Outbox/Inbox), Messaging BDN (`A1`–`A4`, `B1`–`B2`, 5 lần lặp), Mediator (`ResolveOnce`, `ScopePerRequest`, `Foundatio`, `Wolverine`), Mapping (7 kịch bản, kèm `Mapster`/`Mapster.Tool`), Cold Start (14 case), Lỗi tìm ra & Còn mở | Tham chiếu (`1.0.0-rc.2`) — thay thế mục Mediator của `report-p6.md` |
| [Báo cáo Phase 6–9 (`report-p6.md`)](report-p6.md) | Baseline trước/sau `Aster.Benchmarks` (W0 → `21a2616`) và Mapping `Flat10`/`Nested` | Lịch sử (`1.0.0-rc.1`); phần `MediatorComparisonBenchmarks` đã **superseded** bởi `report-p10.md` |
| [Baseline W0 (`baseline-bbf02f4/`)](baseline-bbf02f4/README.md) | Số đo gốc BenchmarkDotNet tại commit `bbf02f4` trước tối ưu Phase 6–9 | Baseline lịch sử |
