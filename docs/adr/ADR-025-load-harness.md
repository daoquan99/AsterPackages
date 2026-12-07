# ADR-025: Load harness cho broker và outbox (ngoài BenchmarkDotNet)

**Status:** Proposed (2026-12-01, Pha 10)

## Bối cảnh
- §R1.12 của Pha 6–9 hoãn benchmark broker/SQL. Hiện chưa có số liệu throughput nào cho RabbitMQ, Kafka hay outbox. Trong khi đó các tối ưu của Pha 10 (batch publish, outbox song song, batch mark) cần số đo **trước** và **sau** trên cùng một máy.
- BenchmarkDotNet không phù hợp cho I/O kéo dài nhiều giây, có độ trễ phân phối dài đuôi và cần container ngoài.

## Quyết định
1. Project `tests/Load/Aster.LoadHarness` (exe, `net10.0`, không packable, không phải test project). Hạ tầng chạy bằng Testcontainers, cùng image và tag đã pin như integration test. Container broker/DB được giới hạn **2 CPU / 2 GiB** qua tham số tạo container để giảm nhiễu; riêng container SQL Server mặc định đặt `MSSQL_MEMORY_LIMIT_MB` bằng **5/8 bộ nhớ container (`1280` MiB trên container `2 GiB`)**, cấu hình qua `--sql-memory-mb`, do mức `1536` MiB cũ sát ngưỡng cgroup `2 GiB` (lỗi `701`/`596`, xem `docs/benchmarks/report-p12.md` §6).
2. **Kịch bản có tên cố định** (§3 tech-design-p10). Mỗi lane persistence/transport thêm kịch bản của mình vào thư mục riêng `Scenarios/<Area>/`.
3. **Chỉ số:**
   - `msg/s`: tính trên N message sau warmup, từ message đầu tiên tới message cuối cùng.
   - Độ trễ p50/p90/p99/max end-to-end: timestamp `Stopwatch` lấy trong cùng process được ghi vào **body** (không dùng header `aster-*`). Phân vị được tính bằng histogram bucket log nội bộ (không thêm thư viện), sai số ≤ 1%.
   - CPU% của process client: `ΔTotalProcessorTime / (Δwall × ProcessorCount)`.
   - Allocation/message: `ΔGC.GetTotalAllocatedBytes(true) / N`, kèm số lần GC gen0/1/2.
   - **Không đo CPU của broker** (Testcontainers không cung cấp số liệu). Báo cáo ghi rõ điều này.
4. **Tính đúng là điều kiện để số liệu hợp lệ:** mọi `MessageId` phải được nhận ít nhất một lần. Thiếu message thì run bị đánh dấu `FAILED` và không công bố con số. Số bản trùng được báo cáo riêng (at-least-once).
5. Mỗi kịch bản chạy 3 lần. Báo cáo median kèm min–max. Kết quả thô (JSON) nằm ở `artifacts/load/<sha>/`, không commit. Bản tóm tắt markdown nằm ở `docs/benchmarks/load-before-<sha>.md` (W2, **trước** tối ưu) và `load-after-<sha>.md` (W4).
6. **Giới hạn ghi bắt buộc trong báo cáo:** chạy trên một laptop với Docker Desktop (VM/WSL2); client và broker chạy chung máy và chung mạng ảo; số liệu không phải capacity production; chỉ so sánh trước/sau trên cùng máy, cùng cấu hình.
7. **Tái lập (R10-16):**
   - Run "after" pin commit của harness và ghi đúng giá trị các knob đã dùng (`C`, `outbox-batch`, `batch-size`, `linger`, `compression`).
   - **Không bao giờ** tắt Ryuk.
   - Container được dispose trong `finally`, kể cả khi dừng do `--max-duration` hoặc Ctrl+C.
8. Harness không log payload và không in connection string. Thông tin xác thực chỉ lấy từ Testcontainers, không đọc biến môi trường.

## Hệ quả
- CI chỉ build harness, không chạy nó. Lệnh chạy được ghi trong `eng/scripts/load.ps1`.
- Đo "trước" được làm ở W2 trên commit gốc đã merge W1 (chưa có tối ưu). Đo "sau" được làm trong cửa sổ đo của W4, khi không lane nào đang chạy.

## Phương án bị loại
- Dùng BDN cho broker: số iteration nhỏ, không đo được phân phối độ trễ và overhead của harness lớn.
- Dùng NBomber/k6/HdrHistogram: thêm phụ thuộc chỉ để đo, trong khi histogram nội bộ đã đủ.
- Đo trên cloud: ngoài phạm vi và không tái lập được trên máy của người dùng.
