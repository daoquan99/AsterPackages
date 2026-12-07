# Báo cáo Benchmark Phase 13 — Dapper persistence: hot path ADO.NET & giảm cấp phát

> Phạm vi: các package tuỳ chọn `Aster.Messaging.Persistence.Dapper`, `.Dapper.SqlServer`, `.Dapper.PostgreSql`.
> So sánh A/B với `1.0.0-rc.4` (`f43d684`) trên **cùng một máy, cùng phiên đo**; hai bên chạy xen kẽ.
> Số liệu là của một máy trạm đơn lẻ. Không dùng để suy ra capacity production.

## 1. Môi trường & phương pháp

- **Máy:** i7-13700H, affinity cố định P-core `0xFFF`, .NET 10.0.15, Docker Desktop (SQL Server 2022-CU20, PostgreSQL 17, RabbitMQ).
- **Các bên so sánh:**
  - rc.4 (`f43d684`): chạy từ worktree tạm.
  - Bản Phase 13 trước sửa claim (`537e464`).
  - Bản Phase 13 sau sửa claim (`75f111b`).
- **Control đầu và cuối phiên:** A4 `Baseline_StjDirect`.
  - Phiên 1: 221,1 → 226,3 ns (+2,3%).
  - Phiên chạy lại: 224,0 → 223,6 ns (không trôi).
- **Quy tắc:** mỗi bên chạy 3 lần. Chỉ coi là thay đổi thật khi khoảng min–max của hai bên **không chồng nhau**. Mọi chênh lệch ≤ ~3% (tức bằng hoặc nhỏ hơn độ trôi của control) đều coi là nhiễu.
- **Control phía host:**
  - BDN: các dòng ADO viết tay, Dapper thuần, DapperAot và EF, giống nhau ở cả hai bên.
  - LoadHarness: dòng EF Core.
- **Cấu hình SQL Server:** `--sql-memory-mb 1280` truyền tường minh cho cả hai bên.
- **Dữ liệu thô:** `artifacts/p13-dapper-confirm/` (gitignored), gồm `bdn-ab.md`, `db-ab.md`, `run-log.txt` và thư mục `rerun-75f111b/`.

## 2. Tóm tắt

| Câu hỏi | Kết luận |
|---|---|
| Hot path phía client có nhanh hơn không? | **Có, đã xác nhận.** Enqueue đơn −39…−62% thời gian và −59…−74% cấp phát. Claim/mark −46…−59%. Inbox/reschedule −64…−77%. |
| Throughput end-to-end trên DB thật có tăng không? | **Không**, nằm trong nhiễu: thời gian round trip tới DB chiếm phần lớn. |
| Cấp phát mỗi message trên DB thật? | Giảm ở mọi kịch bản: drain SQL Server −6,5%, drain PG −5,2%, inbox SQL Server −11,7%. |
| Có regression nào không? | Có một regression, phát hiện khi đo xác nhận. Đã truy nguyên nhân, sửa và đo lại (§5). |
| Enqueue theo batch 64 | Không đổi. Con số −38% trong lần đo ShortRun của lane **không** được xác nhận: phép đo "trước" của lần đó bị nhiễu. |

## 3. BDN (phía client, connection mock) — `DefaultJob` ×3 mỗi bên

| Benchmark | rc.4 | Phase 13 | Thời gian / cấp phát |
|---|---:|---:|---|
| Enqueue đơn (provider SQL Server) | 1.784 ns / 8.344 B | **677 ns / 2.176 B** | −62% / −74% |
| Enqueue đơn (provider PostgreSQL) | 983 ns / 8.960 B | **599 ns / 3.648 B** | −39% / −59% |
| Publisher end-to-end SQL Server / PG | 2.084 / 1.508 ns | **902 / 1.049 ns** | −57% / −31% thời gian; −70% / −57% cấp phát |
| Claim100 SQL Server / PG | 18,5 / 17,6 µs | **7,49 / 7,34 µs** | −59% / −58%; cấp phát −50% |
| MarkPublishedBatch100 SQL Server / PG | 8,78 / 9,90 µs | **4,77 / 5,27 µs** | −46% / −47%; cấp phát −49% / −56% |
| Inbox check, inbox insert, reschedule (SQL Server + PG) | — | — | −64…−77% thời gian; −57…−65% cấp phát |
| EnqueueBatch64 (provider Dapper) | 31,34 µs | 31,91 µs | khoảng chồng nhau → **không đổi** |
| EnqueueBatch64 (`SqlCommand` + danh sách tham số) | 21,46 µs | 21,67 µs | khoảng chồng nhau → **không đổi** |

**Ghi chú:**
- Enqueue đơn trên PG cấp phát 3.648 B thay vì khoảng 1,9 KB như bản đầu của lane. Lý do là savepoint giờ dùng **tên duy nhất cho mỗi lần gọi**. Bản đầu dùng vòng 64 tên. Khi xảy ra lỗi kép, `ROLLBACK TO` có thể nhắm vào một savepoint cũ trùng tên và âm thầm huỷ phần việc của caller.
- Tôi chọn đúng thay vì nhanh. Mức cấp phát này vẫn thấp hơn rc.4 59%.
- Các dòng control của host chênh −1,9…+4,3% và cấp phát giống hệt nhau ở cả hai bên, nên không có dấu hiệu máy bị trôi đáng kể.

## 4. DB thật — LoadHarness ×3 mỗi bên (median msg/s, min–max)

| Kịch bản (Dapper) | rc.4 msg/s | Phase 13 msg/s | Throughput | Cấp phát/msg rc.4 → Phase 13 |
|---|---|---|---|---|
| Drain outbox SQL Server (sau sửa, `75f111b`) | 3.376,7 (3.339,0–3.396,6) | 3.408,3 (3.395,2–3.420,8) | trong nhiễu | **10.978 → 10.267 B (−6,5%, khoảng không chồng)** |
| Drain outbox PostgreSQL | 6.124 (6.037–6.310) | 6.121 (6.114–6.170) | trong nhiễu | 9.938 → 9.424 B (−5,2%) |
| Inbox SQL Server, 20% trùng | 2.320 (2.303–2.390) | 2.345,6 (2.320,4–2.351,0) | trong nhiễu | 26.440 → 23.353 B (−11,7%) |

**Kết quả kiểm tra kèm theo:**
- Mọi lần chạy được tính đều có 0 message mất và 0 message trùng. Riêng inbox có đúng 20.000 bản trùng được cố ý đưa vào mỗi lần chạy.
- Control EF: throughput nằm trong nhiễu, cấp phát phẳng (≈11.970 B/msg ở SQL Server drain).

## 5. Regression phát hiện khi đo xác nhận & cách xử lý

1. **Phát hiện.** Lần đo đầu trên `537e464`: drain SQL Server với Dapper cấp phát **+7,9%** (10.960 → 11.824 B/msg, khoảng không chồng). Throughput không đổi. BDN dùng connection mock thì lại cho thấy claim giảm 50%. Như vậy phần tăng chỉ xuất hiện khi chạy với driver `Microsoft.Data.SqlClient` thật.
2. **Nguyên nhân.** Do root-cause-investigator tìm ra, đã đo trên SQL Server thật bằng code thật của cả hai commit.
   - Claim mới đọc kết quả bằng `ExecuteReaderAsync()` ở behavior mặc định, kèm `ReadAsync`.
   - Với hai cột `nvarchar(max)` (`Payload`, `Headers`), `SqlDataReader` khi đọc async không tuần tự phải đệm cả hàng. Chi phí khoảng +1 B cho mỗi byte payload, cộng thêm khoảng 1 KB mỗi hàng.
   - Dapper (rc.4) dùng `SequentialAccess` nên không gặp vấn đề này.
   - Hai giả thuyết khác đã bị bác bỏ bằng số đo: pool tham số bị miss (pool có 64 slot, chạy với concurrency 8), và padding bucket khi mark (rc.4 dùng bucket giống hệt).
3. **Cách sửa (`9e815df`).**
   - Claim dùng `CommandBehavior.SequentialAccess | SingleResult`.
   - Hàm map dòng dùng chung giờ đọc cột 0→17 theo thứ tự tăng nghiêm ngặt: `IsDBNull(i)` rồi mới `Get*(i)`, trả sentinel sớm khi gặp dòng không hợp lệ.
   - Nếu chỉ bật cờ `SequentialAccess` mà không sắp lại thứ tự đọc, mọi lần claim sẽ ném `InvalidOperationException`.
   - Có test chặn: một reader giả ném lỗi khi đọc lùi, IT với payload 64 KB vắt qua nhiều packet TDS, và IT chặn mức cấp phát. Review đã cố tình phá theo cả 3 kiểu (đảo thứ tự cột, giữ mapper cũ, bỏ `SequentialAccess`) và test đều bắt được.
4. **Đo lại (micro, SQL Server thật, claim 100 + mark 100, B/msg):**

| Cấu hình | rc.4 | `537e464` | `9e815df` |
|---|---:|---:|---:|
| Payload ~500 ký tự, headers `{}` | 3.939 | 4.815 | **3.249** |
| Payload 2.000 ký tự + 5 header | 10.756 | 15.606 | **10.065** |

   Ở `537e464`, phần cấp phát thừa tăng theo kích thước payload. Bản sửa loại bỏ hoàn toàn phần này. PostgreSQL dùng chung hàm map và không bị ảnh hưởng (chênh ≤ 13 B/msg).

## 6. Kết luận & giới hạn

- Tối ưu Phase 13 **giảm chi phí CPU và cấp phát phía client** trên mọi hot path, nhưng **không tăng throughput end-to-end** trong các kịch bản đã đo. Nút cổ chai là DB, đúng như dự đoán trước khi làm.
- Lợi ích thực tế chủ yếu là giảm áp lực GC và CPU ở phía ứng dụng khi tải cao.
- **Chưa đo:**
  - Throughput enqueue Dapper trên DB thật (harness chỉ có kịch bản enqueue cho EF), nên enqueue chỉ có số liệu BDN.
  - Chế độ PG Multiplexing.
  - Connection bọc ngoài như MiniProfiler hoặc OTel wrapper; các đường này chỉ được kiểm bằng unit test.
- **Môi trường:** lỗi SQL 701 xuất hiện một lần ở phía **rc.4** với 1280 MB, chạy lại thì pass. Điều này củng cố kết luận ở Phase 12 rằng biên bộ nhớ của container 2 GiB còn mỏng, không phải lỗi code.
- **Backlog:**
  - Gọi `GetString` đồng bộ trên cột PLP khi dùng `SequentialAccess` sẽ chặn I/O, giống rc.4. Cần đo thử `GetFieldValueAsync<string>`.
  - Dùng `NpgsqlBatch` để lấy lại khoảng 1,6 KB ở enqueue đơn trên PG.
  - Nới biên của IT chặn cấp phát (hiện chỉ dư 10–23%) khi nâng cấp SqlClient.
