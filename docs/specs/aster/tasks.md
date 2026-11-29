# ASTER — Tasks & tiến độ (Pha 0–3)

Coordinator: Claude. Builders: agy → codex (fallback). Reviewers: codex, agy. Security: claude (`security-code-reviewer`, luôn chạy) + codex. Parallel: 3.

## Wave 0 — Foundation (Coordinator, lane `w0-shared`, trên `main`)
- [x] global.json, Directory.Build.props/.targets, Directory.Packages.props, NuGet.config, .editorconfig, .gitignore
- [x] Aster.slnx + csproj khung cho mọi project Pha 1–3 (file `.csproj`, `PublicAPI.*.txt`, `.slnx`, `Directory.Packages.props` chỉ sửa ở Wave 0 → lane Wave 1/2 **không** sửa)
- [x] LICENSE, NOTICE, README, CHANGELOG, CONTRIBUTING, CODE_OF_CONDUCT, AGENTS.md
- [x] docs/adr ADR-001..015, docs/architecture/package-dependencies.md
- [x] CI `.github/workflows/ci.yml` (matrix net8/10/11)
- [x] Architecture tests (§5) — viết trước, đỏ/xanh theo project có mặt
- [x] `dotnet build -c Release` + `dotnet test` sạch

## Wave 1 — Mediator ‖ Mapping (song song)
| Lane | Task | Được sửa | Builder |
|---|---|---|---|
| `w1-mediator` | `w1-mediator-core` | `src/Mediator/**` (trừ .csproj), `tests/Unit/Aster.Mediator.Tests/**` (trừ .csproj), `samples/Mediator.Sample/**` (trừ .csproj), `tests/Benchmarks/Aster.Benchmarks/Mediator/**`, `src/Mediator/Aster.Mediator/PublicAPI.Unshipped.txt` | agy→codex |
| `w1-mapping` | `w1-mapping-core` | `src/Mapping/**` (trừ .csproj), `tests/Unit/Aster.Mapping.Tests/**` (trừ .csproj), `samples/Mapping.Sample/**` (trừ .csproj), `tests/Benchmarks/Aster.Benchmarks/Mapping/**`, `PublicAPI.Unshipped.txt` của Mapping | agy→codex |

## Wave 2 — Messaging Core + InMemory
| Lane | Task | Được sửa | Builder |
|---|---|---|---|
| `w2-messaging` | `w2-messaging-core` | `src/Messaging/**` (trừ .csproj), `tests/Unit/Aster.Messaging.Tests/**`, `tests/Contract/**` (đều trừ .csproj), `PublicAPI.Unshipped.txt` của 4 project Messaging | agy→codex |

## Wave 3 — Release
- [ ] `dotnet pack -c Release -o artifacts`, kiểm nội dung `.nupkg`, README/CHANGELOG, delivery report

## Decision Log
(cập nhật sau mỗi vòng phản biện)
- **2026-11-29 Plan debate vòng 1.** `security-code-reviewer` báo 10 BLOCKER (P1) cộng 14 NIT, `qa-verifier` báo 4 BLOCKER cộng 9 P1.
- **[revise]** tech-design §8 chấp nhận toàn bộ BLOCKER/P1 và lập test-plan.md.
- **[ruling]** Không cần vòng 2 vì mọi đề xuất sửa đều được nhận nguyên văn. Hai điểm đã chốt:
  - Stop = drain in-flight, sau đó huỷ khi token của Stop bị huỷ.
  - Test allocation "zero reflection" bị hạ cấp thành test counter cache-hit, còn allocation do benchmark đo.
- **Phạm vi lượt này:** Pha 0–3. Pha 4–5 cần Docker (RabbitMQ/SQL Server) mà máy không có, nên hoãn và chuyển sang mục "Cần bạn quyết định".
- **[ruling] Chạy song song.** Lane `w2-messaging` chạy cùng lúc với Wave 1, tổng 3 lane bằng đúng `parallel=3`. Lý do: tập file hoàn toàn rời nhau và không có phụ thuộc code. Review và gate vẫn tách riêng theo từng wave.
- **Builder:** dùng agy (`gemini-4-neon-high`), fallback sang codex. Timeout 100 phút cho Wave 1 và 150 phút cho Wave 2.
- **Wave 0 QA.** `security-code-reviewer` báo B1 (P1): test kiến trúc pass giả, vì `GetReferencedAssemblies` bỏ qua các reference không dùng tới trong khi nuspec vẫn ghi dependency. `qa-verifier` chỉ ra lỗ hổng generic argument và allow-list hard-code. Cả hai đều đã được xác minh bằng `file:line` và được chấp nhận.
- **[revise]** Bổ sung `ProjectDependencyTests`:
  - allow-list dương cho cả `ProjectReference` và `PackageReference`;
  - kiểm tra graph bắc cầu qua `project.assets.json`;
  - tự phát hiện project trong `src`;
  - quét public surface đệ quy.
- Đã bỏ `SuppressTfmSupportBuildWarnings`, thêm ngày review NETSDK1138 vào ADR-002, và thêm `timeout-minutes`/`concurrency` cho CI.
- Kết quả: 33/33 test pass ở cả 3 TFM. Bằng chứng phủ định: chèn tạm một ProjectReference cấm thì test fail đúng chỗ, sau đó đã hoàn nguyên.
- **Rủi ro chấp nhận (P2):** chưa pin action theo SHA, chưa dùng lock file. Hai việc này ghi lại cho Pha 9 (hardening).
- **Wave 0 vòng 2:** security cho `[approved]` (0 P0/P1, chỉ còn P2 R2-1..4), QA cho `[approved]` nhưng còn 2 khe.
- **[revise]** Đã đóng luôn cả các P2:
  - đọc graph đã evaluate trong `project.assets.json` theo từng TFM (đóng lách bằng dấu `;`, `Directory.Build.targets`, import, condition);
  - graph bắc cầu chuyển sang allow-list dương theo prefix;
  - allow-list assembly dẫn xuất từ một nguồn duy nhất;
  - project nằm ngoài `src` không được packable.
- **Kết quả:** 39/39 pass ở cả net8, net10 và net11. Test phủ định: chèn reference qua `Directory.Build.targets` thì 2 test fail, sau đó đã hoàn nguyên. Wave 0 **[approved]**.
