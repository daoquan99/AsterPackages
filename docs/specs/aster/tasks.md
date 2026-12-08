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
- **Scaffolding Pha 4–5 (67e1a8f):** security [approved] (0 P0/P1), QA [approved] (63/63, version per-TFM đúng, 0 vulnerable). P2 đã xử lý ngay: guard TFM lạ (`Directory.Build.targets`), thu hẹp IVT theo §6.5, cấm tạo/bóc `SimulatedCrashException` trong src, EF ids tường minh + bỏ prefix chết, SqlClient không được expose, Aster refs cấp assembly dùng allow-list trực tiếp. Còn mở (C1–C4): kiểm lại khi adapter có code thật (Pha 3 QA), mixed M.E 8/10 trên net8.
- **Mapping:** fix1 → security vòng 2 [approved] (0 P0/P1). fix2 cho 2 NIT (`[Flags]`→string hồi quy, enum default ctor param) đang chạy.
- **Mediator:** polish P2 merged (43 test); codex review polish đang chạy.
- **Messaging:** 3 P1 xác nhận chéo (shutdown deadlock A→B, drain backlog sau Stop, race startup) + 9 P2 → fix1 đang chạy. [ruling] R1: §8.3 thắng test-plan (bỏ message chưa bắt đầu khi Stop); R2: contextual publish được phép khi Stopping cho in-flight handler.
- **Git identity:** máy không còn `user.email` toàn cục; merge cục bộ dùng `-c user.name/user.email` theo identity đã có trong lịch sử repo; worker dùng fallback `dotnet-factory@localhost`. Không sửa cấu hình git của người dùng.
- **Messaging vòng phản biện 2 (đã chạm trần 2 vòng):** Claude security nêu B1 (R2 không có hiệu lực trên InMemory, test dùng publisher giả) và B2 (startup gate tự ACK). Codex nêu B2, dispose tuần tự gây deadlock, Stop chen giữa lúc Start làm rò tài nguyên, và test race phụ thuộc lịch thread.
  - **[ruling]** Ghi vào queue đang dừng thì "chấp nhận rồi bỏ" (nhất quán R1).
  - **[ruling]** Gate bị huỷ thì ném OCE; rollback dùng token đã huỷ để đi nhánh abandon.
  - **[ruling]** Dispose chạy 2 pha, chờ tối đa 30s.
  - **[ruling]** Stop phải chờ Start đang dở xong rồi mới chạy.
  - Đây là vòng sửa 2/3, chạy trong lane w4 (sau runtime additions) để tránh conflict trên `MessagingRuntime.cs`.
- **Quota (19:34):** codex `gpt-6.1-sol` hết usage limit, reset lúc 20:49. Đã báo người dùng. Fallback cho review lane RabbitMQ: agent Claude `qa-verifier` (sonnet) thay codex review; Claude `security-code-reviewer` (opus) thay codex security. Không dùng agy vì agy đã build lane này (luật không tự review).
- **RabbitMQ merge:** trên integration có 1 FAIL/TFM ở `Stop_QueuedNotStarted_Discarded`, test thuộc contract suite mới. Adapter vẫn xử lý các message đã prefetch dù Stop đã được gọi. Lỗi nằm ở transport, contract đúng. Hướng sửa: basic.cancel trước, rồi Nack(requeue) các message đã prefetch nhưng chưa xử lý.
- **Messaging [approved]**, sau vòng sửa 2/3. Claude security (opus) đã kiểm vòng 3: 0 P0/P1, B1 và B2 đóng. Số test: unit 146/147/147, contract 40 ×3 TFM.
  - Còn mở: chờ codex xác minh lại 2 P1 do chính codex phát hiện (dispose 2 pha; Stop chen giữa lúc Start). Việc này đợi codex có lại quota sau 20:49.
  - P2 dồn sang tài liệu Release: worker bị bỏ sau 30s; với InMemory, "Confirmed ≠ processed"; `AddAsterConsumeMiddleware` dùng TryAddScoped.
- **Wave 1 hoàn tất:** Mediator [approved] với 47 test, Mapping [approved] với 138 test.
- **Quota (≈20:50).** Người dùng báo đã login lại agy và codex có quota trở lại. Ngay sau đó agy hết quota (429 RESOURCE_EXHAUSTED, log không có giờ reset) khi đang chạy giữa task `w4-persistence-core`.
  - Phần đang làm dở đã được commit vào `f6bfca9` (37 file). Đã báo người dùng.
  - Chuyển sang codex với task `w4-persistence-core2`, làm tiếp từ commit dở chứ không làm lại từ đầu.
  - Theo luật không tự review, phần Pha 5 do codex build sẽ được review bởi agent Claude (agy đang hết quota).
- **Quota (≈21:00):** codex hết usage limit lần 2, reset 01:55 ngày 30/11; task `w4-persistence-core2` dừng mà chưa thay đổi gì. agy cũng đang hết quota. Đã báo người dùng.
  - Builder chuyển sang agent Claude `backend-engineer` cho 3 lane: RabbitMQ fix2, Messaging fix3 và Pha 5 (`w4-persistence-core3`, làm tiếp từ `f6bfca9`).
  - Reviewer khi cả hai CLI đều hết quota: Claude `security-code-reviewer` (opus) và `qa-verifier` (sonnet).
- **Codex review RabbitMQ fix1:** #1 và #4 bị **rejected** vì base cũ. Lane chưa merge Messaging fix2, trong khi integration đã sửa xong ở `MessagingRuntime.cs:956` (throw) và `:578-617` (dispose 2 pha). #2 (timestamp poison) và #3 (oversized làm mất payload) được **xác nhận**.
  - [ruling] cho #3: oversized thì `BasicReject(requeue:false)` sang DLX, giữ nguyên payload.
- **Codex xác minh Messaging fix2:** phát hiện P1 mới, rollback bỏ sót consumer có `Start()` lỗi sau khi đã nhận message (`MessagingRuntime.cs:320-321`). Đã xác nhận, đưa vào vòng sửa 3/3 `w5-msg-fix3`.
- **Integration sau RabbitMQ fix1:** toàn bộ xanh. RabbitMQ 79/0/2, Messaging 146/147/147, contract 40, arch 65.
- **Pha 5 review.** Claude security (opus) báo 0 P0, 1 P1 (thiếu fail-fast khi transport tắt PublisherConfirms; sửa cần API runtime nên nằm ngoài lane), 9 P2. QA (sonnet) không có BLOCKER, còn 3 P2 test yếu và chưa có test sample.
  - **[ruling]** Merge lane w4 vào integration (SQL 53/54/54, toàn bộ xanh).
  - Mở lane `w6-finish` trên agy để làm: P1 qua `IMessageBusState.GetTransportCapabilities`, P2 shutdown/phân loại lỗi bằng `TransportUnavailableException`/test thiếu/thứ tự claim/index cleanup, polish Dispose không ném lỗi (guideline .NET), và sample ModularMonolith.
  - **Release bị chặn đến khi P1 đóng.**
- **RabbitMQ:** người dùng dừng agent Claude fix2 và chọn làm tiếp. Agent đã dừng không resume được. Người dùng cho phép mở agent mới, sau đó báo agy còn quota nên chuyển sang agy (`w3-rabbitmq-fix2`), làm tiếp trên ~493 dòng còn dở và thêm P1 "Stop sau khi Start lỗi".
- **Quota (00:15 ngày 30/11):** agy hết quota giữa task `w6-finish`, phần dở đã commit ở `a0049d5` (36 file). Theo quy tắc mới của người dùng, chạy lại agy bằng account mới với `w6-finish2` (-NewSession), làm tiếp từ commit dở.
- **RabbitMQ [approved] vòng 3** (fix2 `2832d16`, agy). Claude opus security và Claude sonnet chất lượng đều xác nhận 0 P0/P1. Kết quả test: broker 84/0/2 trên net10 (cả hai reviewer tự chạy), worker chạy 3 TFM ×2. Các P2 sau chuyển sang mục doc của Release: cancel timeout 2s khi broker treo, oversized chỉ có x-death, đóng channel chạy nền.
- **w6-finish review.** QA (sonnet) cho [approved], còn 4 P2. Claude security (opus) báo **F1 (P1)**: dispatcher giờ phân loại lỗi theo exception type, nhưng adapter RabbitMQ vẫn ném `MessagingException` trần khi mất kết nối, nên broker sập thì outbox bị dead-letter sau ~8,5 phút.
  - **Ghi nhận lỗi quy trình:** tôi (Coordinator) đã merge w6 vào integration trước khi có kết quả review. Từ giờ chỉ merge sau khi review xong.
  - **[ruling]** Sửa theo hướng (a): adapter ném `TransportUnavailableException`, kèm test chạy trên broker thật xác nhận "broker down thì attempt không tăng".
  - Gộp thêm các P2: `.env` chưa nằm trong gitignore, sample bền hơn và không bị lost update, `--help`, các test P2 của QA.
  - Lane `w7-release-fix` trên agy, vòng sửa 1/3. Release và merge vào `main` bị chặn tới khi F1 đóng.
- **Release (30/11).** Lane w7 được [approved] bởi cả opus và sonnet, F1 đã đóng. Kiểm chứng cuối trên integration `b5450d3`: 7 suite × 3 TFM xanh.
  - Pack: 10 nupkg + 10 snupkg, đã kiểm nội dung từng gói.
  - Benchmark ShortRun đã chạy.
  - README, CHANGELOG và báo cáo bàn giao `docs/delivery/2026-11-30-aster.md` đã viết xong.
  - Bước cuối: `ai-lanes finish`, merge integration vào main cục bộ, không push.

## Giai đoạn 2: Pha 6–9, hiệu năng và source generator (bắt đầu 30/11)
- **Người dùng phát hiện thiếu phạm vi.** Mục 18 (Definition of done v1) yêu cầu cả Pha 6, nhưng lượt trước tôi (Coordinator) tự dừng ở Pha 5. Lỗi thu hẹp phạm vi là của Coordinator.
- **Người dùng đã quyết định:**
  - Làm hết Pha 6–9.
  - Pha 7 dùng **Kafka**.
  - Thêm **source generator** cho Mediator và Mapping, tối ưu hot path, và benchmark so sánh với MediatR 12.x, AutoMapper 14.x, Mediator và Mapperly.
  - Pha 9 chuẩn bị sẵn workflow ký, release, SBOM và docs site dưới dạng file, chạy local. Không push, không ký thật, không publish.
- **Việc cuối cùng (sau khi xong Pha 6–9).** Người dùng yêu cầu viết lại lịch sử local để xoá mọi dòng `Co-Authored-By` khỏi commit cũ (11 commit trên main, chưa push).
  - Cách làm: tạo nhánh backup, chạy `git filter-branch --msg-filter` trên main, rồi xác nhận tree giống hệt nhánh backup.
  - Từ nay mọi commit mới **không** có `Co-Authored-By`.
  - Đã dọn sẵn: các worktree/nhánh lane của giai đoạn 1 (đều đã merge vào main). Integration branch của giai đoạn 2 sẽ được `ai-lanes init` tạo lại.
- **Gate Plan Pha 6–9.**
  - Vòng 1: security nêu 9 BLOCKER, QA nêu 12 P1. Architect [revise] bằng §R1.
  - Vòng 2: QA [approved]. Security xác nhận B1–B9 đã đóng nhưng nêu 2 P1 mới (N1 DLQ requeue nack, N2 Kafka DLQ classify).
  - **[ruling] §R2** nhận nguyên văn hướng sửa của security cho N1, N2. Plan được đóng băng (`bbf02f4`).
- **W0** (`w0-p6-scaffold`, agy) trên `integration/aster-p6`: CPM, project mới, stub toàn bộ API, seam/IVT/Kafka port, checksum test Pha 3–5, baseline benchmark trước khi tối ưu.
- **Quota (W0):** agy hết quota giữa `w0-p6-scaffold`, phần dở đã commit ở `77dbbe6` (56 file). Đã chạy lại trên agy bằng `w0-p6-scaffold2` với -NewSession, làm tiếp từ commit dở.
- **Quota (W0, lần 2):** chạy lại agy (`w0-p6-scaffold2`) vẫn báo quota, 0 thay đổi. Đã báo người dùng và fallback sang codex (`w0-p6-scaffold3`), làm tiếp từ `77dbbe6`.
- **Quota (W0, lần 3):** codex hết usage limit tới 10:38 AM. Trước khi dừng đã commit dở `e235f60` (4 file). Đã báo người dùng. Fallback sang agent Claude `backend-engineer` (`w0-p6-scaffold4`), làm tiếp trên cùng worktree.
- **W0 [approved].** QA (haiku) và security (opus) đều 0 P0/P1. Agent Claude `backend-engineer` hoàn thành W0 ở `d9cc9c2`, sau khi agy và codex làm dở vì hết quota.
  - **Kết quả kiểm:** build 0 warning; Messaging 175/176/176, Mediator 47, Mapping 138, Contract 40, Arch 105; SQL 60/64/64, RabbitMQ 84+2.
  - **Baseline benchmark** tại `bbf02f4`: Send 41.1 ns / 248 B; Send+2 behavior 85.1 ns / 568 B; Publish 37.6 ns / 48 B; Map flat 19.6 ns / 104 B; nested 157.2 ns / 792 B.
  - **Sửa P2 của security** (`1bb7f7b`): chỉ Roslyn component được `Remove`; `bench.ps1` validate Filter, giữ CopyTo trong repo, xoá đường dẫn tuyệt đối khỏi environment report; Kafka DisposeAsync là no-op.
  - **Chuyển sang W4:** lỗ hổng phủ định trong DocLint (QA).
  - **Ghi nhận:** manifest có thể tự cập nhật hash, nên Coordinator kiểm `git diff bbf02f4` trên các file đóng băng ở mỗi lần merge (lần này: 0 file thay đổi).
  - **[ruling] cho 3 điểm lệch:** fixture không đóng băng (R1.16); HealthChecks được expose `HealthStatus` (§2.8); saga có 3 exception đúng theo spec.
  - Đã merge vào `integration/aster-p6` (`79b7384`).
- **W1 đã khởi chạy 3 lane trên agy (fallback codex):** `w1-runtime`, `w1-mediator-p6`, `w1-mapping-p6`.
- **Quota (W1, 15:27):** cả 3 lane, agy hết quota (429) rồi codex cũng hết quota (reset 17:51), không làm được gì. Đã báo người dùng. Fallback: 3 agent Claude `backend-engineer` chạy song song trong 3 worktree `w1-runtime`, `w1-mediator-p6`, `w1-mapping-p6`.
- **W1 review.**
  - **runtime:** security 0 P0/P1 → polish gồm 5 P2 (overflow, cap 30s cho custom policy, budget tĩnh khi truyền instance, exception type trên đường redelivery, abandon khi stop) và NIT-3 (root span). QA xanh (326/327/327); bổ sung oracle tất định cho `Retry_DelayHonoured` và đối chứng dương cho privacy.
    - **[ruling]** `Redelivery_StopCancelsPendingTimers` và `Redelivery_AfterInterval…` thuộc **w2-inmemory**, vì transport sở hữu timer.
    - **[ruling]** Nhận diện `SimulatedCrashException` theo assembly + FullName được chấp nhận; security chứng minh không khai thác được.
  - **mediator:** hiệu năng Send 41.1→28.7 ns, 248→168 B. Allocation budget đạt đúng 184 B. QA [approved]. Security tìm 1 P1 (generator gặp kiểu internal khác assembly thì build fail, đã repro) → vòng sửa 1/3, kèm 3 P2 của QA.
  - **mapping:** đang code.
- **Sửa chẩn đoán quota agy (16:55):** lỗi agy ở W1 thực chất là `model gemini-4-neon-high is not recognized` (account agy mới chỉ có tên dạng hiển thị), nhưng `ai-worker.ps1` phân loại nhầm thành quota. Theo lựa chọn của người dùng, đặt `agyModel = "Gemini 4 Hydrogen (XHigh)"` (probe SUCCESS). Từ W2, agy là builder chính trở lại.
- **Trạng thái khi chạm usage limit (≈17:30, 30/11).**
  - **w1-runtime** [approved]: security xác nhận `1926b9d`, 0 P0/P1. NIT N-a cần làm: ghi doc observer là at-least-once.
  - **w1-mediator-p6** [approved] tại `c497be7`. Agent đang chạy lại test cho polish ASTER1001-nullability (commit `ai(w1-mediator-polish)`, chưa xác nhận).
  - **w1-mapping-p6** `a80bdbc`: đang review (security opus và QA haiku). Còn mở 2 việc: điểm nghi đọc env `ASTER_MAPPING_INLINE_NESTED_MAPS` trong src; benchmark inline phải đo lại khi máy rảnh, nếu không nhanh hơn thì [ruling] tắt inline mặc định.
  - **Bước tiếp theo:** đọc kết quả review Mapping và commit polish Mediator → merge 3 lane vào `integration/aster-p6` (kiểm `git diff bbf02f4` các file frozen) → package smoke 2 generator → W2 trên agy (`agyModel = Gemini 4 Hydrogen (XHigh)`).
  - **Đưa vào W2-inmemory:** `Redelivery_StopCancelsPendingTimers` và `Redelivery_AfterInterval…`.
- **[ruling] Song song hoá theo đồ thị phụ thuộc (22:57, 30/11).** W1.runtime và W1.mediator đã merge vào integration (`11f1942`, `681d081`); frozen-diff so với `bbf02f4` rỗng. Vì `W1.runtime ─► W2{*}` và `W1.runtime ─► W3.kafka`, mở luôn 3 lane, không chờ Mapping (Mapping chỉ chặn W4.bench):
  - `w3-kafka-p6` (agy XHigh → codex)
  - `w2-inmemory-p6` (agy XHigh → codex), gồm 2 test redelivery theo timer do ruling W1 chuyển sang
  - `w2-rabbitmq-p6` (codex → agy)
  - `w2-persistence` mở khi có slot trống (giới hạn song song 3).
- **Mapping:** security [approved] với NIT-1–4; QA xanh (904 lượt). Vòng sửa 1: fingerprint tính enum, assert 1225 cặp, determinism với input hoán vị.
- **W1 hoàn tất.** `w1-mapping` (`3d03834`) có security [approved] và QA xanh (185×3, generator 36, parity 15×3), đã merge vào integration; frozen-diff rỗng.
  - **[ruling]** Benchmark inline (lần đo nhiễu cho thấy inline chậm hơn) chuyển sang lane W4.bench, đo khi máy rảnh. Nếu inline không nhanh hơn thì đổi mặc định `InlineNestedMaps=false` trước rc.1.
  - **Follow-up W4:** test stale-map bị `BuildMapper` từ chối khi enum đổi (QA-1); test inline-mode chặt hơn và gỡ static mutable `DefaultInlineNestedMaps` (QA cũ #4); CHANGELOG cho NIT-2 (fold chỉ ASCII); NIT-3 (diagnostic CS9035) để v1.1.
- **Cổng W1 xanh (integration `a4cadf6`).** `dotnet build Aster.slnx -c Release` có 0 warning. Test theo TFM net8/net10/net11 (generator chỉ chạy net10):

  | Bộ test | net8 | net10 | net11 |
  |---|---|---|---|
  | Messaging | 338 | 339 | 339 |
  | Contract | 40 | 40 | 40 |
  | Mediator | 71 + 1 skip | 72 | 71 + 1 skip |
  | Mediator generator | — | 30 | — |
  | Mapping | 185 | 185 | 185 |
  | Mapping generator | — | 36 | — |
  | Parity | 26 | 26 | 26 |
  | Architecture | 105 | 105 | 105 |

  **Package smoke (§R2 P2)** chạy bằng script tạm trong scratchpad; bản chính thức `eng/scripts/package-smoke.ps1` thuộc w4-release. Quy trình: pack 4 package vào feed thư mục, rồi consumer bật `TreatWarningsAsErrors` build và run.
  - SDK 9.0.300 / net8.0: build 0 warning; run trả `pong:hi`, có generated module, DTO lồng đúng.
  - SDK 11.0.100 / net10.0: kết quả y hệt.
- **Codex hết quota (23:3x, reset 03:58 ngày 01/12).** `w2-rabbitmq-p6`: codex dừng giữa chừng với 9 file chưa commit; ai-worker tự fallback sang agy XHigh và chạy tiếp trên cùng worktree. `run.json` đổi sang `builders=[agy]`. `w2-inmemory-p6` (agy) xong ở `296da1b` → review bằng security (opus) và QA (haiku). Đã mở `w2-persistence-p6` trên agy (lần chạy đầu thiếu khối luật chung trong prompt nên đã dừng và chạy lại).
- **w2-inmemory review (`296da1b`, agy):** security [approved], 0 P0/P1, 8 NIT. QA xanh: Messaging 344/345/345, Contract 53×3, Arch 105×3, lặp 3 lần không flaky.
  - **[ruling]** Purge không có trong hợp đồng §2.5 nên không yêu cầu. Lưu ý: prompt `w2-rabbitmq-p6` có nhắc nhầm "purge", review phải kiểm không thêm public API ngoài W0.
  - **[ruling] N7:** transport được dùng explicit interface implementation khi W0 không khai báo member public. Không đổi API đã đóng băng của Kafka.
  - Vòng sửa `w2-inmemory-fix1` (agy): N1 (Requeue chốt theo số message lúc bắt đầu), N3, N4, N5, N8, cùng QA d#1, d#2 và test trùng.
- **Agy hết AI credits (khoảng 23:55, 30/11)** sau ~1 giờ chạy trên `w3-kafka-p6` và `w2-inmemory-fix1`. Codex hết tới 03:58. Tiếp quản bằng agent Claude backend-engineer trên đúng worktree: Kafka làm tiếp từ `60ac9bf` (18 file), inmemory-fix làm tiếp từ `a315165` (mới có test). `w2-rabbitmq` và `w2-persistence` vẫn để chạy trên agy tới khi hết credit.
- **w2-inmemory merged** (`4664768`): security [approved] sau vòng sửa (N1/N3/N4/N5/N8 đóng; N2/N6 chấp nhận vì là transport dev/test). Messaging 344/345/345, Contract 58×3, Arch 105×3. Frozen-diff rỗng.
- **w2-rabbitmq review (`c20d9af`).** Security tìm **1 P1**: DLQ admin chép toàn bộ AMQP properties (gồm `user_id`). Khi message do user khác publish, bản copy bị 406 → kẹt đầu DLQ → DoS admin vĩnh viễn, rồi broker drop sau ~20 lần. Kèm 8 P2. QA xanh (net10 123/2/0, frozen OK).
  - Giao **vòng sửa 1/3**: copy properties theo allow-list cùng test dùng user thứ hai; P2-1 (giới hạn số confirm channel), P2-2, P2-3, P2-4; các P2 test từ QA.
  - P2-5/P2-6 (validate reply-to, start reply consumer) chuyển sang **w3-runtime-adv**; P2-7 đưa vào CHANGELOG.
- **w2-persistence review (`8a14ee9`, agy).**
  - **Security:** 0 P0/P1.
    - **[ruling] A (reflection đọc runtime config):** chấp nhận tạm, đã có 2 test canh fail-open; ghi known limitation; W5 thay bằng IVT `Aster.Messaging` → `Persistence.EFCore`.
    - **[ruling] B (keyed DI snapshot):** chấp nhận.
    - **[ruling] C (`ArgumentOutOfRangeException` khi đăng ký):** không lệch contract.
  - **QA:** 1 BLOCKER (thiếu `ChannelLevelRefusal_OutboxDispatcher_DeadLettersAfterMaxAttempts`) và 2 P1 (test MultiReplica không có oracle deadlock; `IsDeadlock1205` chưa test với 1205 thật).
  - **Vòng sửa 1/3 (Claude):** BLOCKER, 2 P1, P2 sync point, 4 NIT của security (cleanup catch, timeout cho stats refresh, sanitize health description, khôi phục `Activity.Current`).
- **w3-kafka (`6b74519`).**
  - **Tiến độ:** Claude tiếp quản phần agy/codex làm dở và sửa 7 lỗi: mất message khi partition bị block, partition stall, phân loại N2, rebalance edge case, Dispose treo, crash librdkafka do dispose khi native call đang chạy, commit hook.
  - **Spike R1.16:** broker restart trên cố định host port ổn định (stop ~1.2 s, restart ~9.8 s).
  - **Test:** unit 169×3; integration 52 pass, 4 skip, 1 fail × 3 TFM × 2 lần.
  - **`KafkaClientPorts.cs`:** do chính lane này tạo, không phải file của W0; `KafkaPorts.cs` của W0 không bị đụng.
  - **[ruling] R3-K1:** `Provision_Idempotent_SameSet_NoDuplicateBindings` đưa vào whitelist skip của Kafka, kèm test thay thế bắt buộc `Kafka_Provision_Idempotent_SameSet_NoDuplicateBindings`.
    - **Lý do:** sentinel nằm ở topic khác, mà Kafka không đảm bảo thứ tự giữa các topic.
    - **Tiền lệ:** giống mục ConcurrencyLimit ở §3.8.
    - **Ràng buộc:** test này không thuộc danh sách cấm skip. Meta-test phải assert có test thay thế.
- **Agy dùng account mới (02:50, 01/12).** Probe OK. Mở `w4-bench-p6` trên agy XHigh (fallback codex): implement và chỉ chạy `--job dry`; Coordinator sẽ tự chạy job default khi máy rảnh. Hai lane W3 (`runtime-adv`, `saga-store`) sẽ giao cho agy khi W2 merge xong.
- **Luật worker mới của người dùng (03:00, 01/12):**
  - Chỉ **agy** được code; **Claude** chỉ review, verify và điều phối.
  - Agy hết quota thì **chờ**, không fallback.
  - Đã dừng 2 agent Claude đang code dở. Thay đổi chưa commit được giữ trong worktree. Giao cho agy: `w2-rabbitmq-fix1` (P1 user_id cùng các P2) và `w2-persistence-fix1` (BLOCKER, 2 P1, các NIT).
  - `run.json`: `builders=[agy]`, `reviewers=[claude]`, `security=[claude]`.
- **w3-kafka review (`b14764e`), security: 3 P1.**
  - **P1-1:** `PartitionWorker` giữ producer cũ. Sau khi producer recovery, DLQ produce chạy trên producer đã dispose → partition kẹt hoặc mất message. Hướng sửa: lấy producer mới mỗi lần thử, chờ refcount trước khi dispose.
  - **P1-2:** Abandon khi không stop vẫn không seek lại → mất offset hoặc partition bị pause vĩnh viễn. `Local_DestroyBroker` không có trong danh sách abandon của N2.
  - **P1-3:** bản DLQ rút gọn giữ mọi header `aster-*` và `tracestate` → một record độc chặn partition vĩnh viễn. Hướng sửa: chỉ giữ header theo allow-list, mỗi giá trị cắt 256 ký tự.
  - Có thêm 7 NIT.
  - Chờ QA xong rồi giao vòng sửa 1/3 cho agy.
- **w3-kafka review, QA:** 2 BLOCKER (test thay thế `Kafka_Stop_QueuedNotStarted…` không có message queued thật; thiếu `CrashBeforeCommit_Redelivered_InboxSuppresses`), 1 P1 (§3.8 chưa ghi R3-K1, oracle của test Provision còn yếu).
  - **[ruling] R3-K2:** `CrashBeforeCommit_Redelivered_InboxSuppresses` chuyển sang suite E2E ở cổng W3, chạy sau khi kafka và persistence đã merge. Coordinator áp thay đổi csproj; agy viết test.
  - §3.8 đã cập nhật R3-K1 trên integration.
  - Vòng sửa **w3-kafka-fix1** (agy) gồm 3 P1 security, BLOCKER-1, P1 QA và 4 NIT.
- **w4-bench (`4c360cd`, agy).**
  - **Review:** security [approved] (viết độc lập; `bench.ps1` chặt hơn W0). QA không có BLOCKER, chỉ kiểm tĩnh vì vai QA cấm `dotnet run`.
  - **Dry run (Coordinator chạy):** 26 benchmark chạy hết, parity ở GlobalSetup đạt.
  - **Allocation:**
    | Kịch bản | Aster | MediatR | Mediator | AutoMapper | Mapperly |
    |---|---|---|---|---|---|
    | Send | 168 B | 264 B | 88 B | — | — |
    | Send + 2 behavior | 400 B | 648 B | 368 B | — | — |
    | Publish | 48 B | 440 B | 112 B | — | — |
    | Map nested | 928 B | — | — | 1976 B | 968 B |
  - **Vòng sửa `w4-bench-fix1` (agy):** fixture enum phải phân biệt được map theo tên và map theo giá trị; sửa câu chữ report; `-CopyTo` thêm dấu phân cách khi so tiền tố.
- **Account agy mới hết AI credits (~03:10, 01/12)** sau khoảng 20 phút chạy 4 lane song song.
  - **Mức tiêu thụ:** persistence-fix1 ~2,07M token (cache_read 44,9M), bench-fix1 ~0,96M, kafka-fix1 ~0,34M. Nguyên nhân là `ai-worker` nối tiếp **cùng session agy theo lane**, nên ngữ cảnh rất lớn.
  - **Trạng thái:**
    - persistence: commit dở `7ff2632`.
    - kafka-fix1: chưa có thay đổi nào.
    - bench-fix1: chưa có thay đổi nào.
    - rabbitmq-fix1: vẫn đang chạy (6 file dirty).
  - **Theo luật người dùng:** CHỜ agy hồi quota, không fallback.
  - **Đề xuất khi chạy lại:**
    - Dùng `-NewSession` cho vòng sửa, vì prompt sửa đã tự đủ ngữ cảnh.
    - Tối đa 2 lane agy song song.
- **w2-rabbitmq đã merge** (`5c47d9d`).
  - **Security** [approved] sau vòng sửa 1: P1-1 copy properties theo allow-list (có test với user thứ hai), P2-1..P2-3 đóng, P2-4 đóng một phần.
  - **Test (agy báo):** integration 136 pass / 2 skip / 0 fail × 3 TFM, net10 chạy lại không flaky. Security chạy lại Phase6Admin: 17/17.
  - **NIT để W5:**
    - Gom test seam vào `RabbitMqTestHooks`.
    - Pool 2 slot dùng chung.
    - Ghi doc +1 delivery-limit cho trường hợp xoay vòng lỗi.
- **w4-bench đã merge** (`8307765`): vòng sửa P2 được Coordinator xác minh qua diff và dry run nested (7/7, parity đạt; enum fixture `Shipped` có giá trị khác nhau giữa hai enum). Số liệu job default sẽ chạy khi máy rảnh, trước W5.
- **W2 hoàn tất (integration `c4d08cd`).** `w2-persistence` (`6d4c5b1`): security [approved].
  - **BLOCKER refusal của QA:** chỉ đỏ trên nhánh lane vì nhánh tách trước bản sửa `IsChannelLevelRefusal` của RabbitMQ. Coordinator probe-merge xác nhận, rồi merge thật.
  - **Kết quả trên integration:** build 0 warning; `ChannelLevelRefusal_OutboxDispatcher_DeadLettersAfterMaxAttempts` pass ở net8/net10/net11; SQL suite net10 109/109; frozen-diff rỗng.
  - **Bước tiếp:** soạn `w3-saga-store-p6` (agy), xếp sau `w3-kafka-fix1` (giới hạn 2 lane agy).
- **w3-kafka đã merge** (`3b74570` → integration `c345a35`).
  - **Review:** security [approved] (3 P1 và 4 NIT đóng). QA xác nhận BLOCKER-1, P1, P2 đóng; unit 192×3.
  - **BLOCKER-2** (`CrashBeforeCommit_Redelivered_InboxSuppresses`) xử lý theo **R3-K2**, chuyển sang suite E2E ở cổng W3.
  - **Kiểm trên integration:** build 0 warning; Architecture, Kafka unit và Messaging unit pass trên 3 TFM; frozen-diff rỗng.
  - **NIT để W5:**
    - `clearDlqState` cần kiểm epoch.
    - Dispose hoãn nên chạy qua ThreadPool.
- **05:35, 01/12:** account agy cũ hết quota, người dùng đã đổi sang account mới (probe OK). `w3-runtime-adv` xong ở `c7a0891`; đã giao security (opus) và QA (haiku) review, kèm kiểm 2 file ngoài phạm vi là `AsterMessagingBuilder.cs` và `AsterMessagingServiceCollectionExtensions.cs`. `w3-saga-store` dừng giữa chừng ở `e891d26`, đã chạy tiếp bằng session mới.
- **w3-runtime-adv review (`c7a0891`, agy).**
  - **Kết quả:** security 0 P0/P1, 7 P2. QA chạy test thật đều xanh (unit 398/399/399 ×3, contract 58×3, arch 105×3, RabbitMQ request/reply 6/6).
  - **[ruling] R3-A1:** chấp nhận sửa `AsterMessagingBuilder.cs` / `AsterMessagingServiceCollectionExtensions.cs` (stub W0 thuộc lane này) và phần lifecycle trong `MessagingRuntime.cs` (no-op khi không cấu hình; API công khai không đổi).
  - **[ruling] R3-A2:** các test SQL saga (B8 SQL, Q2.5 SQL, NIT13 store) thuộc `w3-saga-store`. B2 với SQL inbox chuyển sang suite E2E ở cổng W3.
  - **Vòng sửa `w3-runtime-adv-fix1` (agy):**
    - timeout bắt đầu trước Send;
    - Respond trên transport không có temporary endpoint;
    - MessageId do user đặt không còn làm khoá correlation;
    - exception không được observe;
    - sanitize log;
    - start reply consumer sớm;
    - Respond đồng thời;
    - thông điệp lỗi saga và retry tối thiểu 5 lần;
    - các mục test do QA nêu.
- **w3-runtime-adv đã merge** (`45509f1` → integration `0cdf3b0`). Security [approved] sau vòng sửa 1, đóng 9 mục; nổi bật nhất là MessageId do user đặt không còn làm khoá correlation (chặn rò response giữa các tenant).
  - **Kiểm trên integration:** build 0 warning; frozen-diff rỗng.

    | Bộ test | net8 | net10 | net11 |
    |---|---|---|---|
    | Architecture | 105 | 105 | 105 |
    | Messaging | 411 | 412 | 412 |
    | Contract | 58 | 58 | 58 |
    | Kafka unit | 192 | 192 | 192 |

  - **Ghi chú để W5:** fallback `SagaMinimumAttemptsRetryPolicy` chưa kiểm `MaxRetryBudget`.
- **07:45, 01/12.** Quota Claude reset; đã resume 3 reviewer của `w3-saga-store` (security, QA, migration). `w4-docs` xong ở `c40aec6` (agy) và đang được QA (sonnet) review, kèm spot-check độ chính xác với code. Đã mở `w4-release-p6` trên agy; workflow GitHub viết dưới dạng đề xuất trong `docs/release/proposed/`, Coordinator sẽ áp vào `.github/`.
- **w3-saga-store (`70783ae`, agy).** Đủ điều kiện merge.
  - **Kết quả review:**
    - Security [approved]: 0 P0/P1; tenant check ở Update, rowversion, PK race → `SagaConcurrencyException`; SQL có tham số.
    - Migration-engineer [approved] cho `AddSagaStates`: chỉ tạo bảng mới trong schema `messaging`, `Down()` không phá huỷ dữ liệu khác.
    - QA: SQL 124/124, `Migration_NoPendingModelChanges` pass, arch 105×3.
  - **Dọn checkout chính:** 2 file migration rỗng do agy chạy `dotnet ef` nhầm thư mục, snapshot mất BOM → đã xoá và khôi phục.
  - **[ruling] R3-S1:** chấp nhận 5 file wiring DI/cleanup ngoài whitelist, kèm sửa ma trận cleanup (3→4).
  - **[ruling] R3-S2:** B1 `ConcurrentEventsSameCorrelation_NoLostUpdate` (2 worker qua bus) và B2 `Saga_SecondStartWithoutInStates…` bản SQL là test E2E giữa runtime và store → chuyển sang suite E2E cổng W3.
  - **Gộp vào task E2E:** B3 (null-null), B4 (log capture), NIT-1 security (detached + token null phải ném lỗi), cùng R3-K2 `CrashBeforeCommit_Redelivered_InboxSuppresses` và B2 SQL inbox `Respond_ThenCommitFails` (R3-A2).
- **W3 đã merge cả 4 lane và docs.**
  - **Mốc integration:** saga-store `50abed8` (SQL 124/124, Messaging 412, arch 105); w4-docs `6bee3f1` (QA không có BLOCKER; arch 139×3; DocFX 0 warning; spot-check ~40 khẳng định, không có API bịa).
  - **Coordinator sửa 2 câu docs** (`ef2112d`, `90d9344`): thời gian chờ của `basic.cancel`; README còn ghi saga store "chưa implement".
  - **Csproj (R3-K2):** Coordinator thêm tham chiếu Kafka và `Testcontainers.Kafka` vào csproj test SQL (`7b68d58`); build 0 warning, arch 139×3.
  - **Đã mở `w3-e2e-p6` trên agy:** 6 test E2E (R3-K2, R3-A2, R3-S2, B3, B4) cùng NIT-1 store.
- **w4-release review (`3abc52f`, agy).** `devops-release-engineer` chạy thật toàn bộ script:
  - `sbom.ps1`: 15 nupkg, tất cả từ `src/**`; SHA256SUMS và SPDX 2.2 khớp nhau.
  - `licenses.ps1`: 126 mục, chạy offline.
  - `package-smoke.ps1`: pass trên SDK 9.0.300/net8 và 11.0.100/net10.
  - `test-integration -WhatIf`: liệt kê 9 lệnh.
  - **2 P1:**
    - Regex `password:` trong test đề xuất đọc tràn sang dòng sau.
    - `--filter *` chưa có nháy trong CI.
  - **Vòng sửa `w4-release-fix1` (agy):** sửa 2 P1, kèm 10 P2.
    - Scope `NUGET_API_KEY` chỉ ở bước push.
    - Kiểm version tồn tại qua flatcontainer.
    - Kiểm version trong nuspec.
    - Giới hạn theo ref.
    - Restore kèm Version.
    - SemVer chặt.
    - Sanitize output.
    - License build-time.
    - Bỏ nội suy `matrix`.
- **08:41, 01/12: account agy hết AI credits.** `w3-e2e-p6` dừng giữa chừng ở `39fa2fb` (đã sửa prompt để lần sau chạy tiếp từ đây); `w4-release-fix1` chưa có thay đổi nào. Theo luật người dùng: chờ agy hồi quota, không fallback.

- 2026-12-01 — agy quota hồi; w3-e2e-p6 (13c6886) và w4-release-fix1 (297561e) xong. Review Claude: E2E security 0 P0/P1 (4 NIT ⇒ W5), QA build 0 warn, arch 139×3, SQL 125/131/131 pass 0 fail (6 test chỉ net10+/net11 là migration/sample theo TFM, có sẵn); release devops [approved] (P2: SHA placeholder ⇒ W5). Merge integration: 3bc2856 (release), 93fd39e (E2E). Frozen tests không đổi. **W3 gate passed.** SHA action v4 xác minh bằng git ls-remote. W5 (w5-hardening: rc.1, PublicAPI Shipped, áp workflow pin SHA, NIT E2E) giao agy.

- 2026-12-01 — W5 review: security 0 P0/P1 (P2: test allowlist SHA, cấm pull_request_target/workflow_run, ${{ trong run:, detach-on-throw chưa chứng minh); QA build 0 warn, arch 188×3 (thường + AsterReleaseBuild), SQL 126/132/132 pass, pack 15 gói 1.0.0-rc.1, frozen OK. Merge integration c7a0459. **[ruling] R5-1:** §6.1 PublicApiShippedBaselineTests mâu thuẫn §R1 NIT17 ⇒ §R1 thắng, chỉ enforce khi AsterReleaseBuild=true. Vòng sửa w5-hardening-fix1 giao agy.

- 2026-12-01 — w5-hardening-fix1 (697281b + 5ccbbec): QA [approved] 0 P0/P1; tiến trình agy mồ côi tiếp tục sửa sau commit ⇒ Coordinator dừng nó, giữ phần sửa regex [+\-0-9] (QA xác nhận đúng). Coordinator tự xác minh: build 0 warn (thường + AsterReleaseBuild), arch 235×3 cả hai chế độ. Merge integration. Bước tiếp: benchmark chính thức.

- 2026-12-01 — Kiểm chứng toàn bộ tại a1232a9: build 0 warn; unit/arch/contract/parity xanh 3 TFM; integration RabbitMQ/Kafka/SQL × 3 TFM + Disruptive 0 fail; pack 15 gói 1.0.0-rc.1; SBOM/licenses/package-smoke/docfx PASS. Benchmark chính thức xong (report-p6.md). Delivery package: docs/delivery/2026-12-01-aster-p6-p9.md. Merge integration ⇒ main (local). Rewrite lịch sử main bằng filter-branch: xoá trailer Co-Authored-By ở 11 commit; tree giống hệt, backup ở backup/pre-rewrite-2026-12-01. Không push/publish/tag/ký.

- 2026-12-01 — Phase 10 (rc.2) Wave 0 thiết kế: ADR-024..029 + tech-design-p10.md (solution-architect). Phản biện Plan: vòng 1 security [challenge] 7 P1 (ordering khi lỗi, Mongo CheckFirst majority, Redis DELCONSUMER Lua, heartbeat prefetch, eviction policy, RabbitMQ batch index, tách Aster.Messaging.Persistence) ⇒ chấp nhận hết (R10-1..16). Vòng 2: P1 mới (tách package phá test đóng băng) ⇒ **[ruling] R10-17** (giữ namespace/ctor internal, IVT từ package mới, đổi tên type telemetry tránh CS0433, cổng W0). Contract đóng băng.

- 2026-12-01 — W0 p10: spikes S1–S7 PASS (R10-18: Wolverine RuntimeCompilation; Redis probe kết nối admin riêng ngắn hạn). w0-p10-extract: security 0 P0/P1 (NIT: IVT cho EFCore.Tests khi W2 tạo; doc 'chỉ bắt buộc khi không dùng EFCore'; boundary test closure), QA build 0 warn, arch 243×3, Messaging 411/412/412, SQL lọc 4 class 43/43 net8, full net10 132/132, pack 16 gói (Persistence không phụ thuộc EF), package-smoke PASS. **Flaky có từ trước:** EndToEndRabbitMqTests.EndToEnd_Outbox_RabbitMq_Inbox_BusinessOnce (frozen) fail ngắt quãng trên net11 khi chạy chung lớp khác — Coordinator tái hiện ở base 7e67efe (1/2 lần fail) ⇒ không phải hồi quy; assert StockReservations trước khi commit inventory hiển thị. Không sửa (file đóng băng); ghi known issue cho rc.2. Merge integration.

- 2026-12-01 — W0 scaffold (53cdc7c): security/contract 0 P0/P1, 6 P2/NIT ⇒ [ruling] R10-19; QA build 0 warn, arch 272×3, unit xanh, pack 19 gói (PG phụ thuộc EFCore theo thiết kế; Mongo/Redis không EF; không lọt gói bench), package-smoke PASS, SQL net10 132/132, frozen sạch. Redis dùng RESPite (dependency bắc cầu của SE.Redis 3.4.35). Merge integration. **W0 gate passed** ⇒ W1.

- 2026-12-01 — Ổ D: đầy (0 B) làm hỏng build của W1 ⇒ Coordinator xoá bin/obj ở 19 worktree lane đã merge (~35 GB, chỉ output build), còn 38 GB. w1-bench-mapping: QA PASS (build 0 warn, arch 273×3, 58 bench dry xanh, cold start 7/7, fairness OK) ⇒ [ruling] R10-20, merge. w1-bench-mediator: thiếu Foundatio/Wolverine/ColdStart do ổ đầy (commit ghi success nhưng handoff BLOCKED) ⇒ chạy lại agy tiếp tục.

- 2026-12-01 — w1-bench-mediator (199ce21) QA trên integration 52c4867: build 0 warn, arch 273×3, verify-parity Comparison+Frameworks PASS, dry 101 + 12 bench, cold start 14/14. P2 ⇒ W4 báo cáo: MassTransit lifetime mặc định (ghi README/assert), Wolverine cold start = dynamic codegen (gắn nhãn). **W1 gate passed.** [ruling] R10-21: số đo 'before' của load harness do Coordinator chạy một mình trên commit 52c4867 khi máy rảnh; lane w2-load-harness chỉ chạy smoke ngắn.

- 2026-12-02 — **W2 gate.** w2-throughput-core (f2495ae → fix1 cccc628 → fix2 83f6923) + w2-load-harness (724e0be → fix1 97df17c). Security: vòng 1 CHANGES_REQUIRED (P1 chunk dead-letter do 1 envelope lỗi; P1 RabbitMQ batch không evict/re-declare exchange), vòng 2 CHANGES_REQUIRED (P1-N1 kết quả null khi bỏ retry refusal), vòng 3 **APPROVED** 0 P0/P1. QA trên candidate/w2 4b7604c: build 0 warn; arch 273×3; Messaging 425/426/426, EFCore 47×3, Kafka 205×3, Mediator/Mapping xanh, LoadHarness.Tests 8/8; stress StopsNewWork 10/10 + class 5/5 net8; Docker SqlServer net8 134 / net11 140, Kafka net10 50+5 skip, RabbitMQ net8 145+2 skip, RabbitMqBatch net11 10/10; smoke load batch + outbox C=4 PASS; frozen sạch. **W2 gate passed.**
- NIT hoãn (W5): test `RefusalAndStoppingSameAttempt` chưa chạm đường deferred-refusal + assert lỏng; refusal bị hoãn bị phạt attempt khi retry bị bỏ do timeout/stopping; `Debug.Fail` trong `FinalizeBatchResults`; flush mark khi hết item đang bay (§4.3.6); Kafka missing-topic retry có thể đảo thứ tự khi race metadata; 2 histogram cùng tên `aster.messaging.publish.batch_size` ở 2 meter; nhánh attempt-1 declare lỗi không do timeout chưa có test tự động.
- [ruling] R10-22 (thay R10-21): harness không tồn tại ở 52c4867 nên số 'before' đo bằng harness trên cây đã merge với **knob mặc định rc.1** (publish-mode single, outbox concurrency 1, inbox Transactional, Kafka tuning mặc định) — đường C=1 đã được review chứng minh giữ nguyên rc.1 (I3). 'Before' và 'after' đo **cùng một cửa sổ W4** trên máy rảnh để cùng điều kiện.
- [user] 2026-12-02: mục tiêu đo tải là **chục nghìn – trăm nghìn msg/s**; không đặt kịch bản triệu msg/s (không khả thi trên một máy). Báo cáo ghi rõ số đo một máy + Docker, không suy ra capacity production.

- 2026-12-02 — **W3 gate.** w3-postgres (6f4de02 → fix1 6c01f67) + w3-redis (a1de5b8 → fix1 97d91df). Security PG: vòng 1 CHANGES_REQUIRED (P1 Warning 3504 không phát vì `NpgsqlConnectionStringBuilder.ContainsKey` luôn true; P2 MessageId >128 bị Npgsql cắt), vòng 2 **APPROVED**. Security Redis: vòng 1 CHANGES_REQUIRED (P1 vòng nền chết khi RedisServerException/NOGROUP/Lua lỗi; P1 DLQ delivery-limit chặn heartbeat toàn process; P1 TOCTOU trim stream 0-group làm mất message), vòng 2 **APPROVED**. QA vòng 1 (87b138d) PASS; QA vòng 2 (candidate 1f63ffa): build 0 warn; arch 273×3; unit PG 22×3, Redis 47×3, EFCore 49×3, Messaging 425/426/426, LoadHarness 8/8; Docker PG 45×3, Redis 49+4 skip ×3 (+2 lần lặp net10 sạch), SqlServer net11 157/157 (vòng 1: net8 151, net10 157); smoke redis.e2e single/batch + outbox.postgresql.rabbitmq PASS; frozen sạch. **W3 gate passed.**
- [ruling] R10-23: default `RedisTransport.MaxMessageBytes = 4_202_496` (4 MiB + 8 KiB, tiền lệ Kafka) để `AddAsterMessaging` mặc định (4 MiB) khởi động được; docs khuyên giảm vì Redis giữ stream trong RAM.
- Known (W4 docs): PG so tên transport `Ordinal` để claim dùng `IX_OutboxDeliveries_Claim` — đổi cách viết hoa tên transport giữa hai lần deploy làm dòng cũ không được claim (ghi `docs/guide/12-postgresql.md`).
- NIT hoãn (W5): conformance `MarkPublishedBatch` với token cũ sau reclaim lease hết hạn; PG `GetStatistics` không cùng snapshot; validator SQL Server không kiểm annotation dialect; Redis: fallback DeliveryCount có thể tạo DLQ thừa (id không còn trong PEL nên bỏ qua), log NOGROUP không giới hạn tần suất, `ResolvedRedisSecurity` là record (ToString in password — override), health `auth-failed` gần như không hiện, test Stop/PEL gọi RunClaimOnceAsync trên t2 chưa Start, handler không hợp tác khi Stop hết token mất heartbeat (ghi docs); test `Claim_SkipsLocked_NoDoubleClaim_Concurrent8` không ép chồng khoá (đã có test SKIP LOCKED riêng).

- 2026-12-02 — **W4 (MongoDB) gate.** w4-mongodb (ec55b2d dở do agy hết credit → e5dc0d1 → fix1 91be0fe; agy chuyển tài khoản, đăng nhập lại). Security vòng 1 APPROVED code (0 P0/P1) + xung đột kit conformance; vòng 2 **APPROVED**. QA vòng 1 FAIL chỉ do kit (`Claim_SkipsLocked_NoDoubleClaim_Concurrent8` yêu cầu token riêng mỗi delivery); QA vòng 2 (candidate 1d6056f) **PASS**: build 0 warn; arch 273×3; unit Mongo 21×3; Docker Mongo 47×3 (+1 lần lặp net10 sạch), PG net8/net10 45, SqlServer conformance net10/net11 17; smoke outbox.mongodb.enqueue/rabbitmq PASS; frozen sạch. **W4 Mongo gate passed.**
- [ruling] R10-24: token lease Mongo dùng chung theo batch (ADR-028) là an toàn vì mọi thao tác lọc cặp `{_id, leaseToken, status}` và mỗi Claim sinh token mới. Kit conformance thêm `LeaseTokenIsPerDelivery` (mặc định true — PG/SQL giữ assert cũ); Mongo override false và phải đạt assert mạnh hơn: token đồng nhất trong batch, không giao nhau giữa batch. `MarkPublishedBatch` Mongo dùng `publishedLeaseToken` để xác định lost chính xác (công thức R10-12 không đủ khi delivery đã publish cũng có leaseToken null).
- NIT hoãn (W5, Mongo): P2-A doc `transportName` dạng mảng bị claim/release lặp mãi (thêm `$not:{$type:"array"}` + assert DeadLettered); P2-B doc hỏng không được claim nằm Pending mãi / `_id` không phải UUID chiếm chỗ Limit (log Warning + docs vận hành); P2-C index TTL sai key/partial filter chỉ cảnh báo — nên fail ngay (rủi ro xoá Pending); P2-D build `ix_env_id` chặn startup trên outbox lớn (docs); so khớp key index theo kiểu BSON (1 vs 1.0); test TTL chưa chứng minh Pending/Leased/DLQ sống sót; test claim Mongo chưa đọc lại trạng thái DB; inbox commit retry chưa test cạn 3 lần; `eng/scripts/test-integration.ps1` thiếu `MongoDb`/`PostgreSql`/`Redis`; cờ `LeaseTokenIsPerDelivery` cần XML doc "chỉ cho store token theo batch".

### 2026-12-02 — W4c gate (Newtonsoft extension + messaging benchmarks)
- Lanes merged: w4c-newtonsoft (7341040→9771e0d verify→1ba3190 fix1), w4c-bench-messaging (bc58d70→373837b verify→d7d4cab fix1).
- Security review Newtonsoft: round 1 [challenge] P1-1 — attribute/contract-level `TypeNameHandling` bypassed the settings-only guard (DefaultSerializationBinder ⇒ arbitrary `$type`). Fixed: DenyAllSerializationBinder by default, allow-list only; negative-control test proves raw Newtonsoft resolves the forbidden type on all 4 paths. Round 2 [approved]. Deferred P2: catch ArgumentException/InvalidOperationException parity with STJ; IsCustomBinder reflection on SerializationBinderAdapter field (pin test on Newtonsoft bump); control test uses JsonConvert.DefaultSettings global.
- Fairness review messaging bench: [approved] 0 P0/P1; 9 NITs fixed in fix1 (honest method names Default_Serialized / Default_ClrPassThrough, one host per process, real idle-alloc noise floor, equal handler work, non-vacuous Wolverine assert, README semantics, A3 scope).
- QA candidate/w4c @4ea077d: PASS (build 0 warn; unit/arch/contract all green 3 TFM; verify-parity; BDN dry 31/31; frozen + core unchanged; pack 38 files). Integration (Docker): Not run in this gate.
- Load measurement p10 (isolated rerun) complete; findings: Kafka consumer ~50 msg/s (PartitionWorker 1+1 queue + seek-back + 50 ms poll resume) ⇒ lane w5-kafka-consumer; Mongo outbox relay cannot finish 100k/10 min ⇒ W5 investigation.

### 2026-12-03 — W5a gate (Kafka consumer, Mongo claim index, A3/A4 bench)
- w5-kafka-consumer: 42ba491 → fix1 5a6da73 → fix2 3fb75f8 → fix3 ff0db2e (3/3 rounds). Review: R1 P1-1 Pause/Resume reorder ⇒ ReconcilePause; R2 N1 `_nextExpectedOffset` livelock (retention/compaction/seek failure) ⇒ removed; R3 N2 seek-once flags ⇒ offset skip ⇒ `_rewindTarget` + seek on every reject + synchronous poll-thread pause; final [approved]. kafka.e2e 44.7 → 20.5k–36.3k msg/s (agent-measured; Coordinator re-measures in window). Deferred P2: truncated-log (unclean election) offset < target loops until rebalance; Kafka IT under load with PartitionQueueCapacity=1; invariant comment header in PartitionWorker.
- w5-mongo-claim: aefdc07 + finish (explain) + fix1 7428ba2. Root cause (investigator): ix_claim leading range key ⇒ SORT over whole backlog (explain 19,901 keys/19,900 docs per claim) ⇒ ix_claim_v2 (100 keys/100 docs, no SORT). Relay 418.9 → 934/891/929 msg/s (Coordinator measured). Upgrade note with exact createIndex, numeric-tolerant validator, docs. Review [approved]; P2s fixed. Harness: per-run JSONL, TIMEOUT vs FAILED, drain msg/s; load.ps1 continue-on-failure + KafkaLingerMs fix.
- w5-bench-a3a4: 7d23256, InvocationCount warmup artefact ⇒ ruling R10-25 (ADR-030 §R2 amendment). Review [approved].
- QA candidate/w5a @9a94798: PASS — build 0 warn; unit/arch/contract green 3 TFM (Kafka 233, Mongo 23, LoadHarness 13); Kafka IT 55/5/0 ×3 (5 static whitelist skips); Mongo IT 56/56 ×3; stress 1000-iteration ×3 no flake; verify-parity; BDN dry 32/32; frozen + core unchanged; pack 38.

### 2026-12-03 — W5b gate (outbox chunking, InMemory perf, RabbitMQ ack batching, report, docs)
- w5-outbox-kafka b1d207a + fix1 f0834e4: diagnosis with numbers (consumer 0 seeks/0 rejects; no-consumer run equally slow) ⇒ root cause dispatcher native-batch chunk = min(C, MaxItems) = 8 sequential chunks (89% of pass time); earlier 15 msg/s run was host contention (seed 190 s vs 42 s idle). Fix chunk = MaxItems, permit clamp (ADR-041). Agent-measured: outbox.sqlserver.kafka 438 → 2,341–2,448 msg/s; outbox.sqlserver.rabbitmq 1,187 → 2,624. Review [approved]; P2 (spec/XML doc of R10-1 blast radius, PublishTimeout per chunk, harness) fixed in fix1.
- w5-inmemory-perf 77690f7 + fix1 04962b6: review R1 P1 MiddlewareRunner shared `_index` (second next() ⇒ IndexOutOfRange or Inbox bypass) ⇒ fixed with per-step delegates + tests; N1–N6 fixed. [approved].
- w5-rabbit-consumer 98f57c4 + fix1 b6fb74f: review R1 P1-A resync watermark jump (ack of in-flight tag / 406) ⇒ permanent individual-ack after channel shutdown; P1-B head-of-line stall ⇒ individual ack of ready tags above stuck watermark (AckedIndividually never batch N); fake broker now 406 on unknown/double settle; IT kill-connection 0 loss/0 406. [approved]. Deferred NIT: recreate channel after recovery to regain batching; hot-spin guard if counter drifts.
- w5-report 7e3d28a + fix1 2be9617: independent number verification PASS (all numbers trace to artifacts).
- w5-docs b135c72: guide 11–16 wiring, upgrade guide rc.1→rc.2, DocPresence 22 articles.
- QA candidate/w5b @d16a9b2: build 0 warn; unit/arch/contract green 3 TFM; IT RabbitMQ 156/2 skip, Kafka 55/5, PostgreSql 45, MongoDb 56, Redis 49/4 — all ×3 TFM, 0 fail; SqlServer 1 intermittent failure (see R10-26); stress ×3 no flake; verify-parity; BDN dry 32/32; frozen unchanged; PublicAPI.Shipped unchanged; pack 38.
- **Ruling R10-26:** `OutboxDispatcherTests.Dispatcher_StoppingCancelledDuringReschedule_*` (frozen) is a pre-existing flake, not a regression: sequential dispatcher path (C=1) untouched; SQL Server `SYSUTCDATETIME()` ticks ~4.07 ms in mssql 2022 container ⇒ rows inserted back-to-back share NextAttemptAtUtc/CreatedAtUtc ⇒ claim ORDER BY falls back to random Guid Id. Baseline d24af85 0/10, candidate 0/10, QA 1/8. Accepted as known flake; backlog (post-rc.2, schema change): `Sequence bigint IDENTITY` tie-breaker in OutboxDeliveries claim index/ORDER BY for deterministic FIFO.

### 2026-12-03 — W5c gate (final numbers + 1.0.0-rc.2 release prep)
- w5-report2 7688de5 + fix1 7adabf1: report-p10 final numbers @49211db (load + messaging 5 reps; standby/slow reps excluded with reasons; strict overlap rule). Independent number verification PASS (round 2 after idle-alloc source fix).
- Final measurements @49211db (100k ×3, median drain): outbox sqlserver.kafka 2,238; sqlserver.rabbitmq 1,971; postgresql.rabbitmq 2,476; mongodb.rabbitmq 2,249 msg/s; rabbitmq.e2e 11,607 (+16%); kafka.e2e 38,452 (run1 warmup 12.7k). Messaging: B2 Aster 83.2 → 70.9 µs (non-overlapping), alloc −24…−35%; B1 Aster 49.2 → 39.5 µs (overlapping ⇒ no claim). Host drift noted (StjDirect control 237–349 ns; hybrid P/E-core hypothesis).
- w5-release d2f4c1d: Version 1.0.0-rc.2; PublicAPI Unshipped → Shipped (EFCore *REMOVED* entries = declared move to Aster.Messaging.Persistence with type forward; AddAsterOutboxDispatcher moved class — source-compatible, binary-breaking vs rc.1, documented in guide 16); CHANGELOG [1.0.0-rc.2] — 2026-12-03.
- QA candidate/w5c @1099640: PASS — build 0 warn (no RS00xx); unit/arch/contract 3 TFM same counts as W5b; Unshipped empty ×18; pack 20 nupkg + 18 snupkg all 1.0.0-rc.2; package-smoke PASS (SDK 9.0.300/net8.0 floor, 11.0.100/net10.0 ceiling); frozen unchanged; verify-parity. Integration Docker: Not run this gate (no src change vs 49211db, which passed W5b QA; R10-26 known flake applies).
- Backlog post-rc.2: RabbitMQ consume still bottleneck (p50 ~4 s); recreate channel after recovery to regain ack batching; benchmark CPU affinity on hybrid CPUs; SQL outbox `Sequence` tie-breaker (R10-26); Kafka truncated-log P2; ~30 deferred NITs.

### 2026-12-03 — Phase 11 — W1 gate (`p11-w1-affinity`)
- `p11-w1-affinity` (`80ed519`, CPU topology P/E-core detection, `bench.ps1 -Affinity/-Repeat/-Seed`, `load.ps1`/LoadHarness `--affinity`) merged into `integration/aster-p6` (`f221480`).
- Verification on `candidate/p11-w1`: `dotnet build Aster.slnx -c Release` 0 warnings; `Aster.Architecture.Tests` 285/285 × 3 TFMs; `Aster.LoadHarness.Tests` 34/34; `Aster.Benchmarks.Messaging --verify-parity` PASS; `bench.ps1`/`load.ps1 -WhatIf` PASS; `PublicAPI.Shipped.txt` & frozen tests unchanged.
- Deferred NIT (W5 backlog): multi-processor-group > 64 LP physical host test / NIT.

### 2026-12-03 — Phase 11 — W2 gate
- Merged lanes into `integration/aster-p6` (`c8b4dab`):
  - `p11-inbox` (`ee4d239` → `c8b4dab`): ADR-037 fast-path `OUTPUT 1` / `ON CONFLICT DO NOTHING RETURNING 1` + `ExecuteScalarAsync` (NOCOUNT fix); independent review **APPROVED** (0 P0/0 P1/0 P2/2 NIT), report `.factory/tasks/p11-inbox-review/review.md`.
  - `p11-rabbit-conn` (`41e22e2` → `0df0611` fix1 → `c8b4dab`): ADR-038 `SeparateConsumerConnection` + ADR-035 N1 channel/batcher recreation. Independent red-team review caught P1-1 (`IsGenerationActive` TOCTOU outside `_channelOpGate`); fixed in `p11-rabbit-conn-fix1` (`0df0611`) with RED repro test `StaleDelivery_WaitingOnChannelOpGate_NeverSettlesOnAutoRecoveredOldChannel` (3/3 fail with 406 before fix → 56/56 unit + 159/2/0 RabbitMQ IT × 3 TFM after fix) + NIT-1 `DisposeAsync` order; Round 2 review **APPROVED** (0 P0/0 P1/0 P2/1 NIT), report `.factory/tasks/p11-rabbit-conn-review/review.md`.
  - `p11-stability` (`ac7fc9d`): `OutboxDelivery.Sequence` IDENTITY tie-breaker (SQL Server + PG migrations & large-table upgrade guides), Kafka `PartitionWorker` truncated-log `seekConfirmed` fix, `KafkaQueueCapacityStressTests` (`PartitionQueueCapacity=1`), and Phase 10 deferred NITs; independent red-team review **APPROVED** (0 P0/0 P1/0 P2/4 NIT), report `.factory/tasks/p11-stability-review/review.md`.
  - `p11-outbox-batch` (`e8cebbf`): ADR-036 `IOutboxBatchPublisher<TDbContext>` & `IMongoOutboxBatchPublisher` (shipped interfaces untouched), PG/Mongo `Id` tie-breaker + `ix_claim_v2` explain; independent review **APPROVED** (0 P0/0 P1/0 P2/2 NIT), report `.factory/tasks/p11-outbox-batch-review/review.md`.
- Merge reconciliations: `LoadOptions`/`LoadReporter`/`Program`/`LoadReportSummary` kept both `--affinity` and `--rabbit-separate-connections`; `PostgreSqlOutboxStore.cs` reconciled claim `ORDER BY` to `(NextAttemptAtUtc, CreatedAtUtc, Sequence/"SortSequence", Id)` (`SqlServerOutboxStore` `(NextAttemptAtUtc, CreatedAtUtc, Sequence, Id)`); `CHANGELOG.md` and `EFCore/PublicAPI.Unshipped.txt` kept both lanes.
- Section 4 QA on `candidate/p11a` (`c8b4dab`) **PASS**: `dotnet build` 0 warn; 48 non-integration runs 0 fail (`Architecture.Tests` 286/286 × 3, `LoadHarness.Tests` 50/50); `Dispatcher_StoppingCancelledDuringReschedule_*` **20/20** consecutive runs pass (closing R10-26); sequential Docker IT × 3 TFM (`RabbitMQ` 159+2 skip, `Kafka` 56+5 skip, `SqlServer` 164/170/170, `PostgreSql` 58, `MongoDb` 65, `Redis` 49+4 skip — 0 fail); `Aster.Benchmarks.Messaging` `--verify-parity` + `--job dry` (32 benchmarks) pass; `FrozenPhase35Tests` pass & `PublicAPI.Shipped.txt` unchanged; `dotnet pack` (38 files) + `package-smoke.ps1` (SDK 9.0.300/net8.0 & SDK 11.0.100/net10.0) PASS.
- Removed merged worktrees and branches (`p11-inbox`, `p11-outbox-batch`, `p11-rabbit-conn`, `p11-stability`).

### 2026-12-03 — Phase 11 — W5 (`p11-w5-rabbit-prefetch`) & Ruling `R11-01`
- `p11-w5-rabbit-prefetch` (`31e101c` → merged `4f8ac37` into `candidate/p11b`, fast-forwarded to `integration/aster-p6`):
  - Independent review **APPROVED** (`0 P0 / 0 P1 / 0 P2 / 2 NIT`), dossier `.factory/tasks/p11-w5-rabbit-prefetch-review/review.md`.
  - **[ruling] R11-01 (Default Quorum-Queue Prefetch):** Based on Step 4A `rabbitmq.e2e` measurements on `integration/aster-p6` (`12baef7`, `SeparateConsumerConnection = true`, `concurrency = 16`, 512 B payload, batch `100`): `prefetch = 64` gave `10,684.9` msg/s median (`9,139.9–11,328.7`, p50 `4,481.02` ms), `256` gave `21,106.5` msg/s (`19,277.8–21,496.3`), `512` gave `21,316.0` msg/s (`19,995.5–22,051.7`), and `1024` gave `22,156.7` msg/s median (`21,477.9–25,039.8`, p50 `197.89` ms, p99 `495.10` ms, broker peak RAM `185.1 MiB`, `0` missing, `0` duplicate). Raised default `Endpoint.PrefetchCount == null` in `RabbitMqTransportConsumer` from `Math.Clamp(Math.Max(64, concurrency * 4), 1, 65535)` to `Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)` (explicit `PrefetchCount` `1..65535` preserved). Because `R11-01` achieves `22.2k` median (`25.0k` peak) msg/s within the `20–30k` target, multi-channel per endpoint consumer is unnecessary for rc.3.
  - Also fixed `ChannelAckBatcher` `_aboveWatermarkReadyCount` drift reconciliation / flusher exit (`ChannelAckBatcher_CounterDrift_ReconcilesAndDoesNotSpinOrHangOnStop`, RED→GREEN), added `EnableRetryOnFailure()` to `SqlServerOutboxEnqueueBatchScenario`, and added sanitized inner-exception failure formatting in `Aster.LoadHarness` `Program.cs`.
- Gate 1 QA on `candidate/p11b` (`4f8ac37`) **PASS**: `dotnet build` 0 warnings; 48/48 non-integration runs 0 fail (with 1 initial parallel contention timeout on `Stop_DrainsConsumerAndFlushesAckBatch_BeforeClosingBothConnections`, passed 5/5 standalone + full re-run); RabbitMQ Docker IT `159/2/0` × 3 TFM; `Aster.Benchmarks.Messaging` `--verify-parity` & `--job dry` (32/32) pass; frozen tests unchanged vs `bbf02f4` & `PublicAPI.Shipped.txt` untouched; `dotnet pack` + `package-smoke.ps1` (SDK 9/net8 + SDK 11/net10) pass. Worktree `p11-w5-rabbit-prefetch` and branch `ai/p11-w5-rabbit-prefetch` removed.

### 2026-12-03 — Phase 11 — Step 5.4 (`p11-w5-nit`) & Ruling `R11-02`
- `candidate/p11-nit` (`8b9fd95` + Step 5.4 changes):
  - **5.4A (Redis NIT):** Reordered `RedisTransport.GetHealth()` (`RedisTransport.cs:669-677`) so `Volatile.Read(ref _authFatalError) != 0` returns `Unhealthy("auth-failed")` immediately after `LifecycleState.Stopping`, ahead of `_dlqBlockedCount`, connection/ping degradation, and `ping-stale` (`679-714`); RED→GREEN (`GetHealth_AuthFatal_TakesPrecedenceOverPingFailedAndStale` at `RedisHardeningAndFixTests.cs:1283-1306`, `50/50` × 3 TFMs); audited `RunClaimOnceAsync` (`903-963`) / `LookupDeliveryCountsAsync` (`1839-1893`) `DeliveryCount` fallback (`P2_1_LookupDeliveryCounts_RetriesByIdWhenRangeTruncated_AndMissingUsesHighestKnownNot2` at `RedisHardeningAndFixTests.cs:517-670` preserved).
  - **5.4B (MongoDB P2-B & P2-C):**
    - P2-B: `MongoOutboxStore` stores `_timeProvider` (`MongoOutboxStore.cs:25, 29-30, 44`), tracks/excludes non-UUID `_id` poison documents (`92, 136-141`), and logs a `30s` monotonic cooldown (`long.MinValue` + `Interlocked.CompareExchange`, `229-236, 263-288`) Warning EventId `3613` (`SkippedNonUuidOutboxDocumentsWarning`, `MongoLog.cs:85-89`) emitting only `{SkippedCount}` and `{CollectionName}` (never `_id`/payload), plus metadata-only remediation query (`{ _id: 1, status: 1, transportName: 1, createdAtUtc: 1 }`) in `docs/guide/14-mongodb.md:167, 212-215, 232, 234, 238` & `docs/site/articles/persistence-mongodb.md:91, 102-105, 109, 120, 122, 126` (`MongoP2HardeningUnitTests.cs:20-257`).
    - **[ruling] R11-02 (MongoDB TTL Index Mismatch Fail-Fast, EventId `3609`):** `MongoMessagingStartupValidator` (`MongoMessagingStartupValidator.cs:343-355`, `MongoLog.cs:61-65`) now fails fast (`TtlIndexDefinitionMismatch` EventId `3609` + `MessagingConfigurationException`) on TTL index (`ix_ttl_published`, `ix_ttl_processed`, `ix_ttl_completed`) key or `partialFilterExpression` mismatch even when `CreateIndexes == true` (before `collMod` at `370-380`), preventing MongoDB TTL monitor from deleting `Pending`/`Leased`/`DeadLettered` documents or `collMod` altering a misdefined TTL index; non-TTL secondary indexes (`ix_msg`, `ix_env_id`, `ix_dlq`) keep Warning `3607` (`286-303`). `MongoIntegrationTests.cs:540-664` updated accordingly (`33/33` Unit, `67/67` Docker MongoDb IT × 3 TFMs).
  - **5.4C (RabbitMQ/OutboxDispatcher NIT & Telemetry Docs):** `RabbitMqTransport.PublishBatchCore` (`RabbitMqTransport.cs:2414-2433`) evicts `_declaredExchanges` and falls through to `CreateBatchTimeoutException()` (`2673-2674`) / `TransportUnavailableException` when attempt-0 deferred refusal cannot retry (`!canRetryRefusal` on timeout/stopping), preventing false `AttemptCount` penalty in `OutboxDispatcher` (while keeping attempt-1 permanent refusal mapped to `MessagingException`, `2373, 2640`); removed `Debug.Fail` from `FinalizeBatchResults` (`2482-2494`); tightened `RabbitMqBatchRefusalUnitTests.cs:29-211` & `RabbitMqBatchTests.cs:531-533, 639-641` (`63/63` Unit × 3 TFMs, `45/45` `DispatcherConcurrencyUnitTests`, `159+2 skip` Docker RabbitMQ IT × 3 TFMs); read-only verified `OutboxDispatcher.cs:638-651, 809-821, 859-866, 1053-1066, 1212-1237, 1348-1349` (`FlushMarkBufferAsync` before `ReleaseRemainingMarkedZeroAsync` + no penalty on timeout/stopping) & `ChannelAckBatcher.cs:488-525, 682-702, 806-812` (`31e101c`); documented `aster.messaging.publish.batch_size` across both meters (`Aster.Messaging` at `MessagingTelemetry.cs:88, 94, 368` + `Aster.Messaging.Persistence` at `OutboxDispatcherTelemetry.cs:67, 74, 259`) in `docs/site/articles/observability.md:62`.
  - **5.4D (`CpuTopology.cs` >64 LP multi-group NIT):** Overflow-safe `groupCount = ((systemCount - 1) / 64) + 1` (`eng/Aster.BenchTools/CpuTopology.cs:77-99, 101-114`), cross-group hybrid & Group-1-only handling (`116-190`, `group0.Length == 0` at `141-151`, `IsGroup0Only` at `25`), `BitOperations.PopCount(kv.Value.Mask) > 1` `IsSmt` (`192-228`), `IsGroup0Only` `FormatGroup0Context` reason context in `ResolveAffinity` (`230-320`), `mask > nuint.MaxValue` 64-bit affinity mask check in `TryApplyCurrentProcessAffinity` (`359-366`), and `GROUP_AFFINITY` bounds guards in `QueryWindowsLogicalProcessorCores` (`424-448`); `CpuTopologyAndAffinityTests.cs:704-930` (`68/68` `Aster.LoadHarness.Tests`, `net10.0`).
- **Independent Review & Step 5.4 QA Gate:**
  - Independent cold-start review (`.factory/tasks/p11-w5-nit-review/review.md`) **APPROVED** (`0 P0 / 0 P1 / 2 NIT`: `NIT-1` `docs/guide/README.md:26` `EventId 3601–3612` → `3601–3613` deferred to Step 6; `NIT-2` `CpuTopology.cs:141-151, 300` synthetic empty-Group-0 `AllMask == 0` guard).
  - Step 5.4 QA (`GATE_RESULT_STEP54.md`) **PASS**: `dotnet build Aster.slnx -c Release --no-incremental` `0` warnings / `0` errors (`00:01:02.90`); 48 non-integration TFM runs `4991` passed / `0` failed / `2` skipped (`4993` total, incl. `Aster.Architecture.Tests` `286/286` × 3 TFMs); `Aster.LoadHarness.Tests` `68/68`; Docker Redis IT (`-p:TestTfmsInParallel=false`) `49+4 skip` × 3 TFMs (`147/12/0`); prior Step 5.4 Docker IT passes (`MongoDb` `67/67` × 3 TFMs, `RabbitMQ` `159+2 skip` × 3 TFMs); `23/23` frozen test files match `eng/frozen-tests.sha256` with `0` diff lines vs `bbf02f4`; `0` `PublicAPI.*.txt` changes.

### 2026-12-04 — Phase 11 Continuation — Point 1 Ruling (`R11-03`), Point 2 Deferral (`rc.4`), & Point 3 Investigation
- **[user] Phương án A ruling (frozen test update for `PublisherChannelCount` ceiling `128`):** User approved modifying **ONLY** `Config_PublisherChannelCount_OutOfRange_Throws` (`17 -> 129`, plus `128` valid) in `tests/Integration/RabbitMQ/Aster.Messaging.Transport.RabbitMQ.IntegrationTests/RabbitMqTransportTests.cs:1934-1942` and updating **ONLY** line 9 (`RabbitMqTransportTests.cs`) in `eng/frozen-tests.sha256`, while all other 22/23 frozen test files remain completely untouched vs `bbf02f4`.
- **[ruling] R11-03 (`PublisherChannelCount` ceiling raised `16 -> 128`, keeping default `Math.Clamp(Environment.ProcessorCount, 1, 16)`):**
  - Based on the 60-run randomized matrix (`artifacts/p11-step5/load/compare-wave2-pubchan/`, `Seed = 20261204`, `60/60` PASS, `0` missing / `0` duplicate, `100k` msgs, `512 B` payload, `16` producers, `16` consumer concurrency, `single` publish mode):
    - **C1 (`compare.rabbitmq.e2e.aster`, 16 concurrent publishers):** Throughput across `ch16` / `ch32` / `ch64` overlaps (`3,799.1` vs `4,055.9` vs `3,498.9` msg/s at `prefetch = 64`; `3,478.1` vs `3,671.5` vs `4,044.6` msg/s at `prefetch = 1024`), with median `p50` steady at `3.70–4.18 ms`.
    - **C2 (`compare.rabbitmq.mediator.aster`, 16 producers + 16 step-1 consumers = 32 concurrent single-publishers):** Raising `16 -> 32` increases throughput **+71.2%** (`1,996.7 -> 3,417.6` msg/s at `p64`) / **+70.5%** (`2,018.0 -> 3,440.6` msg/s at `p1024`) and cuts `p50` by **-86.8%..-92.0%** (`1,759.23 -> 232.70 ms` at `p64`; `1,513.47 -> 120.70 ms` at `p1024`), non-overlapping across all 7 metrics (`Msg/s`, `p50`, `p90`, `p99`, `Max`, `Alloc`, `Client CPU%`). Raising `32 -> 64` adds zero throughput (`3,417.6 -> 3,459.7` / `3,440.6 -> 3,407.6`) while cutting latency further (`p50` `232.70 -> 71.55 ms` at `p64`, `120.70 -> 76.16 ms` at `p1024`, non-overlapping across all 4 latency metrics).
  - **Justification:** Keep the conservative default `DefaultMaxPublisherChannelCount = 16` (`Math.Clamp(Environment.ProcessorCount, 1, 16)`) to avoid 2×–4× broker AMQP channel growth per host instance on top of `1.0.0-rc.3`'s 2× `SeparateConsumerConnection` split, while raising `MaxPublisherChannelCount` from `16` to `128` (`1..128`) so multi-hop or high-concurrency single-publish workloads can configure `PublisherChannelCount = 32` or `64` explicitly (plus `--rabbit-publisher-channels` in `Aster.LoadHarness` / `-RabbitPublisherChannels` in `eng/scripts/load.ps1`).
- **Point 2 (`rc.4` backlog deferral — single-channel `BasicPublishAsync` pipelining):**
  - Explicitly deferred to **`1.0.0-rc.4`** (NOT included in `1.0.0-rc.3`; `PublisherChannelSlot.Gate` `SemaphoreSlim(1, 1)` 1-in-flight/channel guard remains intact). Any `rc.4` implementation must pass **all 5 mandatory gates**:
    1. **RED test first** reproducing the concurrent intra-channel publish/confirm path before implementation.
    2. **Channel reset handling when multiple publishes are pending** — all pending confirms must fail/propagate properly on channel reset/shutdown and never record false confirms.
    3. **Preserve `_declaredExchanges` exchange cache correctness** (preventing regression of the Phase 10 P1 out-of-band deleted exchange / stale cache bug).
    4. **Integration test killing the RabbitMQ channel mid-publish** under concurrent in-flight publishes verifying clean recovery and zero silent loss/false confirms.
    5. **Independent concurrency review** before merge.
- **Point 3 (C1/C2 fairness & Wolverine `240`-duplicate root cause):**
  - **Fairness verification:** All three drivers (`ASTER`, `MassTransit 8.5.12`, `Wolverine 6.67.0`) enable RabbitMQ publisher confirms (`publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true`) and await per-message broker confirm on both the outer publish loop and C2's inner `Exchange2` hop. Key structural differences verified in `RabbitMQ.Client` 7.3.0 / `MassTransit.RabbitMqTransport` / `Wolverine.RabbitMQ` IL and driver sources: (a) `RabbitMQ.Client` 7.x `BasicPublishCoreAsync` releases `_confirmSemaphore` after frame write and pipelines confirm `TaskCompletionSource`s on a single channel — MassTransit (`SharedChannelContext`) and Wolverine (`RabbitMqSender`) pipeline confirms on 1 channel with no outer lock, whereas ASTER enforces 1-in-flight/slot via `SemaphoreSlim(1, 1)` across `PublisherChannelCount` channels; (b) ASTER (`ChannelAckBatcher` cumulative `multiple: true`) and MassTransit (`BasicAckAsync(multiple: false)`) ACK **after** handler execution, whereas Wolverine `.BufferedInMemory()` ACKs **before** handler execution upon enqueueing into its 10,000-slot RAM `BufferedReceiver`; (c) ASTER & Wolverine open `2` connections vs MassTransit's `1` connection.
  - **Wolverine `240`-duplicate root cause (`compare.rabbitmq.mediator.wolverine`, `Run 4: 0`, `Run 1: 64`, `Run 5: 64`, `Run 2: 48`, `Run 3: 64`):** `WolverineComparisonDrivers.cs:314-321` configures `.BufferedInMemory()`, `PreFetchCount(64)`, `ConsumerDispatchConcurrency(16)` with `DrainWaitForPrefetch` unset (`false` default). Because `.BufferedInMemory()` early-ACKs on RAM enqueue, `Queue1`'s `BufferedReceiver.QueueCount` outpaces the 16 C2 handler workers waiting on `Exchange2` confirms and crosses `Endpoint`'s default `BufferingLimits(Maximum: 1000, Restart: 500)`. Every 2 seconds, `BackPressureSweeper` triggers `ListeningAgent.MarkAsTooBusyAndStopReceivingAsync()`, calling `RabbitMqListener.StopAsync()` (`BasicCancelAsync(noWait: true)`, skipping `WaitForCancelOksAsync` and `DrainBatchedDeliveriesAsync` because `DrainWaitForPrefetch == false`) and `DisposeAsync()` (`TriggerBatch()` unawaited + immediate `IChannel.CloseAsync()`). Up to `PreFetchCount = 64` delivered-but-unacked messages (`16` dispatch loops -> `48`/`64` multiples) execute in the surviving `BufferedReceiver` while their delayed `BasicAckAsync` fails on the closed channel and RabbitMQ redelivers them once the listener restarts — producing the `4.4–6.0 s` p50 sawtooth and `240` duplicates (`0` missing). Also confirmed `connections=2 channels=3` in 3/5 C2 probes reflects RabbitMQ Management's 5-second `collect_statistics_interval` tick.

### 2026-12-04 — Phase 11 — Release Gate Repair 1 (`RabbitMqTransportConsumer` Recovery Counter Race)
- **Repair 1 (`RabbitMqTransportConsumer` recovery counter race fix):**
  - **Root cause:** Gen6 (`orchestrator_gen6/GATE_RESULT.md` Section 8.1) caught a `net8.0` failure in `KillConsumerConnection_ViaManagementApi_ZeroLoss_Zero406_AndBatchingResumesAfterRecovery` (`Expected multiple=true ack batching after recovery (before=1, after=1)`). `TriggerRecovery` previously called `_transport.RecordConsumerRecovery()` before `RecoverConsumerLoopAsync` attached the replacement `IChannel` and `ChannelAckBatcher`, allowing tests waiting on `ConsumerRecoveryCount` to publish/consume on the auto-recovered pre-reset channel (which stays on `multiple: false`) before channel reattachment completed.
  - **Fix:** Updated `RabbitMqTransportConsumer.AttachConsumerAsync` (`src/Messaging/Aster.Messaging.Transport.RabbitMQ/RabbitMqTransportConsumer.cs`) to return `Task<bool>` (`true` only when a fresh `IChannel` + `ChannelAckBatcher` are newly attached and registered; `false` on early exit/stopping/already-open channel) and moved `_transport.RecordConsumerRecovery()` from `TriggerRecovery` into `RecoverConsumerLoopAsync` inside `if (await AttachConsumerAsync(_recoveryToken).ConfigureAwait(false))` alongside `RabbitMqTransportLog.ConsumerRecovered`.
  - **Verification & Review:** Added RED→GREEN reproduction test `Recovery_ConsumerRecoveryCount_RemainsZeroUntilNewChannelAndBatcherAttached` in `tests/Unit/Aster.Messaging.Transport.RabbitMQ.Tests/RabbitMqSeparateConnectionTests.cs` (`41 ms` RED on `552767c` → GREEN), followed by `5/5` `net8.0` `KillConsumerConnection` runs and `3/3 × 3` TFM `RabbitMqSeparateConnectionIntegrationTests`. Independent cold-start review (`.factory/tasks/p11-w6-repair1-review/review.md`) **APPROVED** (`0 P0 / 0 P1 / 0 P2 / 1 NIT`).
  - **Gate sequencing:** The final `1.0.0-rc.3` release QA gate (`orchestrator_gen7/GATE_RESULT.md`) is executed sequentially on this final `integration/aster-p6` commit before local `main` fast-forward.

## Phase 12 (rc.4 → GA) — Claude điều phối, agy thi công

### 2026-12-06 — Phase 12 — Wave A merged (`p12-core-nits`, `p12-soak-chaos`, `p12-rabbit-hardening`)
- **p12-core-nits (96d167d):** core/Mongo NITs. The Mongo outbox claim now always applies `_id {$type: binData}`, and `TryBsonToGuid` requires exactly 16 bytes. Independent review APPROVED. `explain('executionStats')` on mongo:7 with 30k docs: IXSCAN `ix_claim_v2`, 100 keys and 100 docs examined per claim of 100, for both the old and new filter shapes. No COLLSCAN.
- **p12-soak-chaos (d2ec562 → fix1 5b57fcb):** soak and chaos harness (`tests/Load/**` and `eng/scripts/load.ps1` only).
  - Review 1 BLOCKED (P1): an unapproved change to `SqlServerMessagingCleanupStore.cs` with no RED test. fix1 reverted it byte-for-byte to 362a6a8 and deleted `CleanupConcurrencyTests.cs`. The investigation was moved to backlog `.factory/tasks/p12-cleanup-investigation/README.md` (needs a RED test plus PostgreSQL parity).
  - fix1 also tightened the leak thresholds: memory growth limit scaled to run length, handles checked for every run length, broker channels/connections allowed baseline + 4. Fixed container passwords were replaced with passwords generated per process.
  - Re-review APPROVED: 0 P0/P1/P2, 6 NIT.
- **p12-rabbit-hardening (f31ed0c → fix1 211cca5 → fix2 d404429 → merge b71bcf5):** handling of publish-connection blocked/unavailable states, a memory budget for prefetch, and health reporting `Degraded "durable-consumer-paused"`.
  - Review 1 BLOCKED with 2 P1. First, consumers stayed paused forever after recovery when `SeparateConsumerConnection=false`. Second, the default prefetch dropped from 1024 to 16.
  - fix1 closed both P1. The prefetch default is now `Max(Min(R11-01 default, memCap), concurrency)`.
  - Re-review 1 raised 3 P2, and fix2 closed all three:
    - P2-A: the nack-requeue branch only fires for exceptions that carry this transport instance's origin token. A foreign `TransportUnavailableException` follows the rc.3 DLQ path.
    - P2-B: only broker confirm timeouts recorded after a slot is acquired pause consumers, and a batch records at most once.
    - P2-C: the blocked flag is cleared or reconciled during the `Starting` state.
  - Re-review 2 APPROVED: 0 P0/P1, 3 NIT (2 timing-sensitive slot-gate tests, `System.Object` marker rendering, exception type when a batch stops midway).
  - The harness conflict on `--prefetch` was resolved by agy. Both `auto` and a number set `PrefetchSpecified`.
- **QA on b71bcf5 (by Claude agents):**
  - Clean build `--no-incremental`: 0 warnings / 0 errors.
  - Frozen tests: 23/23 SHA256 match.
  - `PublicAPI.Shipped.txt`: unchanged vs 362a6a8.
  - Unit tests: all projects on net8/net10/net11 with 0 failures. RabbitMQ unit 126, Messaging 441/440, Kafka 238, Architecture 286, LoadHarness 118, Contract 65.
  - Docker integration tests, per TFM:

    | Suite | Passed | Skipped | Failed | Disruptive |
    |---|---|---|---|---|
    | RabbitMQ | 156 | 2 | 0 | 7/7 |
    | Kafka | 51 | 5 | 0 | 5/5 |
    | SqlServer | 164 (net8) / 170 | — | 0 | — |
    | PostgreSql | 58 | — | 0 | — |
    | Redis | 49 | 4 | 0 | — |
    | MongoDb | 68 | — | 0 | — |
- **Deferred:**
  - Performance P2-D: at low concurrency the default prefetch is below rc.3's (budget 256 MiB / max message 16 MiB, so prefetch is 16 when concurrency ≤ 16). To be decided in the Phase 12 measurement window (rabbitmq.e2e 5x).
  - Soak/chaos NITs: no latency-drift gate; `ChaosMaxDuplicateRatio` default 0.50 should be ≤ 0.05; chaos runner failure paths lack tests; chaos event notes are not masked.
  - The 1h soak and full chaos matrix have not been run yet (measurement window).

### 2026-12-06 — Phase 12 — Wave B3 merged (`p12-perf-baseline`)
- **Scope:** `eng/scripts/perf-compare.ps1`, `.github/workflows/perf.yml` (file only, not pushed), `docs/benchmarks/README.md`, `PerfCompareScriptTests`. No changes to `src/` or to frozen tests.
- **Rules:** a regression requires that the min–max ranges do not overlap AND that the median delta exceeds the threshold (5% micro / 10% load). If `Baseline_StjDirect` drifts more than ±20%, the result is INVALID.
- **Exit codes:**

  | Exit | Meaning | Includes |
  |---|---|---|
  | 0 | PASS | |
  | 1 | REGRESSION | |
  | 2 | INVALID | benchmark or scenario missing from the candidate (unless `-AllowMissing`); load status outside the allowlist |
  | 3 | tooling error | binding or input errors |

  The workflow never promotes the baseline on exit 2 or 3, and a scheduled run never auto-bootstraps a baseline.
- **Review history:**
  - Review 1: BLOCKED by P1, because a missing benchmark or scenario produced PASS.
  - fix1 (65f9ba3): re-review APPROVED, but raised P2s: a bind error exited 1 and could promote the baseline; a threshold of `5,5` was parsed as 55.
  - fix2 (ce7ebb8): Coordinator verified that `abc`, `5000`, `5,5` and `-Action Foo` all exit 3. LoadHarness.Tests: 173/173.
- **Deferred NIT:** a scheduled run with no baseline only emits a warning and stays green.

### 2026-12-06 — Phase 12 — P1 fix merged (`p12-cleanup-fix`): SQL Server outbox cleanup phantom delete
- **Root cause.** Found by an independent Claude root-cause investigation and reproduced 3/3 on SQL Server 2022 CU20 with the raw production SQL. Repro scripts are in `.factory/tasks/p12-cleanup-fix/repro/`.
  - Conditions: READ COMMITTED with RCSI OFF, and `@batch=5000` (the allowed maximum).
  - The optimizer builds the `NOT EXISTS` side as an Eager Index Spool, or as a Hash Right Anti Semi Join, before it scans `OutboxMessages`.
  - If a message and its Status=0 delivery commit after the spool is built, the message qualifies and is deleted. The delivery is then deleted by cascade, so the unpublished message is lost silently.
  - Not affected: RCSI ON, PostgreSQL (MVCC + SKIP LOCKED), MongoDB.
- **Fix (agy, c6f3c39).** No table hints.
  1. First statement: `SET NOCOUNT ON`, then `INSERT @candidates` using the unchanged predicates.
  2. Second statement: `DELETE ... JOIN @candidates WHERE NOT EXISTS(...)`, which rechecks every candidate.
  - Why the recheck is correct for any plan: message and deliveries are inserted atomically, no delivery is ever added to an existing message, and Status 2 is terminal.
  - Guard (A) `CreatedAtUtc < @cutoff` was deliberately omitted. Reasons: the app clock and the DB clock can differ, and `age = 0` is allowed.
- **Tests.**
  - RED race IT with a lock-wait sync and a plan precondition: 2/4 failed on the old store and pass with the fix.
  - fix1 (8778650) added a deterministic recheck-only IT, `Step2RecheckAlone`. It covers the review P2-1 finding that removing (B) was not caught by the race tests.
  - `CleanupSqlInvariantUnitTests` moved to `EFCore.Tests`, so the CI unit job now runs it. This required a new `InternalsVisibleTo` entry for that test project.
- **Review.** Independent review APPROVED: 0 P0, 0 P1.
  - Mutation without `SET NOCOUNT ON`: 6 tests fail.
  - SqlServer IT on net10.0: 175/175. PostgreSql IT on net10.0: 58/58.
  - The Coordinator re-ran the recheck mutation: `Step2RecheckAlone` FAILED. With the code restored, the `~Cleanup` tests pass 30/30 on net10.0.
  - Integration build after merge: 0 warnings.

### 2026-12-07 — Phase 12 Wave B1 merged: RabbitMQ publisher-confirm pipelining (ADR-040)
- **Scope.** Lane `ai/p12-rabbit-pipelining` (agy; base, cont, cont2, cont3, fix1 bb028c0, fix2 c52b5a7), merged `--no-ff` at 80956dc via `candidate/p12-b1`.
  - Per-channel `InFlightGate` (`MaxInFlightPublishesPerChannel`, default 128, range 1..4096) plus a `WriteGate` released before awaiting the confirm.
  - `ChannelSessionState` with a per-channel shutdown CTS; CAS `ResetChannelIfCurrentAsync`.
- **Review round 1: BLOCKED, P1.** A channel-level refusal after wire dispatch retried siblings that had already been routed, so the library itself created duplicates.
  - fix1: after `basicPublishInvoked`, retry only when the refusal is attributable to this publish (exchange + vhost match via `IsChannelLevelRefusalForPublish`). Otherwise throw `TransportUnavailableException` with the origin marker.
  - fix1: the fake broker now routes on frame receipt; the batch records a confirm timeout at most once.
  - fix1: the ITs count deliveries per message id; the kill ITs are marked Disruptive.
- **Review round 2: APPROVED,** 0 P0 / 0 P1.
  - RED on dc0dc40: 8/11 new tests fail.
  - fix2: Harvest now prefers the timeout classification when the batch timed out (flaky test from 5/40 failures to 0/40, Coordinator stress run); the two-exchange IT now asserts the refusal actually happened.
  - Accepted residual risk (P2-B): an out-of-band exchange delete inside a ~confirm-RTT window can duplicate an already routed same-exchange publish. Documented in ADR-040 and known-limitations.
- **QA on candidate (80956dc).**
  - Build: 0 warnings. Frozen tests 23/23. `PublicAPI.Shipped` unchanged since 362a6a8.
  - Unit tests all pass on 3 TFMs (RabbitMQ 168, Messaging 441/440, Kafka 238, Architecture 286, ...).
  - Docker × 3 TFMs:
    - RabbitMQ: 160 passed / 2 skipped, plus Disruptive 9/9.
    - Kafka: 51 passed / 5 skipped, plus Disruptive 5/5.
    - SqlServer: 169 (net8.0) / 175.
    - PostgreSql: 58.
    - Redis: 49 passed / 4 skipped.
    - Mongo: 68.

### 2026-12-07 — Phase 12 Wave B2 merged: Dapper persistence (ADR-039)
- **Scope.** Lane `ai/p12-dapper` (agy; base, cont–cont5, fix1 fc7b1ce, integration sync 1afe118, fix2 85ecf10), merged `--no-ff` at a844bc8 via `candidate/p12-b2`.
- **New packages:** `Aster.Messaging.Persistence.Dapper`, `.Dapper.SqlServer`, `.Dapper.PostgreSql`.
  - Atomic outbox on the caller's `DbConnection`/`DbTransaction`.
  - Bulk paths: `SqlBulkCopy` (`KeepNulls|CheckConstraints`) and Npgsql `COPY BINARY`.
  - Schema parity with the EF stores; inbox dedupe; saga store; cleanup (two-step recheck pattern).
  - No Dapper Plus.
- **Review round 1: BLOCKED, P1-1.** Batch delivery Ids had 24 random bits, so PK collisions were possible under load.
- **fix1:**
  - Ids now carry 48 random bits plus a 13-bit sub-ordinal, encoded in both Guid and SqlGuid order (needed so FIFO survives `ColumnOrderHints`).
  - Enqueue writes are savepoint-guarded.
  - Wrapped connections fall back to the multi-row path.
  - `ConsumerName` is validated at startup instead of being truncated.
  - The `Pkcs` transitive pin is justified in ADR-039 (NU1902/NU1903 on the SqlClient graph).
- **Review round 2: APPROVED** with a new P2-A: the savepoint name was reused across calls, so a pre-send cancel could roll back to an earlier enqueue (silent loss).
- **fix2:** per-call unique savepoint names; PG single enqueue reduced to one command.
- **Review round 3: APPROVED,** 0 P0 / 0 P1 / 0 P2.
- **Backlog NITs:**
  - Add an `XACT_ABORT ON` cancel IT, or document the behaviour.
  - Remove the dead `savepointCreated` variable.
  - Drop error 3708 from the rollback filter.
  - Fix the CHANGELOG byte range.
  - Document "ambiguous on cancel" for PG.
- **QA on candidate (a844bc8).**
  - Build: 0 warnings. Frozen tests 23/23. Existing `PublicAPI.Shipped` unchanged; the 3 new Dapper Shipped files are header-only.
  - Unit tests all pass on 3 TFMs (Architecture 304, Dapper 50, Messaging 441/440, RabbitMQ 168, Kafka 238, ...).
  - Docker × 3 TFMs:
    - Dapper SqlServer 32; Dapper PostgreSql 30.
    - EF SqlServer 169 (net8.0) / 175; EF PostgreSql 58.
    - RabbitMQ: 160 passed / 2 skipped, plus Disruptive 9/9.
    - Kafka: 51 passed / 5 skipped, plus Disruptive 5/5.
    - Redis: 49 passed / 4 skipped.
    - Mongo: 68.
  - Persistence benchmark `--verify-parity` passes.

### Phase 12 — Wave C: Dapper perf + GA API naming merged (2026-12-07)
- **p12-dapper-perf** (90fa4da, `--no-ff`): O(n) `SqlParameterList`/`NpgsqlParameterList`, constant SQL text (plan cache 200 → 1 plan for 200 single enqueues), savepoint merged into the insert batch (3 → 2 round trips; multi-row 16/31/64 msgs −35–38%), PG late-OCE vs merged RELEASE fixed (separate RELEASE, probe-before-rollback at chunk 0), SQL Server `SET XACT_ABORT OFF` scoped via `sp_executesql` in `RollbackSavepointSql`. `BulkInsertThreshold` stays 32 (measured). Review: 3 rounds, final 0 P0/P1/P2, 2 NIT (carried to rc.4 prep). QA: build 0 warn, Dapper unit 59×3, SqlServer IT 35×3, PG IT 31×3, Arch 304.
- **p12-ga-api** (4cfc133, ff): `AddAsterSqlServerMessagingSchema` + `AsterSqlServerMessagingSchemaMigrator` (old names `[Obsolete]`, removed in 2.0); DbContext type name **kept** `AsterMessagingSchemaDbContext` (renaming would break existing `[DbContext]`/migration history) — documented; RabbitMQ `RabbitMqStartupConnectMode` + `ConnectMode` (old `StartupConnectMode` property/enum obsolete; a property cannot share the old name with a new type, hence `ConnectMode`), `MaxMessageBytes` (old `MaxMessageSizeBytes` obsolete alias); XML defaults for Redis/Kafka/`EndpointDefinition.PrefetchCount`; naming conventions in api-review-checklist; prefetch/Dapper NITs. Review APPROVED 0 P0/P1: PublicAPI.Shipped diff empty, frozen SQL ITs still calling old names 177/177, RabbitMQ IT 163/2 skip, pack+validation 7/7.
- **[ruling]** NIT-1 (`ConnectMode` vs Kafka/Redis `StartupConnectMode`): unavoidable until 2.0; fix CHANGELOG wording ("matching" is wrong) + record 2.0 plan in checklist — rc.4 prep. NIT-6: set `PackageValidationBaselineVersion=1.0.0-rc.3` in rc.4 prep so ApiCompat checks against the shipped package. NIT-3: add after-Start() tests for the obsolete aliases.

### Phase 12 — Wave C: outbox SQL Server merged (2026-12-07)
- **p12-outbox-sqlserver** (d650c63, `--no-ff`; 342cbbf → fix1 ee23c59 → fix2 47a583d). Root cause from the SQL soak RCA: random insert position of UUIDv7 in SQL Server's clustered PK (SqlGuid compares bytes 10–15 first) + single-shot 5 s `MarkPublishedBatch` ⇒ throughput collapse + duplicates in multiples of 100.
  - `SqlServerOutboxIdGenerator` (EF + Dapper SQL Server; PG/Mongo keep v7): ms + 14-bit counter in SqlGuid-significant bytes, 60 random bits, RFC 9562 v8/variant, CAS-monotonic across threads, clock-backwards safe. Selected by dialect/provider name; no env/config reads in src.
  - Mark-published retry: per-attempt timeout = `CompletionTimeout` (5 s), lease budget gates only new attempts; transient = `DbException.IsTransient` / `SqlState` / timeouts; `mark_outcome_unknown` outcome (EventIds 3066/3067) when a prior attempt's result is unknown.
  - Permits released before mark flush (native-batch + key-lane); deferred failures keep attempt accounting. Trade-off documented in ADR-041 (under flaky SQL other lanes keep publishing; concurrent mark ops bounded by worker count).
  - Harness: SQL memory 1536, short retention via internal-only override (not bindable), hosted cleanup restored, Kafka/Redis soak defaults restored, A/B id-mode switch harness-only.
  - Evidence (15 min soak A/B, same config, ee23c59): legacy UUIDv7 742 msg/s, 13 cleanup deadlocks, FAIL (RSS) vs new 1,015 msg/s (+37%), 0 deadlocks, PASS; PK_OutboxMessages pages 88.7k vs ~half. 8-writer IT: logical fragmentation ~48% vs ~99%, page density/count comparable (not better).
  - Reviews: 3 rounds, final 0 P0/P1. Carried to rc.4 prep: 8-writer IT rename (`LowerLogicalFragmentation…AtComparablePageDensity`) + `:96` uses `legacyDelStats` + page-count parity assert; NITs N1–N4 (shutdown failure handling comments, per-item try/catch in failure flush, DynamicDependency trim note).
  - QA after merge: build 0 warn; Messaging 441, EFCore 121, Dapper 65, RabbitMQ 244, Arch 304 (net10); frozen hashes 0 mismatch.

### Phase 12 — rc.4 prep merged (2026-12-07)
- **p12-rc4-prep** (98e1b15, ff): version 1.0.0-rc.4; PublicAPI Unshipped → Shipped (21 projects, union check exact); CHANGELOG rc.4 (perf figures deferred to report-p12); migration guide rc.3 → rc.4; carried fixes (8-writer IT honest name + `legacyDelStats` + page-count parity; deferred-failure flush per-item isolation EventId 3068; obsolete-alias after-Start tests; ConnectMode wording).
- ApiCompat vs rc.3: baseline property left commented (rc.3 not on a reachable feed; no network deps). Offline check with `PackageValidationBaselinePath` against the 20 rc.3 nupkgs in `artifacts/`: 18/18 runtime packages 0 diagnostics, negative control fails as expected. **Gotcha:** delete `obj/**/Microsoft.NET.ApiCompat.ValidatePackage.semaphore` before re-packing or validation is silently skipped. 3 new Dapper packages have no baseline.
- Review APPROVED 0 P0/P1. Backlog (post-rc.4, docs/NIT): `lease_lost` semantics for completion-write failures (redefine in observability.md or new `completion_failed` tag); key-lane deferred-failure isolation parity (`OutboxDispatcher.cs:1146`); release-process baseline note (offline procedure + semaphore gotcha, per-project baseline); trimming comment `:1645` (full trim default since .NET 7); CHANGELOG 3068 bullet placement + prefetch "Restored" wording; outbox-inbox.md EventId range 3060–3068; Vietnamese rc.4 upgrade guide.

### Phase 12 — 1.0.0-rc.4 released to `main` (2026-12-07, local only)
- **Confirmation measurement** (`776fa8b`, `artifacts/p12-rc4-measure/`), report `docs/benchmarks/report-p12.md` (f019aa9): RabbitMQ default prefetch 28,654 msg/s (6.0× rc.3); C2 3,928 msg/s (+31% MassTransit, +12% Wolverine, 0 dup); Dapper vs EF PG drain 2.19×, SQL inbox +36.5%, SQL drain parity; enqueue BDN 4.0× / 11.7×; no code regression (Mediator +5.27% flag = host drift, Mediator src unchanged since rc.3; Mapping rc.3 vs rc.4 interleaved: no regression).
- **[ruling] SQL soak at 1536 MB:** 3/4 early failures (701/596) ruled environment — RCA found no code cause in `ee23c59..776fa8b`; decisive A/B at 1536 MB: ee23c59 PASS, 776fa8b PASS. Official 15-min soak recorded at 1280 MB as a deviation. Backlog: harness default 1280 MB or larger container; classify SQL 701/8645 as transient for mark retry (P2); ≥ 1 h SQL soak before GA (RSS slope 12.4 %/h over 15 min inconclusive).
- **Release QA (f019aa9) GO:** build (`AsterReleaseBuild=true`) 0 warn; all unit ×3 TFM 0 fail; Arch 304×3; Contract 65×3; Parity 26×3; frozen 23/23; ITs net10 SqlServer EF 179, Dapper SQL 36, PG EF 58, Dapper PG 31, Mongo 68, RabbitMQ 163/2 skip, Kafka 51/5 skip, Redis 49/4 skip, Disruptive RabbitMQ 9 + Kafka 5; pack 23 nupkg + 21 snupkg all 1.0.0-rc.4; package-smoke PASS (SDK 9.0.300 floor, 11.0.100 ceiling); ApiCompat vs rc.3 20/20 0 diagnostics. Not run: ITs on net8/net11, Ubuntu leg, DocFX, SBOM.
- `main` fast-forwarded 362a6a8 → this commit. No push, no tag, no publish. Open before GA: package ID/trademark decision, repository URL (nuspec has no url), ≥1 h SQL soak, backlog NITs.

### Phase 13 — GA backlog merged (2026-12-07)
- **IT net8/net11 on rc.4 (f43d684):** 24 runs, 0 fail — SqlServer EF 173 (net8) / 179 (net11), PG EF 58, Mongo 68, Redis 49/4 skip, RabbitMQ 163/2 skip, Kafka 51/5 skip; Disruptive RabbitMQ 9 + Kafka 5 on both TFMs. Closes the rc.4 gate gap.
- **p13-ga-backlog** (461cd0a, ff; first agy run killed as "hung" — later found the watcher mis-detected agy-shell test runs; continuation finished on the same files): outcome `completion_failed` (completion write threw / exhausted retries) vs `lease_lost` (token ownership lost) vs `mark_outcome_unknown`; key-lane deferred-failure isolation parity (host-shutdown OCE rethrown); transient SQL 701/802/8645/8651 + PG 53200/53300; trimming comment; EventIds documented unique per logger category (2001–2003 Messaging vs Persistence, 3201 EFCore vs Mongo kept — no renumbering) + `EventIdUniquenessTests`; harness SQL default 1280 MB, `rabbitmq.e2e` omitted `--prefetch` = library default; docs (ApiCompat offline procedure + semaphore gotcha, CHANGELOG rc.4 wording, outbox-inbox EventId range, Vietnamese rc.3→rc.4 guide, benchmarks index order, ConnectMode 2.0 plan). No public API change; release build (`AsterReleaseBuild=true`) OK.
- Review APPROVED 0 P0/P1 (build 0 warn ×2 modes; Arch 307×3; Messaging/EFCore 151/Dapper/RabbitMQ ×3; LoadHarness 186; EF SqlServer IT 179; Dapper SqlServer IT 36; RabbitMQ IT 163/2). Carried to p13-ga-backlog-fix1: partial-commit batch mark retry mislabelled `lease_lost`; `load.ps1 -Smoke` forces prefetch 16 on soak/chaos; guide 19 Dapper.SqlServer wording + tech-design-p10 `lease_lost` text; sequential-path completion failures untagged (doc scope); telemetry `using` in tests; EventId scanner multi-line/positional.
- **p13-ga-backlog-fix1** (1520476, ff): partial-commit batch-mark retry → `mark_outcome_unknown` (defensive; dispatcher flushes ≤ 100 so built-in stores never split — CHANGELOG wording corrected by Coordinator); sequential/Step 2 completion failures tagged `completion_failed` (catch-record-rethrow, host OCE excluded); `load.ps1` prefetch only when user-specified for soak/chaos; docs (guide 19, tech-design-p10, observability scope); telemetry `using`; EventId scanner multi-line/positional. Review APPROVED 0 P0/P1 (EFCore 158×3, Arch 308×3, Messaging 441, Dapper 65). Backlog NIT: pin scanner count ≥ 151; exactly-once metric asserts + host-shutdown case in sequential tests; `load.ps1` help text.
- **1 h SQL outbox soak** (240d184, 500 msg/s, SQL 1280 MB): PASSED, 1,789,139 msgs, 0 missing/0 dup, 0 deadlocks/mark failures; RSS 153.9 → 164.2 → 156.0 MiB, slope −0.68 %/h (last 30 min −14.3 %/h) ⇒ **[ruling] warm-up plateau, not a leak** (closes rc.4 open item). Tail p99 29 s coincided with concurrent `dotnet build` windows in the first 20 min; clean last 40 min steady — quiet-host rerun for tail latency is a nice-to-have. Appendix in report-p12.md.
- **p13-nits** (7286c74, ff): EventId scanner pinned (≥ 151 + independent single-line baseline subset); sequential/Step 2 `completion_failed` exactly-once asserts + host-shutdown theory (no outcome metric, item stays leased) documented in observability.md; `load.ps1` help text; 3068 exact outcome counts; telemetry `using` (38/38); soak harness per-10-min latency windows (p50/p99 per window; total histogram unchanged). Tests/harness/docs only — no `src/` change. Review APPROVED 0 P0/P1 (EFCore 164×3, Arch 308×9, LoadHarness 189, Messaging 441; new tests 10× loop no flakes). Backlog NIT: add non-shutdown CompletionTimeout OCE → `completion_failed` case (mutation guard for `when` filter); soak window column label "measured elapsed"; boundary test at exactly 600 s; EventId pin must be adjusted if dapper-alloc removes a `[LoggerMessage]`.
- **p13-dapper-alloc** (4dc34cf + fix1 cd16b2e, merged --no-ff 6221fa2): profiling-driven Dapper persistence optimisation. Allocation breakdown of the 8.3 KB single enqueue (SQL build + schema validation + savepoint string 5.4 KB, parameter list 2.8 KB, Dapper dispatch 2 KB). Hot paths moved to raw `DbCommand`/`DbDataReader` where BDN showed ≥ 15 % time or ≥ 30 % alloc win: single enqueue, Claim (ordinal reader), MarkPublishedBatch (cached buckets 8/32/128/500, `Guid.Empty` padding excluded), inbox check/insert (PK-only duplicate suppression kept), Reschedule. Cold paths (DDL, cleanup, admin, sagas, MarkPublished/MarkDeadLettered/ReleaseLease, multi-chunk fallbacks) stay on Dapper. Schema SQL caches (bounded 128, validated before composition), `ResolveDestination` cache (1024), parameter-array pooling only for unwrapped `SqlConnection`/`NpgsqlConnection` with scrub + detach on return. Agy ShortRun: SQL Server provider single enqueue 1,969 ns/8,344 B → 713 ns/~2.1 KB; Claim100 −59 %/−50 %; MarkPublishedBatch100 −38…−52 %; inbox/reschedule −66…−74 %. No public API change, no new deps.
- Review round 1 APPROVED 0 P0/P1 but **[ruling] fix before merge** for data-integrity NITs: pooled array double-return if `Dispose` throws; PG 64-slot savepoint name ring could `ROLLBACK TO` a stale same-named savepoint after a swallowed rollback failure (silently discarding caller work). Fix1: single `ReleaseAndDispose` ownership per path; PG savepoints unique per call (shared 48-bit counter; PG single enqueue 1,944 B → 3.56 KB accepted — correctness over bytes); tests for Dispose-throws (7 paths × 2 providers), pending-execute early-return (8 × 2), OCE instance/token preserved, explicit `NpgsqlDbType` on all pooled params + two-`NpgsqlDataSource` IT; double-fault PG IT. Re-review APPROVED 0 P0/P1; mutations (double-return, early return, ring reuse) all caught. Evidence: build 0 warn; Dapper unit 78×3; Arch 308×3; Dapper SqlServer IT 36×3; Dapper PostgreSql IT 33×3; frozen 23/23.
- Backlog (P2): test-only `testPool` parameter in internal hot-path signatures; dead `isNative` (PostgreSqlHotPath MarkPublishedBatch); PG enqueue could regain ~1.6 KB via `NpgsqlBatch` (separate SAVEPOINT/RELEASE commands + constant INSERT text); verify Npgsql type-info caching across data sources with different type plugins.
- **Confirmation A/B rc.4 vs p13 (537e464)**, same session, ×3 interleaved, A4 drift +2.3 %: BDN client-side confirmed (non-overlapping) — SQL single enqueue 1,784 ns/8,344 B → 677 ns/2,176 B; PG single enqueue 983 ns/8,960 B → 599 ns/3,648 B; Claim100 −58…−59 %; MarkPublishedBatch100 −46…−47 %; inbox/reschedule −64…−77 %. Batch64 rows within noise (agy's −38 % was a noisy "before"). Real DB (LoadHarness ×3): throughput parity on SQL drain / PG drain / SQL inbox (client wins hidden by DB round trips); alloc/msg PG drain −5.2 %, inbox −11.7 %, **SQL drain +7.9 % (+865 B/msg) — regression**. One rc.4-side SQL 701 at 1280 MB (rerun passed; environmental, confirms container margin).
- **Root cause (root-cause-investigator, measured on real SQL Server + SqlClient 6.1.7, real code of both commits):** p13 claim used `ExecuteReaderAsync()` default behaviour + `ReadAsync`; with `nvarchar(max)` Payload/Headers SqlClient buffers the whole row (~+1 B per payload byte + ~1 KB/row). rc.4/Dapper used `SequentialAccess`. Pool misses and bucket padding refuted.
- **p13-claim-seqaccess** (9e815df, ff; first launch hit agy 5-hour quota, relaunched after reset): claim reader `SequentialAccess | SingleResult`; shared row mapper rewritten to read ordinals 0→17 strictly ascending (`IsDBNull(i)` then `Get*(i)`, sentinel early-exit). Re-measured (real SQL Server, 300×2): payload ~500 chars 3,939 (rc.4) / 4,815 (p13) / **3,249** B/msg (fix); payload 2,000 + 5 headers 10,756 / 15,606 / **10,065**. PG unchanged (±13 B). Review APPROVED 0 P0/P1: Dapper unit 80×3, Arch 308×3, Dapper SqlServer IT 38×3, PG IT 33 net10/net8; mutations (column order swap, old mapper under SequentialAccess, Default behaviour vs allocation guard) all caught. Backlog NIT: sync `GetString` on PLP columns blocks under SequentialAccess (same as rc.4) — measure `GetFieldValueAsync<string>` for cols 10/11; allocation-guard IT margin ~10–23 % (may need retune on SqlClient upgrades); align allocation numbers in test comment/handoff.
- **SQL drain A/B rerun after claim fix (75f111b vs rc.4, ×3 interleaved, A4 no drift):** Dapper alloc/msg 10,978 → **10,267 (−6.5 %, non-overlapping)**; throughput 3,376.7 → 3,408.3 msg/s (noise); EF control flat; inbox 20 % dup 23,353 B/msg (unchanged vs 537e464, −11.7 % vs rc.4). Regression closed. Official write-up `docs/benchmarks/report-p13.md`; CHANGELOG `[Unreleased]` measured-impact replaced with confirmed DefaultJob/LoadHarness numbers (agy ShortRun figures superseded).
- **p13-package-metadata** (ce7166a, ff): NuGet metadata before first publish — repository/project URL https://github.com/daoquan99/AsterPackages, `PublishRepositoryUrl` + built-in SourceLink (no new PackageReference; deterministic `/_/` paths only when `CI`/`GITHUB_ACTIONS`), `EmbedUntrackedSources`, icon `eng/branding/icon.png` (aster flower, 128 px + 512 px source), per-package README with absolute GitHub links, family tags, `PackageMetadataTests`, package-smoke metadata assertions for all 23 packages. Review APPROVED 0 P0/P1 (build 0 warn; Arch 337×3; pack 23 nupkg inspected; package-smoke floor SDK 9.0.300 + ceiling 11.0.100 PASS). Carried to rc.5: publish only from pushed `main`/CI (commit in nuspec must exist on GitHub); fork RepositoryUrl doc vs smoke hard-coded URL; README status wording; **net11.0 dependency group of Aster.Mediator lacks Microsoft.Extensions.DependencyInjection.Abstractions (pre-existing; verify with a net11 consumer before GA)**; link-regex gaps (NIT).
- User decisions 2026-12-08: keep `Aster.*` IDs, no trademark filing now; NuGet organization `AsterPackages`; Trusted Publishing policy `aster-github-release` active on nuget.org (owner AsterPackages, scope push new packages+versions, glob `Aster.*`, repo daoquan99/AsterPackages, workflow `release.yml`, environment `nuget-release`).
- **p13-rc5** (2224ee5) + **p13-rc5-fix1** (f9fa3ce): cut `1.0.0-rc.5` (CHANGELOG `[1.0.0-rc.5] - 2026-12-08`, README final project name, org `AsterPackages`); `release.yml` publish → NuGet Trusted Publishing (OIDC, `NuGet/login@8d19675` v1.2.0 verified via ls-remote + action.yml, `vars.NUGET_USER`, `id-token: write` only on publish job, no `NUGET_API_KEY`, inputs.version == props `<Version>` guard, sparse checkout `persist-credentials: false`, nupkg+snupkg verified vs SHA256SUMS and SPDX SBOM fail-closed); package-smoke reads URLs from props; runbook for partial-push recovery. net11 empty dependency group of Aster.Mediator = SDK package pruning (M.E.DI.Abstractions in Microsoft.NETCore.App 11), verified with net11 consumers — not a bug. ApiCompat vs rc.4 not run (rc.4 never published; PublicAPI files unchanged). Review APPROVED 0 P0/P1; Coordinator verification on fix1: build 0 warn, Arch 352×3, real `sbom.ps1` (23 nupkg + 21 snupkg), workflow checksum step run locally + tamper caught, 3 workflow mutations each caught by tests. QA GO on rc5: unit ×3 TFMs 0 fail, Arch 340×3, integration net10 SqlServer EF 179, PG EF 58, Mongo 68, Redis 49 (4 skip), RabbitMQ 172 (2 skip), Kafka 56 (5 skip), Dapper SqlServer 38, Dapper PG 33 (earlier RabbitMQ 163 / Kafka 51 figures were stale; no integration tests changed since 5311114), pack 23 nupkg + 21 snupkg rc.5, package-smoke PASS.
- Merge with GitHub `main` 58314e4 ("version 1", user set `<Version>1.0.0`): resolved to `1.0.0-rc.5` per agreed plan (rc.5 trial publish first, then 1.0.0).
- **p13-ga100** (b6ab550): maintainer decision 2026-12-08 — release directly as **`1.0.0`** (no rc.5 publish). Version + all current-version pins/install snippets (no `--prerelease`), CHANGELOG `[1.0.0] - 2026-12-08`, README GA/SemVer status, migration guide rc.4→1.0.0. Coordinator verification: build 0 warn, Arch 353×3, package-smoke PASS (Aster=1.0.0, SDK 9.0.300 + 11.0.100). Code identical to QA-GO rc.5 except version strings. Post-publish follow-ups: `PackageValidationBaselineVersion` 1.0.0, optional author signing.
- **CI test stabilisation after first GitHub Actions runs (1.0.0 release blocked by `build-test`)** — lanes p13-ci-perfcompare(+cont1), p13-ci-linux(+cont1), p13-ci-flakes, p13-ci-linux-flakes(+cont1), p13-ci-kafka-stress, p13-ci-rmq-chunk; **test/harness-only, 0 changes in src/, PublicAPI, frozen tests, tests/Shared**. Root causes (root-cause-investigator, all class A = test-side): pwsh child-process hang (no -NonInteractive/stdin) + empty-arg validation in perf-compare.ps1; fake TimeProvider without `TimestampFrequency` (100× error on Linux where Stopwatch.Frequency=1e9); wall-clock upper bounds too tight for CI runners; Redis background trim/cleanup loops counted in route-cache probes; fake-time driver step race in dispatcher test; RabbitMQ tests releasing waiter before contenders / `Task.Delay(15)` as sync; Kafka fakes not purging prefetched records on seek (librdkafka does), poll-thread resume trap; Kafka randomized stress legacy worker-thread-seek mode (`seekWithCompletion=null`, never used in production) allowing benign consecutive duplicate stores — exact contiguity kept for production queued-seek mode. No product bug found (no lost record, offset skip/regression, or duplicate beyond at-least-once; ADR-040 semantics confirmed). Verification: Linux `mcr.microsoft.com/dotnet/sdk:11.0` (DOTNET_ROLL_FORWARD=Major) Coordinator run at c354800: build 0 warn, CI command 3/3 exit 0 (51/51 assemblies, 6,467 passed); lane: Linux 5/5, Windows 3/3. A transient NETSDK1022 duplicate-Compile error in one container build (bind mount during a network switch) did not reproduce after `git clean`.
