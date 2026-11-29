# ASTER — Tasks & wave Pha 6–9

Thiết kế: [tech-design-p6-p9.md](tech-design-p6-p9.md) · Test: [test-plan-p6-p9.md](test-plan-p6-p9.md) · PRD: [prd-p6-p9.md](prd-p6-p9.md).
Mỗi wave chạy tối đa **3 lane song song**. Trong một wave, mỗi file dùng chung chỉ có **một** owner. **Coordinator** sở hữu toàn bộ scaffolding: mọi `*.csproj`, `Aster.slnx`, `Directory.Packages.props`, `Directory.Build.props/.targets`, `.config/dotnet-tools.json`, `.github/workflows/*`, và khung `PublicAPI.*.txt` khi tạo package mới. Lane không được sửa các file này. Cần sửa thì báo Coordinator.

Gate giữa các wave (auto-wave): `solution-architect` + `security-code-reviewer` (0 P0/P1) + `qa-verifier` (build, unit, architecture, cùng integration liên quan khi có Docker) cùng `[approved]`.

## Wave 0 — Scaffolding (Coordinator, tuần tự)
- [ ] `Directory.Packages.props`: thêm các version theo §0.3. `Directory.Build.targets`: guard netstandard2.0 cho Roslyn component (§0.4).
- [ ] Tạo khung project (csproj, `PublicAPI.Shipped/Unshipped.txt` rỗng, README package), thêm vào `Aster.slnx`:
  - src: Kafka, OpenTelemetry, HealthChecks, Mediator.SourceGenerator, Mapping.SourceGenerator.
  - tests: Kafka.IntegrationTests, Mediator.SourceGenerator.Tests, Mapping.SourceGenerator.Tests, Generators.ParityTests, Messaging.OpenTelemetry.Tests, HealthChecks (đặt trong `Aster.Messaging.Tests` hoặc project riêng `Aster.Messaging.HealthChecks.Tests`, Coordinator chọn project riêng), Benchmarks.Comparison.
- [ ] Mở rộng allow-list architecture test (§0.5) và thêm các luật mới. Test kiến trúc phải đỏ/xanh đúng với các project rỗng.
- [ ] `InternalsVisibleTo` cho các test seam (§3.7, §5.2).
- [ ] `dotnet build -c Release` và `dotnet test` (unit + architecture) xanh.

## Wave 1 — Pha 6 lõi và hiệu năng thuần (3 lane, rời nhau)
| Lane | Phạm vi (được sửa) | Phụ thuộc |
|---|---|---|
| `w1-reliability-core` | `src/Messaging/Aster.Messaging.Abstractions/**`, `src/Messaging/Aster.Messaging.Transport.Abstractions/**`, `src/Messaging/Aster.Messaging/**` (§1.1–1.3 trừ request-client/saga, §2.1, §2.2, §2.5 facade, §2.7 core instrumentation, §2.10), `src/Messaging/Aster.Messaging.Transport.InMemory/**` (§2.4, §2.5 InMemory, capabilities, health probe), `tests/Unit/Aster.Messaging.Tests/**`, `tests/Contract/**` (chỉ cập nhật cho member capability mới), PublicAPI.Unshipped của các project trên | W0 |
| `w1-mediator-perf` | `src/Mediator/Aster.Mediator/**` (§5.1 + public API registrar/attribute §5.3, chưa có generator), `tests/Unit/Aster.Mediator.Tests/**`, `tests/Benchmarks/Aster.Benchmarks/Mediator/**` | W0 |
| `w1-mapping-perf` | `src/Mapping/Aster.Mapping/**` (§5.2 + public API `AddGeneratedMap`/attributes/`GeneratedMappingSupport` §5.4), `tests/Unit/Aster.Mapping.Tests/**`, `tests/Benchmarks/Aster.Benchmarks/Mapping/**` | W0 |

Gate W1: AC6.1, 6.2, 6.4, 6.5, AC-P1, AC-P2. Contract suite InMemory xanh. Benchmark trước/sau được lưu thô vào `artifacts/bench/`.

## Wave 2 — Adapter Pha 6 và hai generator (3 lane)
| Lane | Phạm vi | Phụ thuộc |
|---|---|---|
| `w2-rabbitmq-reliability` | `src/Messaging/Aster.Messaging.Transport.RabbitMQ/**` (§2.3, §2.5 RabbitMQ, §2.8 probe, §2.9 #1, capabilities), `tests/Integration/RabbitMQ/**` | W1 core |
| `w2-persistence-ops` | `src/Messaging/Aster.Messaging.Persistence.Abstractions/**` (`IOutboxAdmin`, `OutboxStatistics`, `ISagaCleanupStore` interface), `src/Messaging/Aster.Messaging.Persistence.EFCore/**` (§2.6 cleanup, telemetry dispatcher §2.7, `StatisticsInterval`, `NotBefore` §4.2), `src/Messaging/Aster.Messaging.Persistence.SqlServer/**` (§2.9 #6, `IOutboxAdmin` SQL §4.2), `src/Messaging/Aster.Messaging.HealthChecks/**`, `src/Messaging/Aster.Messaging.OpenTelemetry/**`, tests tương ứng (SqlServer integration, HealthChecks, OpenTelemetry) | W1 core |
| `w2-generators` | `src/Mediator/Aster.Mediator.SourceGenerator/**`, `src/Mapping/Aster.Mapping.SourceGenerator/**`, `tests/Unit/*SourceGenerator.Tests/**`, `tests/Parity/**` | W1 mediator-perf + mapping-perf |

Ghi chú: `NotBefore` và `IOutboxAdmin` được kéo lên W2 vì nằm cùng file với dispatcher/store (một owner duy nhất). Gate W2: AC6.3, 6.6–6.11, AC-P3, AC-P4.

## Wave 3 — Pha 7 Kafka và Pha 8 (3 lane)
| Lane | Phạm vi | Phụ thuộc |
|---|---|---|
| `w3-kafka` | `src/Messaging/Aster.Messaging.Transport.Kafka/**`, `tests/Integration/Kafka/**` (§3) | W1 core (W2 không cần) |
| `w3-request-reply` | `src/Messaging/Aster.Messaging/**` phần request client (§4.1) và runtime của saga (§4.3 runtime + InMemory store), `src/Messaging/Aster.Messaging.Transport.InMemory/**` (temporary endpoint), `src/Messaging/Aster.Messaging.Transport.RabbitMQ/**` (temporary reply queue, §4.1), `tests/Unit/Aster.Messaging.Tests/**`, `tests/Integration/RabbitMQ/**` (chỉ file mới `RequestReplyTests.cs`) | W2 rabbitmq |
| `w3-saga-store` | `src/Messaging/Aster.Messaging.Persistence.EFCore/**` (saga entity/store/registration), `src/Messaging/Aster.Messaging.Persistence.SqlServer/**` (migration `AddSagaStates` qua `eng/Aster.Messaging.Migrations.Design`, cleanup saga), `tests/Integration/SqlServer/**` (file mới `Saga*Tests.cs`, `Scheduling*Tests.cs`) | W2 persistence, đồng bộ API saga runtime với w3-request-reply: chữ ký §4.3 đã đóng băng, nên lane chỉ code theo chữ ký đó. Merge sau w3-request-reply. |

Quy tắc file dùng chung ở W3: `Aster.Messaging/**` và `PublicAPI.Unshipped.txt` của runtime **chỉ** thuộc `w3-request-reply`. `w3-saga-store` code dựa trên chữ ký đóng băng và chỉ merge sau. `migration-engineer` soát migration và snapshot. Gate W3: AC7.x, AC8.x, ModularMonolith sample có lệnh replay (Coordinator sửa `samples/**` sau merge, hoặc giao `w3-saga-store` nếu Coordinator chỉ định).

## Wave 4 — Benchmark so sánh, docs và release (3 lane)
| Lane | Phạm vi | Phụ thuộc |
|---|---|---|
| `w4-benchmarks` | `tests/Benchmarks/Aster.Benchmarks.Comparison/**` (code, không gồm csproj), chạy benchmark, `docs/benchmarks/report-*.md` | W2 generators, W1 perf |
| `w4-docs` | `docs/site/**`, `docs/api/**`, `docs/security/**`, `docs/release/**`, `SECURITY.md`, README, CHANGELOG | W3 |
| `w4-release-eng` (`devops-release-engineer`) | `eng/scripts/sbom.ps1`, `eng/scripts/licenses.ps1`; đề xuất nội dung `.github/workflows/release.yml`, `sign.yml` và job generator trong `ci.yml` (Coordinator áp vào file); chạy SBOM local | W3 |

## Wave 5 — API baseline 1.0.0-rc.1 (Coordinator, tuần tự)
- [ ] Review toàn bộ API theo `docs/api/api-review-checklist.md` bằng `solution-architect` + `contract-guardian`. Thay đổi phát sinh quay lại lane tương ứng.
- [ ] `Version=1.0.0-rc.1`. Chuyển Unshipped sang Shipped. Bật test `PublicApi_UnshippedEmpty_WhenNotPreview`.
- [ ] Chạy đủ: build, unit, architecture, contract, integration (RabbitMQ, SQL, Kafka), pack, SBOM, docfx. Báo cáo 7 mức.
- [ ] Delivery package `docs/delivery/<date>-aster-p6-p9.md`. Không push, không publish, không ký thật.

## Phụ thuộc (tóm tắt)
```
W0 ─► W1{core, mediator-perf, mapping-perf}
W1.core ─► W2{rabbitmq, persistence}      W1.perf ─► W2.generators
W1.core ─► W3.kafka     W2.rabbitmq ─► W3.request-reply ─► (merge) W3.saga-store ◄─ W2.persistence
W2.generators + W1.perf ─► W4.benchmarks      W3 ─► W4.docs, W4.release ─► W5
```

## Decision Log
- **2026-11-30 [proposal]** `solution-architect`: tech-design-p6-p9 cùng ADR-016..023. Các quyết định của người dùng U1–U6 đã cố định. Các giả định A1–A15 ghi ở PRD §3. Chờ `[challenge]` từ `security-code-reviewer`, `qa-verifier` và `contract-guardian`.
