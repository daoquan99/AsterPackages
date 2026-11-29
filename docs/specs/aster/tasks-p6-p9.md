# ASTER — Tasks và wave Pha 6–9 (bản R1)

Tài liệu liên quan: [tech-design-p6-p9.md](tech-design-p6-p9.md) (gồm §R1), [test-plan-p6-p9.md](test-plan-p6-p9.md) (gồm §R1), [prd-p6-p9.md](prd-p6-p9.md).

## Quy tắc vận hành
1. **Mỗi lane chạy trong một git worktree riêng**, do `ai-worker.ps1` tạo, trên branch `ai/<lane>` tách từ `integration/aster`. Lane chỉ merge về `integration/aster` sau gate của chính nó. Mỗi wave có tối đa **3 lane song song**.
2. **Một owner cho mỗi file trong một wave.** Phạm vi file của từng lane được liệt kê bên dưới. Ngoài phạm vi đó thì lane không được sửa, kể cả khi file nằm cùng thư mục.
3. **Coordinator sở hữu toàn bộ scaffolding**, gồm: mọi `*.csproj`, `Aster.slnx`, `Directory.Packages.props`, `Directory.Build.props/.targets`, `.config/dotnet-tools.json`, `.github/workflows/*`, `eng/frozen-tests.sha256`, mọi file **khai báo hợp đồng** tạo ở W0 (`*.Contracts.cs`, `*TestHooks.cs`, `*Ports.cs`), và khung `PublicAPI.*.txt`. Lane cần đổi các file này thì gửi yêu cầu cho Coordinator. Coordinator đổi xong sẽ rebase mọi worktree đang mở và ghi vào Decision Log.
4. **Không có phụ thuộc compile giữa hai lane trong cùng một wave.** Mọi kiểu dùng chéo lane hoặc chéo wave đều được khai báo sẵn ở W0 (xem W0.3), nên lane nào cũng compile được độc lập ngay từ đầu.
5. **Gate giữa các wave:** `solution-architect`, `security-code-reviewer` (0 P0/P1) và `qa-verifier` (build, unit, architecture, cộng integration liên quan nếu có Docker) cùng `[approved]`.

## Wave 0: Scaffolding và khai báo trước (Coordinator, tuần tự, trên worktree `_integration`)
- **W0.1 Build và CPM.** Thêm version vào CPM theo §0.3. Thêm guard netstandard2.0 cho Roslyn component theo §0.4. Tạo `.config/dotnet-tools.json` gồm `sbom-tool` và `docfx`.
- **W0.2 Project mới.** Tạo csproj, README package, đăng ký trong `Aster.slnx` cho các project sau:
  - Kafka
  - `Aster.Messaging.Transport.Kafka.Tests` (unit, dùng fake port)
  - Kafka.IntegrationTests
  - OpenTelemetry, cùng OTel.Tests
  - HealthChecks, cùng HealthChecks.Tests
  - Mediator.SourceGenerator, cùng `*.Tests`
  - Mapping.SourceGenerator, cùng `*.Tests`
  - `tests/Parity/Aster.Generators.ParityTests`: thư mục `Mediator/` thuộc w1-mediator, thư mục `Mapping/` thuộc w1-mapping
  - Benchmarks.Comparison
- **W0.3 Khai báo hợp đồng.** Khai báo đúng chữ ký trong tech-design §1, §2, §3.1, §4, §5.3, §5.4 và §R1. Mỗi member public đều có thân là `throw new NotImplementedException("Planned: <lane>")` hoặc auto-property, kèm XML doc, và được ghi vào `PublicAPI.Unshipped.txt`. Danh sách:
  - Abstractions: retry/redelivery/classifier/dead-letter, `DeliveryInfo`, `ConsumeContext.Delivery/Respond` (virtual), `AsterHeaders` (gồm `DeadLetterBodyDropped`), request/reply (`IRequestClient`, `RequestOptions`, `RequestTimeoutException`).
  - Transport.Abstractions: các member capability mới, `EndpointDefinition.RedeliveryIntervals/Temporary`, `TransportMessage` (ctor mới, `RedeliveryCount`, `ReplyTo`, `InReplyTo`), `ITransportRedeliveryScheduler`, health probe, `IDeadLetterQueueAdmin`, `DeadLetterMessageInfo`.
  - Runtime: các member mới của builder, `EndpointConfigurator`, các policy mặc định, `DefaultErrorClassifier`, `IDeadLetterAdmin`, `IMessageBusState.GetTransportHealth`, `RequestClientOptions`, `AsterTelemetry`, `MessagingTelemetryOptions`, `MaxRetryBudget`. Thêm **toàn bộ API saga** (`Aster.Messaging.Sagas`, gồm 4 exception và `TenantId`) và InMemory saga store.
  - Persistence.Abstractions: `IOutboxAdmin`, `OutboxStatistics`, `OutboxDeadLetteredDelivery`, `ISagaCleanupStore`.
  - EFCore: cleanup options và extension, `NotBefore`, `StatisticsInterval`, saga entity/options/extension, `ConfigureAsterSagaEntities`.
  - Kafka: toàn bộ public API §3.1.
  - OTel và HealthChecks: extension cùng options.
  - Mediator: attribute, interface module, registrar, `UseGeneratedRegistrations`.
  - Mapping: attribute, delegate, `AddGeneratedMap` (có fingerprint), `GeneratedMappingSupport`.

  `DefaultErrorClassifier` được **implement thật ngay ở W0**, vì nó chỉ cần kiểu exception đã khai báo. Nhờ vậy W1 không phụ thuộc W3.
- **W0.4 Seam và IVT.** Khai báo mọi `internal` seam trong bảng tech-design §R1.13 (thân rỗng, chưa được gọi), các port Kafka (`IKafkaConsumerPort/ProducerPort/AdminPort`) và `KafkaRebalanceEvent`. Thêm `InternalsVisibleTo` tới đúng test project đã nêu.
- **W0.5 Đóng băng test Pha 3–5.** Tạo `eng/frozen-tests.sha256` (SHA-256 của contract suite, unit và integration Pha 3–5) cùng test `FrozenPhase35Tests_Unchanged`. Thêm khung `DocLint_NoExactlyOnceClaims` và `DocPresence_RequiredDocsExist`. Cập nhật allow-list architecture (§0.5) và các luật mới.
- **W0.6 Baseline hiệu năng (Q4).** Chạy `eng/scripts/bench.ps1 -Project Aster.Benchmarks` tại SHA của `integration/aster` hiện tại, rồi commit vào `docs/benchmarks/baseline-<sha>/`. Spike `Comparison_DryJob_RestoresUnderAudit` (project Comparison chỉ có một benchmark smoke) và ghi kết quả audit vào Decision Log.
- **W0.7 Điều kiện thoát.** `dotnet build -c Release` sạch. Unit và architecture xanh: test cũ không đổi, test mới chỉ chạm stub qua seam nên chưa chạy hành vi.

## Wave 1: Lõi runtime, Mediator và Mapping (perf cùng generator) — 3 lane
| Lane (worktree) | Được sửa | Ghi chú |
|---|---|---|
| `w1-runtime` | `src/Messaging/Aster.Messaging/**` trừ `Sagas/**`, `RequestReply/**` và các file contract W0; `src/Messaging/Aster.Messaging.Abstractions/**` và `src/Messaging/Aster.Messaging.Transport.Abstractions/**` (chỉ phần implementation như record/helper, không file contract); `tests/Unit/Aster.Messaging.Tests/Reliability/**`, `…/Telemetry/**`, `…/Privacy/**` (file mới) | §2.1, §2.2, §2.5 facade, §2.7 core, §2.10, R1.4, R1.6 core, R1.13 hook runtime. Test chạy với transport giả trong test project (fake implement `ITransportRedeliveryScheduler`/`IDeadLetterQueueAdmin`), **không** sửa InMemory. |
| `w1-mediator` | `src/Mediator/Aster.Mediator/**` (trừ contract W0), `src/Mediator/Aster.Mediator.SourceGenerator/**`, `tests/Unit/Aster.Mediator.Tests/**` (file mới cùng các test hiện có, không sửa oracle), `tests/Unit/Aster.Mediator.SourceGenerator.Tests/**`, `tests/Parity/Aster.Generators.ParityTests/Mediator/**`, `tests/Benchmarks/Aster.Benchmarks/Mediator/**` | §5.1, §5.3, R1.3, R1.8 (hash/order/tracking), allocation budget test. Thứ tự: hot path xong mới làm generator. |
| `w1-mapping` | `src/Mapping/Aster.Mapping/**` (trừ contract W0), `src/Mapping/Aster.Mapping.SourceGenerator/**`, `tests/Unit/Aster.Mapping.Tests/**`, `tests/Unit/Aster.Mapping.SourceGenerator.Tests/**`, `tests/Parity/Aster.Generators.ParityTests/Mapping/**`, `tests/Benchmarks/Aster.Benchmarks/Mapping/**` | §5.2, §5.4, R1.8, R1.9 (enum alias, ASCII ignore-case, fingerprint, differential matrix) |

Gate W1: AC6.2, AC6.4 (trên transport giả), AC-P1 đến AC-P4 (riêng parity Mediator và Mapping), B4, B7 (core), B9. `FrozenPhase35Tests_Unchanged` xanh.

## Wave 2: Adapter Pha 6 — 3 lane
| Lane | Được sửa | Ghi chú |
|---|---|---|
| `w2-inmemory` | `src/Messaging/Aster.Messaging.Transport.InMemory/**`, `tests/Contract/**` (chỉ file mới), `tests/Unit/Aster.Messaging.Tests/InMemory/**` (file mới) | §2.4, §2.5 InMemory, capability, health probe, temporary endpoint (§4.1, phần transport), NIT8 |
| `w2-rabbitmq` | `src/Messaging/Aster.Messaging.Transport.RabbitMQ/**`, `tests/Integration/RabbitMQ/**` (file mới, cộng whitelist nếu cần qua Coordinator) | §2.3, §2.5 RabbitMQ (B1), §2.8 probe, §2.9 #1, temporary reply queue cùng recovery redeclare (B3, phần transport), NIT8. OTel E2E `Telemetry_EndToEnd_TraceThroughBroker` (dùng `ActivityListener`). |
| `w2-persistence` | `src/Messaging/Aster.Messaging.Persistence.Abstractions/**` (implementation), `src/Messaging/Aster.Messaging.Persistence.EFCore/**` trừ `Sagas/**`, `src/Messaging/Aster.Messaging.Persistence.SqlServer/**` trừ migration saga, `src/Messaging/Aster.Messaging.HealthChecks/**`, `src/Messaging/Aster.Messaging.OpenTelemetry/**`, `tests/Integration/SqlServer/**` (file mới), `tests/Unit/Aster.Messaging.HealthChecks.Tests/**`, `tests/Unit/Aster.Messaging.OpenTelemetry.Tests/**` | §2.6, §2.7 dispatcher, §2.8, §2.9 #6, §4.2 (NotBefore và IOutboxAdmin), R1.10, R1.11, B5 (Warning 3005), OTel E2E outbox |

Gate W2: AC6.1, AC6.3, AC6.5 đến AC6.11, B1, B3 (phần transport), B5, Q2.4 (phần outbox và cleanup).

## Wave 3: Kafka và Pha 8 — 3 lane
| Lane | Được sửa | Ghi chú |
|---|---|---|
| `w3-kafka` | `src/Messaging/Aster.Messaging.Transport.Kafka/**` (trừ contract W0), `tests/Unit/Aster.Messaging.Transport.Kafka.Tests/**`, `tests/Integration/Kafka/**` | §3, R1.5, B6. Bước đầu là spike broker-restart (R1.16). |
| `w3-runtime-adv` | `src/Messaging/Aster.Messaging/RequestReply/**`, `src/Messaging/Aster.Messaging/Sagas/**` (implementation, cộng InMemory saga store), cùng **một** điểm móc trong `MessagingRuntime.cs` để gửi response đã đệm sau pipeline (Coordinator chuyển quyền sở hữu file này từ w1 sang lane này ở W3), `tests/Unit/Aster.Messaging.Tests/RequestReply/**`, `…/Sagas/**`, `tests/Integration/RabbitMQ/RequestReplyTests.cs` | §4.1, §4.3 runtime, B2, B3 (E2E), B8 (runtime), Q2.1 race, Q2.5, NIT13, NIT14 |
| `w3-saga-store` | `src/Messaging/Aster.Messaging.Persistence.EFCore/Sagas/**`, `src/Messaging/Aster.Messaging.Persistence.SqlServer/Migrations/*AddSagaStates*` cùng snapshot, `…/SqlServer/Saga*.cs`, `tests/Integration/SqlServer/Saga*Tests.cs`, `samples/ModularMonolith.Sample/**` (lệnh replay, R1/QA-P2) | §4.3 store, migration (do `migration-engineer` soát), cleanup saga, B8 (SQL), Q2.5 (SQL). Lane chỉ phụ thuộc chữ ký đã khai báo ở W0, nên chạy song song được với `w3-runtime-adv`. Test E2E giữa runtime saga và store EF chạy sau khi cả hai lane merge, thuộc gate W3. |

Gate W3: AC7.1 đến AC7.5, AC8.1 đến AC8.4, B2, B3, B6, B8.

## Wave 4: Bằng chứng, tài liệu, release — 3 lane
| Lane | Được sửa | Ghi chú |
|---|---|---|
| `w4-bench` | `tests/Benchmarks/Aster.Benchmarks.Comparison/**` (code), `eng/scripts/bench.ps1`, `docs/benchmarks/report-*.md` | §5.5, R1.12, so sánh với baseline W0 |
| `w4-docs` | `docs/site/**`, `docs/api/**`, `docs/security/**`, `docs/release/*.md`, `SECURITY.md`, `README.md`, `CHANGELOG.md` | §6.5, §6.6, DocLint và DocPresence xanh |
| `w4-release` (`devops-release-engineer`) | `eng/scripts/sbom.ps1`, `licenses.ps1`, `package-smoke.ps1`, `test-integration.ps1`; **đề xuất** nội dung `release.yml`, `sign.yml` và job CI (Coordinator áp vào file) | §6.2 đến §6.4, R1.14, R1.16. Chạy SBOM và package-smoke ở local trên SDK 9.0.300 và SDK 11. |

## Wave 5: API baseline 1.0.0-rc.1 (Coordinator, tuần tự)
- Review API theo checklist (`solution-architect` cùng `contract-guardian`). Thay đổi nào phát sinh thì quay lại lane cũ, mở worktree mới.
- Đặt `Version=1.0.0-rc.1`, chuyển Unshipped sang Shipped. Chạy `dotnet build -p:AsterReleaseBuild=true`.
- Chạy toàn bộ: build, unit, architecture, contract, integration (tuần tự, theo từng TFM; tách Disruptive), pack, SBOM, docfx, actionlint (nếu có), package-smoke. Lập báo cáo 7 mức.
- Lập delivery package. Không push, không publish, không ký thật.

## Phụ thuộc
```
W0 (hợp đồng + seam + IVT + baseline) ─► W1{runtime, mediator, mapping}
W1.runtime ─► W2{inmemory, rabbitmq, persistence}
W2.inmemory + W2.rabbitmq ─► W3.runtime-adv     W2.persistence ─► W3.saga-store     W1.runtime ─► W3.kafka
W1.mediator + W1.mapping ─► W4.bench      W3 ─► W4.docs, W4.release ─► W5
```

## Decision Log
- **2026-11-30 [proposal]** `solution-architect`: tech-design-p6-p9 cùng ADR-016 đến ADR-023.
- **2026-11-30 [challenge] vòng 1**: security báo 9 BLOCKER và 18 NIT, QA báo 12 P1 cùng một số P2 (xem plan-review-p6-p9-r1.md).
- **2026-11-30 [revise] vòng 1**: chấp nhận toàn bộ BLOCKER và P1 (tech-design §R1, test-plan §R1, lane plan này). Từ chối một phần NIT4 (args DLQ), NIT14 (đổi tên) và NIT15 (ép chung MaxDepth); lý do ở tech-design §R1.17. Hai làm rõ hành vi Pha 2 (enum alias, ignore-case chỉ ASCII) được ghi CHANGELOG ở mục "Changed".
