# Plan review Pha 6–9, vòng 1: [challenge] (gộp security + QA)

Mọi mục BLOCKER/P1 dưới đây **bắt buộc** đưa vào `[revise]`. Các mục P2/NIT nên nhận nếu chi phí thấp.

## Security (opus): 9 BLOCKER

- **B1. Requeue DLQ RabbitMQ (§2.5).** Cần publish qua default exchange với routing key `<endpoint>`, `mandatory=true`. Nếu bị return thì coi là lỗi và không ack.
  - Test: `Dlq_Requeue_EndpointWithoutRedelivery_Delivered`.
- **B2. `Respond` (§4.1).**
  - Chỉ ghi đệm response. Runtime gửi response sau khi toàn bộ middleware (gồm inbox commit) thành công và trước khi ACK.
  - Gửi lỗi hoặc `Routed=false`: log Warning, tăng metric, không làm fail message.
  - Test: `Respond_ThenCommitFails_NoResponseSent`, `Respond_ReplyQueueGone_RequestAcked`.
- **B3. Reply endpoint tạm (§4.1).**
  - Khai báo lại trong **mọi** đường recovery (kể cả `AutomaticRecovery=false`) trước khi gắn lại consumer.
  - Health trả Degraded khi chưa gắn.
  - Test: `RequestReply_AfterCloseAllConnections_Works`, chạy với cả auto-recovery true và false.
- **B4. Mediator (§5.1).**
  - Giữ `async` ở tầng `Send`/`Publish` để ExecutionContext được khôi phục. Chỉ tối ưu bên trong dispatcher.
  - Test: `SyncBehavior_SetsAsyncLocal_NotVisibleToCaller`, `Activity_Current_RestoredAfterSend`.
- **B5. Retry lồng nhau (ADR-017).** EF `EnableRetryOnFailure` chạy lại consumer trong cùng scope, nên nhân với `MaxAttempts`.
  - Validate lúc start: ném lỗi hoặc log Warning khi inbox DbContext có retrying strategy và `MaxAttempts > 1`.
  - Thêm budget `MaxAttempts × AttemptTimeout + Σdelay ≤ ngưỡng` (mặc định 15 phút).
  - Ghi doc về `consumer_timeout` của RabbitMQ.
- **B6. Kafka DLQ (§3.5).** Phân loại lỗi produce DLQ.
  - Lỗi tạm thời: backoff.
  - Lỗi không retry được (MsgSizeTooLarge, TopicAuthorizationFailed, InvalidRecord): gửi bản rút gọn (bỏ body, kèm header `aster-dlq-body-dropped=true` và offset). Nếu vẫn lỗi thì health Unhealthy và log Error cố định.
  - Ghi rõ đã chọn bên nào trong đánh đổi.
  - Test: `DeadLetter_CopyTooLarge_*`.
- **B7. Metric cardinality (§2.7).**
  - Reply endpoint dùng hằng `aster.reply`.
  - Contract không có trong registry ghi `_unknown`; `error.type` ngoài tập ghi `_OTHER`.
  - Meta-test cho các trường hợp forged type ngẫu nhiên, request/reply, và kiểm mọi giá trị tag (không chỉ key) lấy từ topology/registry. Trùng QA 1.2.
- **B8. Saga và tenant (ADR-021, §4.3).**
  - Thêm cột `TenantId` (nullable). Khi Load, nếu `inst.TenantId != envelope.TenantId` thì `MessageRejectedException`, hoặc đưa TenantId vào khoá.
  - Ghi doc: tenant không phải authorization.
  - Test: `Saga_SameCorrelationDifferentTenant_Rejected`.
- **B9. Parity Mapping SG (§5.4).**
  - Enum alias: tên khai báo đầu tiên theo metadata order thắng, generator chỉ phát case cho giá trị đầu. Có fixture alias.
  - Test sinh tự động **toàn bộ ma trận** primitive × primitive cộng `Nullable` hai chiều, so cả trạng thái "được phép hay lỗi" (runtime `BuildMapper` lỗi ⇔ ASTER2002).
  - Thêm test ignore-case với ký tự non-ASCII/Turkish-İ.

### NIT của security (nên nhận)
1. OCE do stop khi `ScheduleRedelivery`: abandon, không DLQ.
2. Deserialize lại message ở mỗi attempt (hoặc ghi doc). Không dùng `Task.WhenAny` cho AttemptTimeout.
3. Khuyến nghị dùng nhiều interval để tránh thundering herd.
4. DLQ Inspect RabbitMQ là thao tác phá huỷ: ghi doc, cân nhắc `x-delivery-limit` lớn cho DLQ.
5. Kafka admin group phải theo `ConsumerGroupPrefix`. Inspect dùng `Assign` + watermark.
6. Health outbox: không scan toàn bảng. Dùng snapshot của dispatcher hoặc seek index. Chỉ dùng cho readiness.
7. Cảnh báo retention (3201) phải tính cả horizon replay/requeue. Ghi doc saga bị khởi tạo lại sau cleanup.
8. Đưa `aster-reply-to`/`aster-in-reply-to` ra thành property riêng (`ReplyAddress`), không để trong Headers phía nhận.
9. Baggage: không đọc/ghi. `tracestate` ≤ 512. Ghi rõ AC6.8 chỉ áp cho metric.
10. Deny-list `ClientProperties` của Kafka: bổ sung `partition.assignment.strategy`, `group.instance.id`, `ssl.key.pem`, `ssl.certificate.pem`, `plugin.library.paths`, `allow.auto.create.topics`. Config giữ trong bộ nhớ khi tạo lại client.
11. `auto.offset.reset`: ghi doc hoặc cấu hình tường minh. Chặn `StoreOffset` theo epoch assignment sau khi revoke.
12. Có cache âm cho `GetMetadata`, không block đồng bộ 5s mỗi lần. `ConsumerGroupPrefix` null thì Warning.
13. Saga endpoint mặc định `MaxAttempts=5` nếu người dùng không cấu hình. Saga EF không có inbox thì Warning. Luôn set `UpdatedAtUtc`.
14. `CancelScheduled` đổi tên hoặc ghi doc phạm vi. `RequestOptions.Timeout` trong khoảng 1s..5min.
15. Fingerprint member của map generated, kiểm lúc `BuildMapper`. MaxDepth thống nhất giữa partial và IMapper.
16. Model của pipeline incremental không chứa `ISymbol`/`Compilation` (có test).
17. Sau 1.0 dùng default interface member cho các interface mở rộng được. Sửa mâu thuẫn `PublicApi_UnshippedEmpty_WhenNotPreview` với rc.2.
18. Release:
    - `inputs.version` đi qua `env:` và được validate SemVer, có static test.
    - Cấm `secrets: inherit`.
    - Một job pack; job publish kiểm SHA256 với manifest SBOM.
    - Ghi doc về `--skip-duplicate`.
    - SBOM chỉ gồm `src/` (hoặc theo từng package).

## QA (sonnet): 12 P1

- **Q1.1.** Doc-lint test: public XML doc, README và docs site không được khẳng định "exactly-once", trừ khi là câu phủ định.
- **Q1.3.** Sentinel không rò payload: kiểm cả `Exception.ToString()`, scopes, Activity name/tags/events, và cột `OutboxDeliveries.LastError` (nay được trả qua `IOutboxAdmin`).
- **Q1.6.** SASL: tách log handler và error mapper thành hàm internal thuần, test bằng `LogMessage`/`Error` tổng hợp. Thêm client SaslPlaintext chạy với broker PLAINTEXT. Phần nào không chạy thì ghi Not run.
- **Q2.1.**
  - Seam `OnTimerArmed(delay)` để test await trước khi `Advance`.
  - Viết lại `Retry_DelayHonoured_ViaFakeTime` theo cách đó.
  - Request timeout dùng `new CancellationTokenSource(delay, timeProvider)`.
  - Seam giữa bước lookup pending và `TrySetResult`, kèm test `Timeout_vs_Response_Race`.
- **Q2.3. Kafka.**
  - Port internal cho consumer/producer, có fake. Unit test state machine bằng FakeTimeProvider.
  - Hook cho broker thật: `CommitNow`, `SkipFinalCommit`, `OnRebalance`, `OnOffsetsCommitted`.
  - Test rebalance với 2 partition, mỗi partition có message in-flight. Fail nếu không có revoke.
  - `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0`. Provision chờ metadata có leader. Safety net 30–60s.
  - Test crash dùng transport thứ hai cùng group.
  - Spike broker-restart với host port cố định.
- **Q2.4.**
  - NotBefore tách 3 test: unit với fake time; SQL dùng `+1 day` rồi back-date bằng `SYSUTCDATETIME()`; nhiều nhất một smoke có chờ thật.
  - `CancelScheduled` race: dùng transaction tường minh để ép thứ tự đan xen, cộng stress test ≥50 vòng có barrier.
  - **Hành vi deadlock 1205** giữa cancel batch và cleanup giữa nhiều replica: định nghĩa retry hoặc kết quả, kèm stress test.
  - Cleanup: ma trận status × age seed thẳng bằng SQL, message có nhiều delivery với trạng thái trộn, test biên, có hàng saga, so tập dữ liệu còn lại chính xác.
- **Q2.5. Saga concurrency tất định.** Barrier sau Load ở attempt 1 để hai handler giữ cùng rowversion, assert đúng một `SagaConcurrencyException`. Event `StartsSaga` thứ hai mà không có InStates thì `SagaEventNotAllowed` rồi DLQ. Quyết định mặc định retry (trùng NIT 13: MaxAttempts=5).
- **Q3. Generators.**
  - Hash ổn định (SHA-256 cắt ngắn), không dùng `string.GetHashCode`. Test output byte-identical giữa hai lần chạy.
  - Snapshot chuẩn hoá version trong `GeneratedCode`. Snapshot phải compile với 0 diagnostic (nullable, LangVersion 10/12/latest).
  - Incremental: `WithTrackingName` ở mọi bước. Edit không liên quan thì Cached/Unchanged, edit liên quan thì Modified. Reflection test cho model.
  - Thứ tự notification: runtime sort theo `typeof(T).FullName` thật. Generator phát theo thứ tự bất kỳ. Fixture gồm generic đóng, nested, global namespace, khác hoa/thường.
  - Package smoke: pack → feed local → consumer project build với warnings-as-errors và chạy được, trên compiler sàn (SDK 9.0.3xx) và trần (SDK 11).
  - Differential mapping test (trùng B9).
  - Counter dùng hook theo instance hoặc collection chạy tuần tự.
- **Q4. Benchmark.**
  - AC-P1 đổi sang budget **byte** mỗi op theo công thức 1+N. Có thể thêm test hồi quy `GC.GetAllocatedBytesForCurrentThread`, có dung sai.
  - **Chụp baseline ở W1, trước khi lane perf sửa code**, lưu raw kèm commit SHA.
  - Fairness trong `[GlobalSetup]`: lifetime như nhau (Mediator 3.0.2 phải cấu hình transient), cùng chính sách scope, behavior no-op có counter, cấu hình mapper build ngoài vùng đo, ghi rõ khác biệt ngữ nghĩa, tránh va chạm namespace và tránh để generator của martinothamar quét kiểu của Aster.
  - Spike NuGetAudit trong project do BDN sinh ra.
  - `eng/scripts/bench.ps1` tự ghi phần Environment, pin SDK, job tường minh. Chỉ claim "nhanh hơn" khi Mean ± Error không chồng nhau.
- **Q5.**
  - Integration test chạy tuần tự theo project. `MSSQL_MEMORY_LIMIT_MB`. CI matrix theo TFM.
  - Pin `rabbitmq` theo patch hoặc digest.
  - Test phá broker chạy ở job riêng. Xoá topic khi teardown.
- **Q6. Lane.**
  - Mỗi lane một worktree riêng (`ai-lanes`/`ai-worker` làm sẵn). Lane có phụ thuộc compile phải tuần tự hoặc khai báo kiểu trước ở W0/W1.
  - Exception saga và abstraction request/reply phải được **khai báo ở W1** vì `DefaultErrorClassifier` cần chúng. Hoặc mở rộng phạm vi file của W3.
  - AC6.1 "không đổi oracle Pha 3–5": cưỡng chế bằng checksum hoặc diff assertion.
  - Khai báo trước mọi seam/IVT ở W0 (`KafkaTestHooks`, `OnTimerArmed`, consumer port).
  - Phân công rõ owner của test OTel E2E. Tách lane lớn; `w2-generators` có thể bắt đầu từ W1.
- **P2 khác của QA:**
  - Ghi deferred cho perf test của blueprint §12 (RabbitMQ/SQL throughput).
  - Doc-presence test.
  - Test tag Kafka span.
  - Đường SQL của sample.
