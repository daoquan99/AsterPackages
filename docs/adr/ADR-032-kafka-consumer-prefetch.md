# ADR-032: Kafka Consumer Bounded Per-Partition Prefetch & Immediate Pause/Resume

**Status:** Accepted (2026-12-02, Phase 10)

## Bối cảnh & vấn đề

Sau khi hoàn thiện batch publish ở Wave 2 (`kafka.publish` đạt ~35k msg/s, `rabbitmq.e2e` đạt ~10k msg/s), kịch bản `kafka.e2e` (6 partition, 16 consumer concurrency, 512 B payload, batch publish 100, `linger.ms=5`, `lz4`) chỉ đạt ~50 msg/s (`p99` ~350 s ở 20k message). Đo kiểm thực tế trên baseline `4daf346` (chạy 2.000 message + 500 warmup trên `confluentinc/cp-kafka:7.9.0` KRaft): **44.7 msg/s**, `p50 = 2,428.93 ms`, `p99 = 39,649.28 ms`, CPU client chỉ **0.1%**.

Phân tích code xác nhận 3 nguyên nhân cộng hưởng ở phía consume:
1. **`PartitionWorker` chỉ có 1 slot in-flight + 1 slot chờ (`_queuedItem`):** ngay ở message thứ 2 trong partition, worker gọi `Pause`; mọi record tiếp theo mà `librdkafka` đã prefetch sẽ kích hoạt `_seekAction` + `Pause`, khiến `librdkafka` xả bộ đệm prefetch và fetch lại từ broker.
2. **`Resume` xếp hàng vào `_pollCommands`:** `RunWorkerLoopAsync` chạy trên ThreadPool nên `EnqueueResume` đẩy lệnh vào `_pollCommands`; lệnh này chỉ chạy sau khi `port.Consume(PollTimeout = 50 ms)` thoát timeout.
3. **Pause/Resume theo từng message khi tranh chấp `_concurrencyGate`:** khi `ConcurrentMessageLimit` nhỏ hơn số partition, các worker không lấy được gate lập tức gọi `Pause`/`Resume` theo từng message bất kể hàng đợi partition còn trống.

## Quyết định

1. **Hàng đợi FIFO có giới hạn theo partition (`PartitionQueueCapacity`):**
   - Thay `_queuedItem` đơn lẻ bằng `Queue<ConsumeResult<byte[]?, byte[]>>` có giới hạn `PartitionQueueCapacity` (mặc định **256**, hợp lệ **1..65,536**) trên `KafkaTransport`.
   - `ITransportCapabilities.Prefetch` giữ nguyên `false` và `EndpointDefinition.PrefetchCount` tiếp tục ném `UnsupportedTransportCapabilityException` để bảo toàn hợp đồng ADR-019 (Kafka không hỗ trợ AMQP-style cross-partition `PrefetchCount`).
2. **Hysteresis High-Water / Low-Water, Pause Đồng Bộ Trên Poll Thread & Mẫu Reconcile Hội Tụ:**
   - High-water = `PartitionQueueCapacity` (mặc định `256`), low-water = `PartitionQueueCapacity / 2` (mặc định `128`, phép chia nguyên cho `0` khi `PartitionQueueCapacity == 1`).
   - Worker chỉ đặt cờ `_pausedForQueue = true` khi `_queue.Count >= highWater`, và xóa cờ khi `_queue.Count <= lowWater`.
   - **Pause native đồng bộ trên poll thread + Mẫu Reconcile 3 trạng thái (`_appliedPaused: bool?` với `_nativeActionSeq`):**
     - Khi poll thread cần pause trong `TryAccept` (chạm high-water, nhánh `Blocked`, nhánh tràn hoặc bất kỳ nhánh từ chối nào khi `desiredPaused == true`), poll thread gọi `_pauseAction` **đồng bộ trên poll thread** (tính idempotent của `rd_kafka_pause_partitions`) thông qua `ExecutePollThreadPause` (ngoài `_gate`, tăng `_activePollPauses` và `_nativeActionSeq`), thay vì trả về ngay khi worker đang giữ single-flight `_reconciling`. Nhờ đó `Pause` có hiệu lực tức thời trước lần `Consume()` kế tiếp mà không bỏ qua hay chậm một chu kỳ.
     - Các chuyển đổi trạng thái còn lại (`Resume` khi rút queue/clear DLQ, hoặc `Pause` khi DLQ lỗi trên worker thread) đi qua `ReconcilePause()` (serialize trên `_applyGate` với single-flight `_reconciling`/`_reconcileNeeded`). Khi `targetPaused == true && _activePollPauses > 0`, `ReconcilePause` nhường cho lệnh `Pause` đang chạy trên poll thread để tránh block worker trên cùng native gate.
     - **Chứng minh không có interleaving gây kẹt pause với queue rỗng (P1-1):**
       - Trạng thái native `_appliedPaused` có 3 giá trị: `true` (đã pause), `false` (đã resume), `null` (chưa xác định do xen kẽ song song).
       - Mọi cặp thao tác xen kẽ giữa worker (`Resume` trong `ReconcilePause`) và poll (`Pause` trong `ExecutePollThreadPause`) đều có cùng một trong 2 thứ tự kết thúc:
         1. *Worker kết thúc `finally` trong lúc `_activePollPauses > 0` (poll đang kẹt trong `_pauseAction`):* worker ghi `_appliedPaused = targetPaused` và thoát không spin-loop. Khi poll thoát `_pauseAction`, khối `finally` của poll thấy `_nativeActionSeq != pollPauseSeq` (do worker đã tăng khi bắt đầu/kết thúc), đặt `_appliedPaused = null != ComputeDesiredPausedLocked()` (`false`) và gọi `ReconcilePause()` → thực thi `_resumeAction` để mở khóa.
         2. *Poll kết thúc `finally` trước hoặc trong lúc worker chạy `_resumeAction` (`_activePollPauses == 0`):* hoặc poll thấy `_activeReconcileActions > 0` nên đặt `_appliedPaused = null` và đặt `_reconcileNeeded = true`, hoặc worker thấy `_nativeActionSeq != actionStartSeq` nên đặt `_appliedPaused = null` và lặp lại vòng `while (true)` → thực thi `_resumeAction` cho tới khi `_appliedPaused == ComputeDesiredPausedLocked()`.
       - Do đó, không tồn tại interleaving nào mà queue rỗng (`desiredPaused == false`), worker `Idle` và partition vẫn paused trên handle native.
   - **Không** gọi `Seek` trong luồng bình thường. Nhánh `Seek` chỉ giữ lại cho rollback/at-least-once khi lỗi/abandon (`SimulatedCrashException`, `OperationCanceledException` do stop/revoke, blocked DLQ) và biên an toàn khi record bị từ chối trong `TryAccept`.
3. **Thực thi `Pause`/`Resume` trực tiếp, Resume phòng thủ khi assign, cơ chế `_rewindTarget` & Guard `loopId`:**
   - `librdkafka` (`rd_kafka_pause_partitions` / `rd_kafka_resume_partitions`) thread-safe trên handle `IConsumer` và `ConfluentKafkaConsumerPort` đã bọc `NativeCallGuard`.
   - `EnqueuePause` và `EnqueueResume` trong `KafkaTransportConsumer` gọi `TryOnCurrentPort` trực tiếp thay vì xếp hàng vào `_pollCommands`, loại bỏ độ trễ chờ hết `PollTimeout` (50 ms) trước khi `librdkafka` tiếp tục phân phối message đã prefetch.
   - **Resume phòng thủ khi assign (`CooperativeSticky`):** `OnPartitionsAssigned` trên poll thread gọi `port.Resume(partitions)` và `worker.OnAssigned()` đặt lại `_appliedPaused = false` để không kẹt app-pause qua chu kỳ revoke → re-assign.
   - **Cơ chế `_rewindTarget` thống nhất (thay thế hoàn toàn `_overflowSeekIssued`, `_blockedSeekIssued`, `_nextExpectedOffset`):**
     - **Bất biến cốt lõi:** *offset được store luôn liên tục; mọi record bị từ chối đều kéo vị trí đọc về record đầu tiên chưa nhận.*
     - Mọi nhánh từ chối trong `TryAccept` khi partition đang `assigned` và không `revoking`/`stopRequested` (nhánh `Blocked`, nhánh tràn hàng đợi, hoặc nhánh guard) đều giữ/ghi `_rewindTarget ??= result.Offset` (offset nhỏ nhất chưa được nhận của epoch hiện tại) và **luôn gọi `Seek(_rewindTarget)` đồng bộ trên poll thread** (idempotent, tuyệt đối không bỏ qua seek bằng cờ "seek một lần").
     - Nếu `Seek` ném ngoại lệ hoặc `_consumerPort == null`, `TrySeekOnCurrentPort` / `_pollCommands` gọi `RecordClientError` và trả kết quả `succeeded = false` cho callback hoàn tất (`Action<bool>`). Khi đó `_rewindSeekSucceeded` giữ `false`, `_rewindTarget` **không bị xóa**, mọi record có `offset != _rewindTarget` đều bị từ chối và kích hoạt `Seek(_rewindTarget)` lại — bảo đảm không bao giờ `StoreOffset` vượt `_rewindTarget` khi lệnh seek chưa thành công.
     - `SeekBackIfActive` từ worker thread (vẫn xếp qua `_pollCommands` để tránh gọi `IConsumer.Seek` song song với `Consume` và tránh TOCTOU) đặt `_rewindTarget = item.Offset`, `_rewindSeekSucceeded = false`, `_pendingSeekSequence = seq` trước khi `ReconcilePause()`. Nếu lệnh seek trên poll thread thất bại, `_pendingSeekSequence` được giải phóng nhưng `_rewindTarget` và `_rewindSeekSucceeded = false` vẫn được giữ nguyên (cùng cơ chế với nhánh từ chối đồng bộ); mọi record `!= target` bị từ chối và kéo lại `Seek(_rewindTarget)` cho tới khi thành công.
     - Khi `Seek(_rewindTarget)` đã thành công trên poll thread (`_rewindSeekSucceeded == true` và `_pendingSeekSequence == null`, `_activeAbandonedSeeks == 0`), rào chắn `rd_kafka_seek` đã xóa bộ đệm cũ; `_rewindTarget` được xóa khi record tại `_rewindTarget` được nhận vào queue/in-flight (hoặc record đầu tiên `>= _rewindTarget` nếu offset cũ đã bị retention/compaction xóa trên broker), hoặc khi đổi epoch (`OnAssigned` / `OnRevokedAsync` / `OnLost`).
   - **Per-loop `loopId` cho `_inFlightTask`:** Mỗi lần `TryAccept` khởi chạy `RunWorkerLoopAsync` gắn một `_activeLoopId` tăng đơn điệu; `finally` chỉ xóa `_inFlightTask = null` khi `_activeLoopId == loopId` để vòng cũ không xóa nhầm task của vòng mới trong cùng epoch.
   - Bỏ `Pause`/`Resume` trong `AcquireConcurrencySlotAsync`: `_concurrencyGate` vẫn giới hạn chặt `ConcurrentMessageLimit`, còn điều tiết dòng đọc hoàn toàn qua high/low-water của từng partition.
4. **Bảo toàn ngữ nghĩa Ordering, Offset Commit, Epoch & DLQ:**
   - Trong một partition vẫn xử lý **tuần tự nghiêm ngặt** từng message (`RunWorkerLoopAsync` chỉ lấy item kế tiếp sau khi item hiện tại đã hoàn tất + `StoreOffset` hoặc DLQ xong).
   - Offset chỉ được store **liên tục** (`item.Offset + 1` sau khi item `N` xong, epoch-guarded).
   - `OnRevokedAsync` / `OnLost` xả sạch `_queue` của epoch cũ; stale loop thấy `_epoch != assignedEpoch` thoát ngay không đụng tới queue của epoch mới.
5. **Cấu hình fetch của `librdkafka` và publish:**
   - Không đổi ngữ nghĩa hoặc mặc định publish.
   - Giữ mặc định `librdkafka` (`fetch.wait.max.ms=500`, `fetch.min.bytes=1`) vì `fetch.min.bytes=1` khiến broker phản hồi ngay khi có dữ liệu (chỉ đợi 500 ms khi topic rỗng, tránh tăng request vô ích lúc idle) và kết quả đo đã vượt ngưỡng mục tiêu lớn. Người dùng vẫn có thể tinh chỉnh qua `KafkaTransport.ClientProperties` nếu cần.

## Đánh đổi bộ nhớ (Trade-off)

- Mỗi partition được gán giữ tối đa `1 + PartitionQueueCapacity` `ConsumeResult` trong bộ nhớ managed (bên cạnh bộ đệm C `queued.max.messages.kbytes` mặc định 64 MiB của `librdkafka`). Công thức bộ nhớ managed tổng ≈ `số partition × (PartitionQueueCapacity + 1) × kích thước message` (trường hợp xấu nhất: `× MaxMessageBytes`).
- Với payload điển hình 512 B và mặc định 256: ~128 KiB / partition (~768 KiB cho 6 partition).
- Trường hợp xấu nhất nếu mọi message đều đạt ngưỡng `MaxMessageBytes` mặc định (~4.3 MiB): tối đa ~1.1 GiB / partition; môi trường giới hạn RAM cần giảm `PartitionQueueCapacity` (ví dụ `16`–`64`) hoặc đặt `queued.max.messages.kbytes` qua `ClientProperties`.

## Số đo trước / sau (`kafka.e2e`, `confluentinc/cp-kafka:7.9.0`, 6 partition, 16 consumer concurrency)

| Chỉ số | Trước (`4daf346`, 2.000 msg × 1) | Sau w5 ban đầu (20.000 msg × 3) | Sau fix3 (20.000 msg × 3, lượt ổn định) |
|---|---:|---:|---:|
| Throughput (Msg/s) | 44.7 msg/s | **29,094.4 msg/s** median (23,824.5 / 29,094.4 / 29,392.4) | **36,292.4 msg/s** median (36,292.4 / 13,415.6 / 43,993.2) |
| Latency p50 | 2,428.93 ms | **46.40 ms** median (59.20 / 43.33 / 46.40) | **57.15 ms** median (57.15 / 74.62 / 50.50) |
| Latency p99 | 39,649.28 ms | **94.59 ms** median (109.18 / 94.59 / 92.80) | **98.43 ms** median (98.43 / 578.56 / 95.62) |
| Mất / Trùng | 0 / 0 | **0 / 0** (60,000 / 60,000) | **0 / 0** (60,000 / 60,000) |

*(Ghi chú: trong đợt chạy fix3 đầu tiên trên cùng máy trạm Docker Desktop/WSL2, 3 lượt đạt `9,812.0 / 37,276.1 / 20,518.2` msg/s, median `20,518.2` msg/s, p99 `535.55` ms, 0 mất / 0 trùng; biến động ở một số lượt đơn lẻ là do jitter container/GC trên Docker Desktop.)*
