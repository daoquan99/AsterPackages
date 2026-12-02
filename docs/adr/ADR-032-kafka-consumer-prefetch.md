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
2. **Hysteresis High-Water / Low-Water & Mẫu Reconcile Pause/Resume (không `Seek` trong luồng bình thường):**
   - High-water = `PartitionQueueCapacity` (mặc định `256`), low-water = `PartitionQueueCapacity / 2` (mặc định `128`, phép chia nguyên cho `0` khi `PartitionQueueCapacity == 1`).
   - Worker chỉ đặt cờ `_pausedForQueue = true` khi `_queue.Count >= highWater`, và xóa cờ khi `_queue.Count <= lowWater`.
   - **Mẫu Reconcile (`ReconcilePause` với `_applyGate` + `_appliedPaused`):** Vì `_pauseAction` / `_resumeAction` không thể chạy dưới `_gate` (tránh giữ `_gate` qua native call và tránh deadlock khi worker rút queue) và không thể chạy theo quyết định tách rời ngoài lock (nguy cơ poll `Pause` chạy sau worker `Resume` làm partition kẹt pause vĩnh viễn khi queue rỗng, hoặc `ClearDlqPauseAndBlocked` `Resume` chạy sau `Pause` high-water), mọi thay đổi cờ `_pausedForQueue`, `_pausedForDlq`, `_isBlocked` đều đi qua `ReconcilePause()`. Bộ reconcile single-flight (serialize qua `_applyGate` không chặn caller khi luồng khác đang gọi handle) đọc `desiredPaused = _pausedForQueue || _pausedForDlq || _isBlocked` dưới `_gate`, so sánh với `_appliedPaused`, chỉ gọi `Pause`/`Resume` khi khác, cập nhật `_appliedPaused`, và lặp kiểm tra lại cho đến khi hội tụ.
   - **Không** gọi `Seek` trong luồng bình thường. Nhánh `Seek` chỉ giữ lại cho rollback/at-least-once khi lỗi/abandon (`SimulatedCrashException`, `OperationCanceledException` do stop/revoke, blocked DLQ) và biên an toàn quá tải nếu fake/race đưa thêm record sau khi đã `Pause`.
3. **Thực thi `Pause`/`Resume` trực tiếp, Resume phòng thủ khi assign, và Guard Offset/LoopId:**
   - `librdkafka` (`rd_kafka_pause_partitions` / `rd_kafka_resume_partitions`) thread-safe trên handle `IConsumer` và `ConfluentKafkaConsumerPort` đã bọc `NativeCallGuard`.
   - `EnqueuePause` và `EnqueueResume` trong `KafkaTransportConsumer` gọi `TryOnCurrentPort` trực tiếp thay vì xếp hàng vào `_pollCommands`, loại bỏ độ trễ chờ hết `PollTimeout` (50 ms) trước khi `librdkafka` tiếp tục phân phối message đã prefetch.
   - **Resume phòng thủ khi assign (`CooperativeSticky`):** `OnPartitionsAssigned` trên poll thread gọi `port.Resume(partitions)` và `worker.OnAssigned()` đặt lại `_appliedPaused = false` để không kẹt app-pause qua chu kỳ revoke → re-assign.
   - **Guard `_nextExpectedOffset` khi seek từ worker thread:** `TryAccept` (nhánh `Blocked` và nhánh tràn hàng đợi) chạy đồng bộ trên poll thread nên barrier `rd_kafka_seek` tự loại record cũ trước lần `Consume()` kế tiếp — không dùng `_nextExpectedOffset` ở hai nhánh này (chỉ giữ cờ phạm vi trạng thái tạm để không ghi đè seek đầu tiên trong cùng chu kỳ). Ngược lại, `SeekBackIfActive` từ worker thread vẫn xếp lệnh qua `_pollCommands` (do `IConsumer.Seek` của `Confluent.Kafka` không bảo đảm gọi đồng thời với `Consume`, và để tránh TOCTOU với record đã trả về từ `Consume` trước khi `Seek` chạy); `PartitionWorker` đặt `_nextExpectedOffset` cùng `_pendingSeekSequence`, dùng so sánh `<` (chấp nhận mọi record `>= k`, xử lý được khoảng trống retention/compaction), và **xóa ngay cờ khi lệnh seek thực thi trên poll thread (dù thành công hay thất bại)**. Nếu `Seek` thất bại hoặc port null, consumer ghi `RecordClientError` (không payload) và để partition tiếp tục ở vị trí hiện tại (at-least-once vẫn bảo toàn nhờ offset chưa store).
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

| Chỉ số | Trước (`4daf346`, 2.000 msg × 1) | Sau (20.000 msg × 3 repeats) |
|---|---:|---:|
| Throughput (Msg/s) | 44.7 msg/s | **29,094.4 msg/s** median (23,824.5 / 29,094.4 / 29,392.4) |
| Latency p50 | 2,428.93 ms | **46.40 ms** median (59.20 / 43.33 / 46.40) |
| Latency p99 | 39,649.28 ms | **94.59 ms** median (109.18 / 94.59 / 92.80) |
| Mất / Trùng | 0 / 0 | **0 / 0** (60,000 / 60,000 nhận đủ trên 3 lượt) |
