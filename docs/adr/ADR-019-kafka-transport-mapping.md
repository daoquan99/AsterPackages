# ADR-019: Ánh xạ transport Kafka

**Status:** Proposed (2026-11-30, Pha 7, quyết định của người dùng U2)

**Quyết định**

1. **Topic và group:** mỗi contract `name/vN` ứng với topic `aster.<name>.v<N>` (dùng cho publish). Mỗi endpoint `E` có một topic `E` dùng cho send point-to-point, và một consumer group `prefix+E` subscribe topic `E` cùng các topic contract của nó. Như vậy mỗi endpoint nhận mọi event, tương đương fanout của RabbitMQ. DLQ ở mức ASTER là topic `E.dead-letter`.
2. **Ack bằng cách lưu offset:** `enable.auto.offset.store=false`. Offset chỉ được store sau khi handler chạy xong, hoặc sau khi bản DLQ đã được ack. Commit chạy định kỳ, khi revoke và khi stop. Semantics là **at-least-once**: crash xảy ra trước commit thì message được giao lại. Không dùng Kafka transactions, không claim EOS.
3. **Concurrency:** tối đa `ConcurrentMessageLimit` partition chạy song song, trong một partition xử lý tuần tự. `Ordering=true` chỉ có nghĩa là thứ tự **trong cùng partition, theo `PartitionKey`**.
4. **Capability khai báo trung thực:** không hỗ trợ native DLQ, delayed redelivery, delayed delivery, prefetch, temporary endpoint hay transactions. Cấu hình nào cần các tính năng này sẽ fail lúc start.
5. **Send tới topic không tồn tại** trả `Routed=false`. Transport kiểm tra metadata trước khi produce và không tạo topic tự động.
6. **Bảo mật:** TLS luôn verify, không có option nào để tắt. Password SASL/SSL chỉ đi qua provider callback. Escape hatch `ClientProperties` có deny-list các key bảo mật hoặc ngữ nghĩa mà ASTER tự quản lý.
7. **Ảnh test:** `confluentinc/cp-kafka:7.9.0` ở chế độ KRaft.

**Phương án bị loại:**
- Retry topic có hẹn giờ (pause/seek): phức tạp và rủi ro cao cho v1, để dành sau.
- Dùng chung một group cho mọi endpoint: phá vỡ ngữ nghĩa fan-out.
- Commit đồng bộ sau mỗi message: chậm và không tăng thêm đảm bảo nào.
- Ack từng message ngoài thứ tự: offset Kafka đơn điệu nên không làm được.

**Hệ quả:** Contract suite có whitelist skip riêng, kèm test thay thế bắt buộc. Message đang được immediate retry chặn partition của nó. Kafka không có delivery count, nên `DeliveryCount` thường bằng 1.

**Revision R1 (2026-11-30)**
- B6: lỗi khi produce bản DLQ được chia làm hai loại. Lỗi tạm thời thì backoff. Lỗi không retry được (kích thước, định dạng, quyền) thì gửi bản rút gọn bỏ body, kèm header `aster-dlq-body-dropped=true` và offset gốc; lựa chọn ở đây ưu tiên liveness. Nếu bản rút gọn cũng lỗi thì chặn partition và health báo Unhealthy; lựa chọn ở đây ưu tiên không mất message.
- NIT5: group admin dùng `ConsumerGroupPrefix`; Inspect dùng `Assign` cộng watermark. NIT10: mở rộng deny-list. NIT11: đặt cố định `auto.offset.reset=earliest` và thêm epoch assignment để chặn `StoreOffset` sau revoke. NIT12: `DescribeTopicsAsync` có cache âm 1 s; prefix null thì log Warning.
- Q1.6/Q2.3: thêm port nội bộ cho consumer/producer/admin kèm fake, hàm thuần lọc log và map lỗi, hook rebalance/commit, và test rebalance trên 2 partition.
