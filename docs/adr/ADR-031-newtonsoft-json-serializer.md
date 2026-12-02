# ADR-031: `Aster.Messaging.Serialization.NewtonsoftJson` (Optional Legacy Serializer)

**Status:** Proposed (2026-12-02)

## Bối cảnh

ASTER Messaging sử dụng `SystemTextJsonMessageSerializer` (`System.Text.Json`, `JsonSerializerDefaults.Web` / camelCase) làm serializer mặc định trong core (`Aster.Messaging`). Tuy nhiên, các hệ thống legacy đang migrate sang ASTER thường có:
- Payload JSON đã tồn tại trong broker hoặc outbox dùng quy ước PascalCase mặc định của `Newtonsoft.Json`.
- Hợp đồng sự kiện gắn thuộc tính `[JsonProperty]` hoặc `[JsonConverter]` của `Newtonsoft.Json`.
- Custom `JsonConverter` viết sẵn cho `Newtonsoft.Json`.
- Yêu cầu tương thích định dạng JSON cũ cho khách hàng enterprise.

Đưa `Newtonsoft.Json` vào `Aster.Messaging` core sẽ kéo phụ thuộc bên thứ ba vào mọi người dùng không cần nó và làm tăng bề mặt rủi ro bảo mật (`TypeNameHandling`).

## Quyết định

1. **Package mở rộng độc lập, không sửa core:**
   - Tạo package tùy chọn `Aster.Messaging.Serialization.NewtonsoftJson` (`net8.0;net10.0;net11.0`, packable, `PublicApiAnalyzers`).
   - Core (`Aster.Messaging`, `Aster.Messaging.Abstractions`, và mọi package khác) giữ nguyên 100%, không tham chiếu `Newtonsoft.Json` và không thêm API mới.
   - Package mới cắm vào runtime chỉ qua API public sẵn có: `IMessageSerializer` và `AsterMessagingBuilder.UseSerializer(IMessageSerializer)`.
   - CPM `Directory.Packages.props` khóa `Newtonsoft.Json` phiên bản stable mới nhất `13.0.4` (`>= 13.0.3`, tránh advisory DoS `GHSA-5crp-9r3c-p9vr` ở các bản `< 13.0.1`).

2. **Public API (`namespace Aster.Messaging.Serialization.NewtonsoftJson`):**
   - `public sealed class NewtonsoftJsonMessageSerializer : IMessageSerializer` — constructor `(JsonSerializerSettings? settings = null)`, `ContentType => "application/json"`, `Serialize(object, Type)`, `Deserialize(ReadOnlyMemory<byte>, Type)`.
   - `public static class AsterMessagingBuilderNewtonsoftJsonExtensions` — `UseNewtonsoftJson(this AsterMessagingBuilder builder, Action<JsonSerializerSettings>? configure = null)` tạo `JsonSerializerSettings` mặc định, gọi `configure`, tạo `NewtonsoftJsonMessageSerializer`, gọi `builder.UseSerializer(...)`, và trả về `builder`.
   - `public sealed class AllowListSerializationBinder : ISerializationBinder` — constructor `(IEnumerable<Type> allowedTypes)` chỉ resolve các kiểu closed được khai báo tường minh trong danh sách dựa trên tên đầy đủ đã chuẩn hoá (`Type.FullName` lược bỏ `Version`/`Culture`/`PublicKeyToken` ở cả tên ngoài lẫn bên trong `[[...]]` của generic arguments) và tên assembly rút gọn (`Assembly.GetName().Name`); cả `BindToName` và `BindToType` đều chuẩn hoá key tương thích với cả `TypeNameAssemblyFormatHandling.Simple` và `Full`; mọi kiểu khác hoặc thiếu assembly name đều ném `JsonSerializationException`.

3. **Giữ hành vi Newtonsoft mặc định:**
   - Không ép camelCase hay sửa `ContractResolver`; giữ mặc định `DefaultContractResolver` (PascalCase), tôn trọng `[JsonProperty]`, `[JsonConverter]`, và `Converters` từ settings để tương thích với wire format cũ.
   - Khác biệt với `SystemTextJsonMessageSerializer` (camelCase mặc định) được ghi rõ trong tài liệu hướng dẫn.

4. **Kiểm soát bảo mật bắt buộc tại thời điểm khởi tạo:**
   - **Mọi `$type` đều deny-all theo mặc định:** `TypeNameHandling != TypeNameHandling.None` chỉ được phép khi `SerializationBinder` được cấu hình và là custom binder an toàn — từ chối `null`, `DefaultSerializationBinder`, mọi lớp kế thừa `DefaultSerializationBinder` (`is DefaultSerializationBinder`), và adaptor legacy `SerializationBinderAdapter` (`JsonSerializerSettings.Binder`) khi bọc `DefaultSerializationBinder` hoặc không xác định được inner binder an toàn; vi phạm ném `ArgumentException` ngay trong constructor với thông điệp hướng dẫn không chứa dữ liệu nhạy cảm. (Lưu ý: nếu caller tự viết một `ISerializationBinder` tùy biến bọc ngầm `DefaultSerializationBinder` ngoài `SerializationBinderAdapter`, runtime không thể phát hiện chắc chắn nên caller phải tự tránh ủy quyền về `DefaultSerializationBinder`.)
   - Khi không có custom binder hợp lệ (kể cả cấu hình mặc định `TypeNameHandling.None`), serializer tự gán binder nội bộ `DenyAllSerializationBinder` (`BindToType` luôn ném `JsonSerializationException` với thông điệp cố định ⇒ `MessageRejectedException`; `BindToName` giữ `Assembly.GetName().Name` / `Type.FullName` để serialize contract có attribute vẫn chạy). Nhờ đó, **mọi** `$type` (từ `settings.TypeNameHandling`, `[JsonProperty(TypeNameHandling=...)]`, `[JsonProperty(ItemTypeNameHandling=...)]`, `[JsonObject(ItemTypeNameHandling=...)]`, `[JsonArray]`/`[JsonDictionary]` hay `IContractResolver` tùy biến) chỉ có thể được resolve qua binder do người dùng cấp (như `AllowListSerializationBinder`); mặc định luôn là deny-all. Khi không kích hoạt `TypeNameHandling` ở settings hay attribute/resolver, `$type` trong payload bị bỏ qua mà không gọi `BindToType`.
   - `MaxDepth` mặc định hoặc khi caller truyền `null` được ép về `64` trên `JsonSerializer` (không cho `MaxDepth = null` gây lỗ hổng đệ quy không giới hạn).
   - Tạo `JsonSerializer.Create(settings)` một lần trong constructor (không dùng `CreateDefault` đọc `JsonConvert.DefaultSettings` toàn cục). Đây là **bản sao nông (shallow snapshot)**: các giá trị cấu hình nguyên thủy và danh sách `Converters` được tách biệt khỏi các chỉnh sửa tiếp theo trên `settings`, nhưng các reference object có trạng thái thay đổi được truyền vào (như `ContractResolver` hoặc từng instance `JsonConverter`) vẫn dùng chung nếu caller tự sửa đổi trạng thái nội tại của chúng.

5. **Serialize & Deserialize:**
   - **Serialize:** Xuất UTF-8 không BOM (`encoderShouldEmitUTF8Identifier: false`), giữ `Formatting` theo `settings` (mặc định `Formatting.None`, không thụt lề), ghi qua `MemoryStream` + `StreamWriter` + `JsonTextWriter`, trả `ReadOnlyMemory<byte>` (dùng `MemoryStream.TryGetBuffer` tránh copy phụ khi có thể). Tham số null ném `ArgumentNullException`.
   - **Deserialize:** Dùng `MemoryMarshal.TryGetArray` để đọc trực tiếp từ `ReadOnlyMemory<byte>` không copy khi được (fallback `ToArray()` khi backing memory không phải mảng), chỉ tự bóc BOM UTF-8 tường minh (`EF BB BF`) nếu có và mở `StreamReader` với `detectEncodingFromByteOrderMarks: false` cùng `UTF8Encoding(false, throwOnInvalidBytes: true)` để giải mã UTF-8 nghiêm ngặt (từ chối byte UTF-8 không hợp lệ và mọi BOM UTF-16/UTF-32), qua `JsonTextReader`.
   - **Từ chối trailing content:** Sau `_serializer.Deserialize`, tiếp tục đọc `while (jsonReader.Read())` (chỉ bỏ qua `JsonToken.Comment` giống hành vi `CheckAdditionalContent = true` của Newtonsoft). Lý do: `JsonSerializerSettings.CheckAdditionalContent` mặc định là `false` trong `Newtonsoft.Json`; nếu không đọc hết stream, payload bị nối ghép (`{...}{...}`) hoặc rác ở cuối (`{...} trailing`) sẽ bị bỏ qua âm thầm thay vì bị từ chối như `SystemTextJsonMessageSerializer`.
   - **Thông điệp lỗi cố định:** Payload rỗng, chỉ có BOM, whitespace, `null`, kết quả không gán được cho `messageType`, `JsonException` (gồm `JsonReaderException` và `JsonSerializationException`), `NotSupportedException`, `InvalidCastException`, `FormatException`, `OverflowException` từ converter, hoặc byte UTF-8 không hợp lệ / BOM non-UTF-8 (`DecoderFallbackException`) đều ném `MessageRejectedException("Message payload could not be deserialized.")` với `InnerException = null` và tuyệt đối không kèm payload hay `ex.Message`.

6. **Ranh giới kiến trúc:**
   - `Aster.Architecture.Tests` khóa cứng: chỉ `Aster.Messaging.Serialization.NewtonsoftJson` (và `Aster.Messaging.Serialization.NewtonsoftJson.Tests`) được phép tham chiếu `Newtonsoft.Json` trong `src/` và test; `Aster.Messaging` core và mọi package khác bị cấm.

## Hệ quả

- Người dùng mới tiếp tục dùng `System.Text.Json` mà không mang phụ thuộc `Newtonsoft.Json`.
- Đội ngũ migrate hệ legacy giữ nguyên contract và wire JSON cũ bằng cách cài thêm một package tùy chọn và gọi `.UseNewtonsoftJson(...)`.
- Mọi đường dẫn giải mã `$type` (qua `JsonSerializerSettings`, attribute trên contract/property, hay `IContractResolver`) đều mặc định deny-all (`DenyAllSerializationBinder`) và chỉ có thể resolve thông qua binder allow-list tường minh do người dùng cung cấp (`AllowListSerializationBinder` hoặc `ISerializationBinder` tùy biến), đóng lớp rủi ro RCE của `TypeNameHandling`.
- Chi phí cấp phát bộ nhớ và CPU khi serialize/deserialize bằng `Newtonsoft.Json` cao hơn `System.Text.Json`; kết quả đo benchmark cụ thể được ghi riêng trong báo cáo hiệu năng.

## Phương án bị loại

- **Nhúng `Newtonsoft.Json` vào `Aster.Messaging`:** Vi phạm nguyên tắc giữ core tối giản, kéo dependency bên thứ ba cho mọi consumer.
- **Ép `CamelCasePropertyNamesContractResolver` làm mặc định:** Phá vỡ mục tiêu tương thích ngược với payload PascalCase và thuộc tính của hệ thống legacy.
- **Cho phép `TypeNameHandling` với `DefaultSerializationBinder`:** Mở lỗ hổng deserialization RCE trên payload broker/outbox không tin cậy.
