# 15 — Serializer `Newtonsoft.Json` cho hệ thống Legacy (`Aster.Messaging.Serialization.NewtonsoftJson`)

Hướng dẫn này trình bày cách cài đặt, cấu hình và vận hành an toàn package mở rộng tùy chọn **`Aster.Messaging.Serialization.NewtonsoftJson`** để tích hợp `Newtonsoft.Json` với ASTER Messaging mà **không** đưa phụ thuộc `Newtonsoft.Json` vào core (`Aster.Messaging`).

---

## 1. Khi nào nên dùng `Newtonsoft.Json` (và khi nào giữ `System.Text.Json`)

Mặc định `Aster.Messaging` sử dụng `SystemTextJsonMessageSerializer` (`System.Text.Json` với `JsonSerializerDefaults.Web` — camelCase, cấp phát bộ nhớ thấp, không dùng `$type`). **Giữ `System.Text.Json` cho các hệ thống mới.**

Chỉ nên cài `Aster.Messaging.Serialization.NewtonsoftJson` khi bạn thuộc một trong các kịch bản tương thích sau:

- **Migrate từ hệ thống cũ dùng `Newtonsoft.Json`:** Cần giữ nguyên wire format PascalCase hoặc cấu trúc JSON đã tồn tại.
- **Contract có attribute của `Newtonsoft.Json`:** DTO/event đã gắn sẵn `[JsonProperty("...")]`, `[JsonConverter(typeof(...))]`, `[JsonObject]`, hoặc `[JsonConstructor]`.
- **Custom `JsonConverter` có sẵn:** Đang vận hành các converter phức tạp viết cho `Newtonsoft.Json` chưa thể chuyển ngay sang `System.Text.Json`.
- **Đọc message cũ còn tồn trong broker queue hoặc bảng Outbox:** Trong giai đoạn chuyển đổi (rolling migration), queue/outbox vẫn còn các bản ghi JSON viết bằng `Newtonsoft.Json`.
- **Yêu cầu tương thích từ hệ thống enterprise / đối tác:** Cần hành vi mặc định của `Newtonsoft.Json` (`DefaultContractResolver`, xử lý ngày/số/converter cũ).

---

## 2. Cài đặt và đăng ký (`UseNewtonsoftJson`)

Cài package mở rộng (cùng `Newtonsoft.Json` phiên bản `>= 13.0.3`; solution khóa ở `13.0.4` để tránh advisory DoS `GHSA-5crp-9r3c-p9vr` ở các bản `< 13.0.1`):

```bash
dotnet add package Aster.Messaging.Serialization.NewtonsoftJson
```

Đăng ký thông qua extension method `UseNewtonsoftJson(...)` trên `AsterMessagingBuilder` (gọi ngầm `builder.UseSerializer(new NewtonsoftJsonMessageSerializer(settings))`):

```csharp
using Aster.Messaging.Serialization.NewtonsoftJson;

builder.Services.AddAsterMessaging(m =>
{
    m.AddTransport<RabbitMqTransport>("rabbit", t => { /* ... */ });

    // Dùng hành vi mặc định của Newtonsoft.Json (PascalCase, MaxDepth = 64, TypeNameHandling = None)
    m.UseNewtonsoftJson();

    // Hoặc tuỳ chỉnh JsonSerializerSettings
    m.UseNewtonsoftJson(settings =>
    {
        settings.Converters.Add(new LegacyOrderTagConverter());
        settings.DateTimeZoneHandling = DateTimeZoneHandling.Utc;
    });

    m.AddConsumer<LegacyOrderCreatedConsumer>();
});
```

---

## 3. Giữ nguyên định dạng cũ, `[JsonProperty]` và Converter

`NewtonsoftJsonMessageSerializer` **không** ép camelCase. Hành vi mặc định giữ nguyên quy ước của `Newtonsoft.Json`:

- **`DefaultContractResolver` (PascalCase):** Tên property C# giữ nguyên chữ hoa đầu (`OrderId`, `TotalAmount`) trừ khi có `[JsonProperty]`.
- **`[JsonProperty("legacy_name")]`:** Giữ nguyên tên trường trên wire JSON cho cả serialize và deserialize.
- **`[JsonConverter]` và `settings.Converters`:** Cả converter gắn bằng attribute trên property/class lẫn converter đăng ký trong `JsonSerializerSettings.Converters` đều được chạy đúng như khi gọi `JsonSerializer` trực tiếp.
- **Khóa cấu hình sau khởi tạo (bản sao nông):** Constructor gọi `JsonSerializer.Create(settings)` một lần (không đọc `JsonConvert.DefaultSettings` toàn cục). Các thiết lập giá trị và danh sách `Converters` được snapshot khỏi các thay đổi tiếp theo trên `settings`, tuy nhiên đây là **bản sao nông**: các instance dùng chung truyền vào như `ContractResolver` hoặc từng `JsonConverter` vẫn chia sẻ tham chiếu nếu bạn tự thay đổi trạng thái bên trong chúng.

Ví dụ contract legacy:

```csharp
using Aster.Messaging;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;

[AsterMessage("orders.legacy-created", 1)]
public sealed class LegacyOrderCreated
{
    [JsonProperty("legacy_order_id")]
    public string OrderId { get; init; } = string.Empty;

    public decimal Amount { get; init; }

    [JsonConverter(typeof(StringEnumConverter))]
    public OrderPriority Priority { get; init; }
}
```

### Đọc message cũ còn trong queue hoặc Outbox

Khi đọc message cũ còn tồn trong queue/outbox:

1. Đăng ký consumer hoặc gọi `m.AddMessageContract<LegacyOrderCreated>()` để contract `[AsterMessage(Name, Version)]` khớp với metadata của envelope cũ nằm trong allow-list của `IMessageContractRegistry`.
2. Mặc định `MissingMemberHandling.Ignore` và `TypeNameHandling.None` cùng `DenyAllSerializationBinder` của `NewtonsoftJsonMessageSerializer` sẽ đọc được payload PascalCase cũ và bỏ qua field thừa hoặc `$type` không kích hoạt trên contract không gắn attribute type-handling. Nếu contract/property gắn `[JsonProperty(TypeNameHandling=...)]` hoặc `[JsonObject(ItemTypeNameHandling=...)]`, mọi `$type` đều bị từ chối mặc định trừ khi cấu hình `AllowListSerializationBinder`.
3. Định dạng xuất của `Serialize` luôn là UTF-8 **không BOM**, không thụt lề (`Formatting.None` trừ khi `settings.Formatting` đặt khác).

---

## 4. Khác biệt với Serializer mặc định (`System.Text.Json`)

| Đặc điểm | `SystemTextJsonMessageSerializer` (Mặc định) | `NewtonsoftJsonMessageSerializer` (Tùy chọn) |
|---|---|---|
| Đặt tên field mặc định | `camelCase` (`JsonSerializerDefaults.Web`) | `PascalCase` (`DefaultContractResolver`) |
| Attribute đổi tên field | `[JsonPropertyName("...")]` | `[JsonProperty("...")]` |
| Converter | `System.Text.Json.Serialization.JsonConverter` | `Newtonsoft.Json.JsonConverter` |
| Đa hình `$type` | Không hỗ trợ đọc CLR type từ wire | Mặc định deny-all (`DenyAllSerializationBinder`); mọi `$type` (settings hay attribute) chỉ resolve qua custom binder (allow-list) |
| Trailing content | Từ chối mặc định | Từ chối (kiểm tra hết reader sau giá trị gốc) |
| Thông điệp lỗi deserialize | Cố định `"Message payload could not be deserialized."` | Cố định `"Message payload could not be deserialized."` |

> [!IMPORTANT]
> **Không trộn lẫn wire format trong cùng một consumer group nếu không chủ đích:** Producer dùng `System.Text.Json` (camelCase) và consumer dùng `Newtonsoft.Json` (PascalCase) vẫn có thể đọc lẫn nhau với các property đơn giản vì `DefaultContractResolver` của Newtonsoft khớp không phân biệt hoa thường khi deserialize, **nhưng** tên field đánh dấu `[JsonPropertyName]` bên STJ sẽ không tự map sang `[JsonProperty]` bên Newtonsoft và các custom converter không tương thích lẫn nhau. Hãy thống nhất serializer trong giai đoạn chuyển đổi.

---

## 5. Bảo mật: `$type`, `AllowListSerializationBinder`, `MaxDepth` và Trailing Content

> [!WARNING]
> **Tuyệt đối không bật `TypeNameHandling` với `DefaultSerializationBinder`:** Khôi phục kiểu CLR tùy ý từ metadata `$type` trong payload đến từ broker hoặc outbox là lỗ hổng thực thi mã từ xa (RCE) kinh điển.

`NewtonsoftJsonMessageSerializer` ép các chốt chặn bảo mật sau ngay lúc khởi tạo:

1. **Mặc định deny-all cho mọi `$type` (settings, attribute và `IContractResolver`):**
   - Khi `settings.TypeNameHandling != TypeNameHandling.None`, `settings.SerializationBinder` **bắt buộc** phải là custom binder an toàn — từ chối `null`, `DefaultSerializationBinder`, mọi lớp con kế thừa `DefaultSerializationBinder`, và adaptor legacy `JsonSerializerSettings.Binder` khi bọc `DefaultSerializationBinder`; vi phạm ném `ArgumentException` ngay lúc cấu hình (`AddAsterMessaging`). (Lưu ý: không tự viết wrapper `ISerializationBinder` tùy biến ủy quyền về `DefaultSerializationBinder`, vì runtime không thể phát hiện chắc chắn mọi wrapper tùy biến.)
   - Khi không có custom binder (kể cả mặc định `TypeNameHandling.None`), serializer tự gán binder nội bộ deny-all (`DenyAllSerializationBinder`). Nhờ đó, **mọi** `$type` — dù bật qua `settings`, `[JsonProperty(TypeNameHandling=...)]`, `[JsonProperty(ItemTypeNameHandling=...)]`, `[JsonObject(ItemTypeNameHandling=...)]`, `[JsonArray]`/`[JsonDictionary]`, hay `IContractResolver` — đều bị từ chối và chỉ có thể resolve thông qua binder người dùng cung cấp.
   - Package cung cấp sẵn **`AllowListSerializationBinder`** để dùng an toàn khi hệ thống legacy cần `$type`:

   ```csharp
   m.UseNewtonsoftJson(settings =>
   {
       settings.TypeNameHandling = TypeNameHandling.Auto;
       settings.SerializationBinder = new AllowListSerializationBinder(
       [
           typeof(CardPaymentDetails),
           typeof(BankTransferDetails),
       ]);
   });
   ```

   - `AllowListSerializationBinder` chuẩn hoá bỏ `Version`/`Culture`/`PublicKeyToken` (ở cả tên ngoài lẫn bên trong `[[...]]` của generic đóng như `Wrapper<Inner>`) cho cả `BindToName` và `BindToType`, và chỉ resolve đúng các kiểu closed đã khai báo trong danh sách; mọi kiểu khác hoặc `$type` thiếu assembly name đều bị từ chối và chuyển thành `MessageRejectedException` (dead-letter ngay, không retry).
   - Khi `TypeNameHandling == TypeNameHandling.None` và contract không dùng attribute/resolver type-handling, `$type` không được kích hoạt và bị bỏ qua; nếu attribute/resolver kích hoạt `$type` mà không có binder allow-list, payload bị từ chối bằng `MessageRejectedException`.

2. **Giới hạn độ sâu `MaxDepth = 64`:**
   - Nếu `settings` không đặt hoặc đặt `MaxDepth = null`, serializer tự gán `MaxDepth = 64` để ngăn tấn công DoS lồng JSON sâu quá mức.

3. **UTF-8 nghiêm ngặt, từ chối trailing content và lỗi đồng nhất:**
   - `Deserialize` dùng `MemoryMarshal.TryGetArray` tránh copy mảng khi `ReadOnlyMemory<byte>` trỏ tới mảng, chỉ tự bóc BOM UTF-8 (`EF BB BF`) nếu có và giải mã UTF-8 nghiêm ngặt (`detectEncodingFromByteOrderMarks: false`, `throwOnInvalidBytes: true`) để từ chối BOM UTF-16/UTF-32 cũng như byte UTF-8 lỗi, đồng thời tiếp tục gọi `reader.Read()` sau khi đọc xong object để từ chối dữ liệu thừa hoặc JSON ghép nối (`{...}{...}`).
   - Mọi payload rỗng, chỉ có BOM, whitespace, `null`, kết quả không gán được cho `messageType`, `JsonException` (`JsonReaderException`, `JsonSerializationException`), `NotSupportedException`, `InvalidCastException`, `FormatException`, `OverflowException` từ converter hay byte UTF-8 lỗi / non-UTF-8 (`DecoderFallbackException`) đều ném `MessageRejectedException("Message payload could not be deserialized.")` với `InnerException = null`, không bao giờ đưa nội dung payload hay exception gốc ra ngoài.

---

## 6. Lưu ý hiệu năng

`Newtonsoft.Json` thực hiện phản chiếu/cấp phát qua `StreamReader`/`JsonTextReader`/`StreamWriter`/`JsonTextWriter` (mỗi lần serialize/deserialize cấp phát lớn hơn và thông lượng thấp hơn `System.Text.Json`). Chỉ bật `Aster.Messaging.Serialization.NewtonsoftJson` cho các service thật sự cần tương thích legacy; số đo benchmark so sánh cụ thể sẽ được công bố trong báo cáo benchmark chính thức của dự án.
