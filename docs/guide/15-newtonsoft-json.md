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
- **Khóa cấu hình sau khởi tạo:** Constructor gọi `JsonSerializer.Create(settings)` một lần (không đọc `JsonConvert.DefaultSettings` toàn cục). Mọi thay đổi trên object `JsonSerializerSettings` sau khi tạo serializer không làm thay đổi hành vi runtime.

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
2. Mặc định `MissingMemberHandling.Ignore` và `TypeNameHandling.None` của `NewtonsoftJsonMessageSerializer` sẽ đọc được payload PascalCase cũ, bỏ qua các field thừa hoặc `$type` dư thừa trong payload cũ một cách an toàn.
3. Định dạng xuất của `Serialize` luôn là UTF-8 **không BOM**, không thụt lề (`Formatting.None` trừ khi `settings.Formatting` đặt khác).

---

## 4. Khác biệt với Serializer mặc định (`System.Text.Json`)

| Đặc điểm | `SystemTextJsonMessageSerializer` (Mặc định) | `NewtonsoftJsonMessageSerializer` (Tùy chọn) |
|---|---|---|
| Đặt tên field mặc định | `camelCase` (`JsonSerializerDefaults.Web`) | `PascalCase` (`DefaultContractResolver`) |
| Attribute đổi tên field | `[JsonPropertyName("...")]` | `[JsonProperty("...")]` |
| Converter | `System.Text.Json.Serialization.JsonConverter` | `Newtonsoft.Json.JsonConverter` |
| Đa hình `$type` | Không hỗ trợ đọc CLR type từ wire | Tắt mặc định (`None`); nếu bật **bắt buộc** binder allow-list |
| Trailing content | Từ chối mặc định | Từ chối (kiểm tra hết reader sau giá trị gốc) |
| Thông điệp lỗi deserialize | Cố định `"Message payload could not be deserialized."` | Cố định `"Message payload could not be deserialized."` |

> [!IMPORTANT]
> **Không trộn lẫn wire format trong cùng một consumer group nếu không chủ đích:** Producer dùng `System.Text.Json` (camelCase) và consumer dùng `Newtonsoft.Json` (PascalCase) vẫn có thể đọc lẫn nhau với các property đơn giản vì `DefaultContractResolver` của Newtonsoft khớp không phân biệt hoa thường khi deserialize, **nhưng** tên field đánh dấu `[JsonPropertyName]` bên STJ sẽ không tự map sang `[JsonProperty]` bên Newtonsoft và các custom converter không tương thích lẫn nhau. Hãy thống nhất serializer trong giai đoạn chuyển đổi.

---

## 5. Bảo mật: `$type`, `AllowListSerializationBinder`, `MaxDepth` và Trailing Content

> [!WARNING]
> **Tuyệt đối không bật `TypeNameHandling` với `DefaultSerializationBinder`:** Khôi phục kiểu CLR tùy ý từ metadata `$type` trong payload đến từ broker hoặc outbox là lỗ hổng thực thi mã từ xa (RCE) kinh điển.

`NewtonsoftJsonMessageSerializer` ép các chốt chặn bảo mật sau ngay lúc khởi tạo:

1. **Chặn `TypeNameHandling != None` không có allow-list binder:**
   - Khi `settings.TypeNameHandling != TypeNameHandling.None`, `settings.SerializationBinder` **bắt buộc** phải được gán và **không** được là `DefaultSerializationBinder`; nếu thiếu hoặc dùng `DefaultSerializationBinder`, constructor sẽ ném `ArgumentException` ngay lúc cấu hình (`AddAsterMessaging`).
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

   - `AllowListSerializationBinder` chỉ resolve đúng các kiểu closed đã khai báo trong danh sách theo cặp `(AssemblyName, Type.FullName)`; mọi kiểu khác hoặc `$type` thiếu assembly name đều bị từ chối và chuyển thành `MessageRejectedException` (dead-letter ngay, không retry).
   - Khi `TypeNameHandling == TypeNameHandling.None` (mặc định), `MetadataPropertyHandling` giữ mặc định và mọi trường `$type` trong payload đều bị bỏ qua an toàn.

2. **Giới hạn độ sâu `MaxDepth = 64`:**
   - Nếu `settings` không đặt hoặc đặt `MaxDepth = null`, serializer tự gán `MaxDepth = 64` để ngăn tấn công DoS lồng JSON sâu quá mức.

3. **Từ chối trailing content và lỗi đồng nhất:**
   - `Deserialize` dùng `MemoryMarshal.TryGetArray` tránh copy mảng khi `ReadOnlyMemory<byte>` trỏ tới mảng, và tiếp tục gọi `reader.Read()` sau khi đọc xong object để từ chối dữ liệu thừa hoặc JSON ghép nối (`{...}{...}`).
   - Mọi payload rỗng, whitespace, `null`, kết quả không gán được cho `messageType`, `JsonException` (`JsonReaderException`, `JsonSerializationException`), `NotSupportedException`, `InvalidCastException` từ converter hay byte UTF-8 lỗi đều ném `MessageRejectedException("Message payload could not be deserialized.")` với `InnerException = null`, không bao giờ đưa nội dung payload hay exception gốc ra ngoài.

---

## 6. Lưu ý hiệu năng

`Newtonsoft.Json` thực hiện phản chiếu/cấp phát qua `StreamReader`/`JsonTextReader`/`StreamWriter`/`JsonTextWriter` (mỗi lần serialize/deserialize cấp phát lớn hơn và thông lượng thấp hơn `System.Text.Json`). Chỉ bật `Aster.Messaging.Serialization.NewtonsoftJson` cho các service thật sự cần tương thích legacy; số đo benchmark so sánh cụ thể sẽ được công bố trong báo cáo benchmark chính thức của dự án.
