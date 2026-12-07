# 04 — Object Mapping (`Aster.Mapping`)

`Aster.Mapping` là thư viện map đối tượng theo quy ước kết hợp cấu hình tường minh. Toàn bộ cấu hình được validate ngay khi gọi `BuildMapper()` (lúc startup) và biên dịch thành delegate bất biến, thread-safe (`IMapper`). Ghép với `Aster.Mapping.SourceGenerator` để sinh hàm `static partial` tại compile-time với dấu vân tay cấu trúc `v2`.

---

## 1. Cài đặt package

```xml
<ItemGroup>
  <PackageReference Include="Aster.Mapping" Version="1.0.0-rc.4" />
  <!-- Khuyến nghị thêm Source Generator nếu dùng [GenerateMappings] -->
  <PackageReference Include="Aster.Mapping.SourceGenerator" Version="1.0.0-rc.4" PrivateAssets="all" />
</ItemGroup>
```

---

## 2. Định nghĩa Model và Compile-Time Mapping (`[GenerateMappings]`)

```csharp
using Aster.Mapping;

namespace Catalog.Application;

public enum ProductStatus { Draft = 0, Active = 1 }
public enum ProductStatusDto { Active = 0, Draft = 1 } // Khác giá trị int nhưng khớp tên

public sealed class Category
{
    public string Title { get; set; } = string.Empty;
}

public sealed class Product
{
    public int Id { get; set; }
    public string ProductName { get; set; } = string.Empty;
    public ProductStatus Status { get; set; }
    public Category Category { get; set; } = new();
    public decimal Price { get; set; }
}

public sealed class CategoryDto
{
    public string Title { get; set; } = string.Empty;
}

public sealed class ProductDto
{
    public long Id { get; set; }                       // Widening lossless int -> long
    public string Name { get; set; } = string.Empty;   // Khác tên -> [MapMember]
    public ProductStatusDto Status { get; set; }       // Map enum theo tên chính xác
    public CategoryDto Category { get; set; } = new(); // Nested map trong cùng class
    public string InternalNote { get; set; } = "n/a";  // Bỏ qua -> [IgnoreMember]
}

[GenerateMappings(MaxDepth = 64)]
public static partial class CatalogMappings
{
    [MapMember(nameof(Product.ProductName), nameof(ProductDto.Name))]
    [IgnoreMember(nameof(ProductDto.InternalNote))]
    public static partial ProductDto ToDto(Product source);

    // Tùy chọn: map cập nhật vào instance có sẵn
    [MapMember(nameof(Product.ProductName), nameof(ProductDto.Name))]
    [IgnoreMember(nameof(ProductDto.InternalNote))]
    public static partial void ToDto(Product source, ProductDto destination);

    // Thành viên phức tạp (Category -> CategoryDto) bắt buộc có partial method cùng class
    public static partial CategoryDto ToDto(Category source);
}
```

---

## 3. Cấu hình `appsettings.json` / `IOptions` và đăng ký DI trong `Program.cs`

Bạn có thể cấu hình `MaxDepth` (`1..1024`, mặc định `64`) từ `appsettings.json`:

```json
{
  "Mapping": {
    "MaxDepth": 32
  }
}
```

```csharp
public sealed class MappingSettings
{
    public int MaxDepth { get; set; } = 64;
}
```

### Cách A: Trong ASP.NET Core Minimal API

```csharp
using System.Globalization;
using Aster.Mapping;
using Catalog.Application;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<MappingSettings>(
    builder.Configuration.GetSection("Mapping"));

var maxDepth = builder.Configuration
    .GetSection("Mapping")
    .Get<MappingSettings>()?.MaxDepth ?? 64;

builder.Services.AddAsterMapping(cfg =>
{
    cfg.MaxDepth = maxDepth;

    // 1. Đăng ký các hàm sinh bởi Aster.Mapping.SourceGenerator (kiểm tra fingerprint v2 lúc BuildMapper)
    CatalogMappings.RegisterAsterMappings(cfg);

    // 2. Map runtime cho trường hợp cần biểu thức lồng (MapFrom), ReverseMap hoặc AddConverter
    cfg.AddConverter<decimal, string>(v => v.ToString("0.00", CultureInfo.InvariantCulture));
    cfg.CreateMap<Product, ProductSummary>()
        .ForMember(d => d.CategoryTitle, o => o.MapFrom(s => s.Category.Title))
        .Ignore(d => d.DisplayTag);
});

var app = builder.Build();

app.MapPost("/products/preview", (Product input, IMapper mapper, IOptions<MappingSettings> _) =>
{
    // Gọi qua IMapper (dùng generated map nếu đã RegisterAsterMappings)
    var dto = mapper.Map<Product, ProductDto>(input);
    // Hoặc gọi trực tiếp hàm static partial nhanh nhất (không qua DI/IMapper)
    var directDto = CatalogMappings.ToDto(input);
    var summary = mapper.Map<Product, ProductSummary>(input);
    return Results.Ok(new { dto, directDto, summary });
});

app.Run();

public sealed class ProductSummary
{
    public int Id { get; set; }
    public string CategoryTitle { get; set; } = string.Empty;
    public string Price { get; set; } = string.Empty;
    public string DisplayTag { get; set; } = "default";
}
```

### Cách B: Trong Worker Service (`BackgroundService`)

`AddAsterMapping` đăng ký `IMapper` với lifetime **Singleton** (immutable & thread-safe), nên có thể inject `IMapper` trực tiếp vào `BackgroundService`:

```csharp
using Aster.Mapping;
using Catalog.Application;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

var maxDepth = builder.Configuration
    .GetSection("Mapping")
    .Get<MappingSettings>()?.MaxDepth ?? 64;

builder.Services.AddAsterMapping(cfg =>
{
    cfg.MaxDepth = maxDepth;
    CatalogMappings.RegisterAsterMappings(cfg);
});

builder.Services.AddHostedService<CatalogSyncWorker>();

using var host = builder.Build();
await host.RunAsync();

public sealed class CatalogSyncWorker(
    IMapper mapper,
    ILogger<CatalogSyncWorker> logger) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var product = new Product
        {
            Id = 1,
            ProductName = "Keyboard",
            Status = ProductStatus.Active,
            Category = new Category { Title = "Peripherals" },
            Price = 99m,
        };

        var dto = mapper.Map<Product, ProductDto>(product);
        logger.LogInformation("Mapped product {Name} ({Status})", dto.Name, dto.Status);
        return Task.CompletedTask;
    }
}
```

---

## 4. Quy tắc mapping quan trọng cần nhớ

1. **Khớp tên (exact trước, sau đó ASCII-only case-insensitive):**
   - Khớp chính xác phân biệt hoa/thường được ưu tiên trước.
   - So sánh không phân biệt hoa/thường chỉ gập **chữ cái ASCII (`A–Z` / `a–z`)** để hành vi giữa runtime và generator `netstandard2.0` khớp nhau tuyệt đối.
   - Nếu nhiều property nguồn khớp khi bỏ qua hoa/thường (ambiguity) ⇒ báo lỗi cấu hình.
2. **Không tự động flatten theo quy ước:**
   - `ProductSummary.CategoryTitle` sẽ **không** tự map từ `Product.Category.Title`. Phải khai báo tường minh `.ForMember(d => d.CategoryTitle, o => o.MapFrom(s => s.Category.Title))` trong `CreateMap`.
3. **Chỉ chuyển đổi số không mất dữ liệu (lossless widening):**
   - Ví dụ `int -> long`, `byte -> int`, `float -> double`, `int -> decimal` được phép ngầm định.
   - Chuyển đổi thu hẹp (`long -> int`, `double -> decimal`) hoặc trái dấu (`int -> uint`) bị từ chối lúc cấu hình trừ khi dùng `AddConverter<,>` hoặc `ForMember`/`MapFrom`.
4. **Quy tắc Enum:**
   - Map enum-sang-enum và enum-sang-string đối chiếu theo **tên thành viên**, không đối chiếu theo số nguyên bên dưới.
   - Nếu một enum có nhiều tên trùng giá trị số (alias), thành viên **khai báo đầu tiên theo thứ tự metadata** (`FieldInfo.MetadataToken`) được chọn tất định.
   - `[Flags]` enum không được map ngầm định; dùng `AddConverter<,>`.
5. **7 kiểu collection đích hỗ trợ ngầm định:**
   - `T[]`, `List<T>`, `IList<T>`, `ICollection<T>`, `IReadOnlyList<T>`, `IReadOnlyCollection<T>`, `IEnumerable<T>`.
   - Các kiểu khác (như `ImmutableArray<T>`, `ReadOnlyCollection<T>`) cần đăng ký `AddConverter<,>`.
6. **Map vào instance có sẵn (`Map(source, destination)`):**
   - Nếu map phụ thuộc constructor có tham số hoặc property `init`-only không được `Ignore`, lệnh gọi sẽ ném `MappingException`.
7. **Giới hạn Source Generator v1:**
   - Chưa hỗ trợ `AddConverter`, `ReverseMap()` hay `MapFrom(s => s.Nested.Prop)` trên `[GenerateMappings]` — các trường hợp đó cấu hình qua `MappingConfiguration` runtime.
   - `IMapper.Map(...)` dùng `MappingConfiguration.MaxDepth`; gọi thẳng `CatalogMappings.ToDto(...)` dùng `GenerateMappingsAttribute.MaxDepth`.
   - **Giới hạn `required` + constructor:** Nếu đích có member `required` chỉ được thỏa qua constructor không gắn `[SetsRequiredMembers]`, generator v1 không phát diagnostic `ASTER2xxx` mà trình biên dịch C# sẽ báo thẳng lỗi **`CS9035`**.

---

## 5. Lỗi thường gặp lúc startup, compile và runtime

### Bảng Diagnostics của `Aster.Mapping.SourceGenerator` (`ASTER2xxx`)

| Diagnostic | Mức độ | Ý nghĩa |
|---|---|---|
| `ASTER2001` | Error | Member đích chưa được map (thiếu nguồn hoặc thiếu `[MapMember]` / `[IgnoreMember]`). |
| `ASTER2002` | Error | Không có quy tắc chuyển đổi hợp lệ giữa kiểu nguồn và kiểu đích (ví dụ thu hẹp số). |
| `ASTER2003` | Error | Member kiểu phức tạp cần một partial method ánh xạ tương ứng trong **cùng** class `[GenerateMappings]`. |
| `ASTER2004` | Error | Tên member trong `[MapMember]` hoặc `[IgnoreMember]` không tồn tại hoặc không dùng được. |
| `ASTER2005` | Error | Khớp không phân biệt hoa/thường bị trùng nhiều member nguồn (ambiguous). |
| `ASTER2006` | Error | Không tìm thấy constructor thỏa mãn cho kiểu đích, hoặc cố `[IgnoreMember]` lên member `required` / tham số constructor bắt buộc. |
| `ASTER2007` | Error | Enum mapping không hợp lệ (thiếu tên member hoặc dùng `[Flags]`). |
| `ASTER2008` | Error | Khai báo class `[GenerateMappings]` không phải `static partial` hoặc chữ ký method `static partial` sai. |
| `ASTER2009` | Error | Trùng cặp `(TSource, TDestination)` cho cùng dạng method (`ToDto` create-new hoặc map-into). |
| `ASTER2010` | Warning | `GenerateMappings.MaxDepth` nằm ngoài `1..1024`; tự dùng mặc định `64`. |

### Lỗi validate lúc startup / runtime

| Ngoại lệ / Thông báo | Nguyên nhân | Cách khắc phục |
|---|---|---|
| `MappingConfigurationException` (chứa danh sách `Errors`) | Có member đích chưa map, trùng `CreateMap`/`AddConverter`, narrowing numeric hoặc thiếu tên enum lúc `AddAsterMapping` / `BuildMapper()`. | Đọc từng dòng trong `ex.Errors`, bổ sung `.ForMember(...)` / `.Ignore(...)` hoặc `AddConverter<,>`. |
| `MappingConfigurationException: Generated map for '... -> ...' is stale; rebuild the project that declares it.` | Kiểu nguồn/đích hoặc enum đã thay đổi nhưng assembly chứa `[GenerateMappings]` chưa được build lại nên sai fingerprint `v2`. | Clean & rebuild project chứa class `[GenerateMappings]` (và chạy `dotnet build-server shutdown` nếu cần). |
| `InvalidOperationException: BuildMapper() has already been called on this MappingConfiguration instance.` | Gọi `BuildMapper()` quá 1 lần hoặc sửa config sau khi đã build. | Chỉ gọi `BuildMapper()` một lần và tái sử dụng `IMapper` (Singleton). |
| `ArgumentOutOfRangeException: MaxDepth must be between 1 and 1024.` | Gán `MaxDepth <= 0` hoặc `> 1024`. | Đặt `MaxDepth` trong khoảng `1..1024`. |
| `MappingException` lúc runtime | Nguồn `null` map vào kiểu không nullable, chuỗi enum không khớp, hoặc đồ thị vòng lặp vượt quá `MaxDepth` / hết stack. | Kiểm tra null/giá trị enum hợp lệ, hoặc phá vòng tham chiếu ở DTO. |
