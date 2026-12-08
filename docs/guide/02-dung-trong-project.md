# 02 — Đưa ASTER vào project của bạn

Khi dùng ASTER từ mã nguồn vừa build (trước hoặc ngoài NuGet.org), bạn có **3 cách** tích hợp vào project ứng dụng. Bảng dưới đây tóm tắt để chọn nhanh:

| Tiêu chí | Cách 1: Feed NuGet cục bộ *(khuyến nghị)* | Cách 2: `ProjectReference` | Cách 3: Tham chiếu DLL trực tiếp |
|---|---|---|---|
| Tự kéo dependency bắc cầu | Có (NuGet tự giải quyết theo TFM) | Có (MSBuild tự kéo) | **Không** (phải khai báo tay toàn bộ) |
| Phù hợp khi đang sửa code ASTER song song | Trung bình (cần pack lại) | **Tốt nhất** (edit & F5 trực tiếp) | Kém (phải rebuild + copy/trỏ tay) |
| Tương thích Source Generator | Chuẩn (`PrivateAssets="all"`) | Cần `OutputItemType="Analyzer" ReferenceOutputAssembly="false"` | Phải dùng `<Analyzer Include=...>` riêng |
| Hỗ trợ Central Package Management (CPM) | Chuẩn | Tách biệt với `Directory.Packages.props` của ASTER | Không qua NuGet cho `Aster.*` |
| Khuyến nghị | **Dùng mặc định cho mọi app** | Dùng khi phát triển/debug cùng source ASTER | **Tránh dùng trừ khi bắt buộc** |

---

## Cách 1: Feed NuGet cục bộ (Khuyến nghị)

### Bước 1 — Pack toàn bộ 23 package ra thư mục cục bộ

Mở terminal tại thư mục gốc của repo ASTER và chạy:

```powershell
# Đóng gói toàn bộ 21 runtime package + 2 source generator vào D:\LocalNuGet
dotnet pack Aster.slnx -c Release -o D:\LocalNuGet
```

> **Cạm bẫy cache cùng version (rất hay gặp):**
> Khi bạn giữ nguyên `<Version>1.0.0-rc.5</Version>` và `dotnet pack` lại sau khi sửa code, NuGet sẽ đọc bản cũ đang nằm trong cache toàn cục (`%USERPROFILE%\.nuget\packages` trên Windows hoặc `~/.nuget/packages` trên Linux/macOS) thay vì nạp `.nupkg` mới từ `D:\LocalNuGet`!
>
> Có **2 cách tránh**:
> 1. **Tăng suffix local mỗi lần pack (khuyến nghị):**
>    ```powershell
>    dotnet pack Aster.slnx -c Release -p:Version=1.0.0-local.1 -o D:\LocalNuGet
>    # Lần sửa tiếp theo tăng lên 1.0.0-local.2, ...
>    ```
> 2. **Hoặc xóa cache global-packages trước khi restore:**
>    ```powershell
>    dotnet nuget locals global-packages --clear
>    ```

### Bước 2 — Tạo `nuget.config` trong repo ứng dụng của bạn

Đặt `nuget.config` ở thư mục gốc solution/project của bạn (kèm `<packageSourceMapping>` để chỉ tìm `Aster.*` ở feed cục bộ, các gói Microsoft/bên thứ ba vẫn lấy từ `nuget.org`):

```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="local-aster" value="D:\LocalNuGet" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="local-aster">
      <package pattern="Aster.*" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
```

> Nếu build trên Linux/macOS, thay `D:\LocalNuGet` bằng đường dẫn thư mục tương ứng (ví dụ `/home/<user>/local-nuget`) hoặc đường dẫn tương đối tới `nuget.config`.

### Bước 3A — Khai báo `PackageReference` trực tiếp trong `.csproj`

Chỉ cài những package mà ứng dụng thực sự dùng. Hai gói `*.SourceGenerator` luôn đặt `PrivateAssets="all"` để không bị đóng gói thành dependency chạy runtime nếu project của bạn lại là một library:

```xml
<Project Sdk="Microsoft.NET.Sdk.Web">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
  </PropertyGroup>

  <ItemGroup>
    <!-- Mediator + Source Generator -->
    <PackageReference Include="Aster.Mediator" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Mediator.SourceGenerator" Version="1.0.0-local.1" PrivateAssets="all" />

    <!-- Mapping + Source Generator -->
    <PackageReference Include="Aster.Mapping" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Mapping.SourceGenerator" Version="1.0.0-local.1" PrivateAssets="all" />

    <!-- Messaging + Transports (chọn transport cần dùng) -->
    <PackageReference Include="Aster.Messaging" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Messaging.Transport.InMemory" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Messaging.Transport.RabbitMQ" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Messaging.Transport.Kafka" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Messaging.Transport.Redis" Version="1.0.0-local.1" />

    <!-- Persistence (OutboxDispatcher, EF Core, Dapper hoặc MongoDB) -->
    <PackageReference Include="Aster.Messaging.Persistence" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Messaging.Persistence.SqlServer" Version="1.0.0-local.1" />
    <!-- Hoặc PostgreSQL (EF Core): Aster.Messaging.Persistence.PostgreSql -->
    <!-- Hoặc Dapper (không EF Core): Aster.Messaging.Persistence.Dapper.SqlServer / .Dapper.PostgreSql -->
    <!-- Hoặc MongoDB (không EF Core): Aster.Messaging.Persistence.MongoDb -->

    <!-- Legacy Serialization (tùy chọn), Observability & Health Checks -->
    <!-- <PackageReference Include="Aster.Messaging.Serialization.NewtonsoftJson" Version="1.0.0-local.1" /> -->
    <PackageReference Include="Aster.Messaging.OpenTelemetry" Version="1.0.0-local.1" />
    <PackageReference Include="Aster.Messaging.HealthChecks" Version="1.0.0-local.1" />
  </ItemGroup>
</Project>
```

### Bước 3B — Dùng chung với Central Package Management (`Directory.Packages.props`)

Nếu solution của bạn bật Central Package Management (CPM), đặt version tại `Directory.Packages.props` ở thư mục gốc solution của bạn:

```xml
<!-- Directory.Packages.props (trong repo ứng dụng của bạn) -->
<Project>
  <PropertyGroup>
    <ManagePackageVersionsCentrally>true</ManagePackageVersionsCentrally>
  </PropertyGroup>
  <ItemGroup>
    <PackageVersion Include="Aster.Mediator" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Mediator.SourceGenerator" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Mapping" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Mapping.SourceGenerator" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Transport.InMemory" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Transport.RabbitMQ" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Transport.Kafka" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Transport.Redis" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence.EFCore" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence.SqlServer" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence.PostgreSql" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence.Dapper" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence.Dapper.SqlServer" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence.Dapper.PostgreSql" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Persistence.MongoDb" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.Serialization.NewtonsoftJson" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.OpenTelemetry" Version="1.0.0-local.1" />
    <PackageVersion Include="Aster.Messaging.HealthChecks" Version="1.0.0-local.1" />
  </ItemGroup>
</Project>
```

Khi đó `.csproj` bỏ thuộc tính `Version="..."`, chỉ giữ `PrivateAssets="all"` cho các gói generator:

```xml
<ItemGroup>
  <PackageReference Include="Aster.Mediator" />
  <PackageReference Include="Aster.Mediator.SourceGenerator" PrivateAssets="all" />
  <PackageReference Include="Aster.Mapping" />
  <PackageReference Include="Aster.Mapping.SourceGenerator" PrivateAssets="all" />
</ItemGroup>
```

---

## Cách 2: `ProjectReference` trực tiếp vào mã nguồn

Dùng cách này khi bạn vừa phát triển ứng dụng vừa sửa trực tiếp mã nguồn trong `src/` của ASTER để debug ngay không cần `dotnet pack`.

- **Ưu điểm:** Step-into trực tiếp vào code ASTER, sửa xong build lại là ăn ngay.
- **Nhược điểm:**
  - Nếu tham chiếu tới `*.SourceGenerator.csproj`, **bắt buộc** thêm `OutputItemType="Analyzer" ReferenceOutputAssembly="false"` (nếu thiếu hai thuộc tính này, MSBuild sẽ không chạy Roslyn generator mà lại cố copy assembly `netstandard2.0` như thư viện thường).
  - Các `.csproj` nằm trong repo ASTER đọc `Directory.Build.props`, `Directory.Build.targets` và `Directory.Packages.props` của repo ASTER, nên vẫn cần các SDK/feed tương ứng khi restore.

Ví dụ file `.csproj` đặt ở thư mục ngang hàng (hoặc ngoài repo ASTER) trỏ vào đường dẫn nguồn `D:\Projects\AsterPackages`:

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net10.0</TargetFramework>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
  </PropertyGroup>

  <ItemGroup>
    <!-- Runtime libraries -->
    <ProjectReference Include="D:\Projects\AsterPackages\src\Mediator\Aster.Mediator\Aster.Mediator.csproj" />
    <ProjectReference Include="D:\Projects\AsterPackages\src\Mapping\Aster.Mapping\Aster.Mapping.csproj" />
    <ProjectReference Include="D:\Projects\AsterPackages\src\Messaging\Aster.Messaging\Aster.Messaging.csproj" />
    <ProjectReference Include="D:\Projects\AsterPackages\src\Messaging\Aster.Messaging.Transport.InMemory\Aster.Messaging.Transport.InMemory.csproj" />

    <!-- Source Generators PHẢI gắn OutputItemType="Analyzer" và ReferenceOutputAssembly="false" -->
    <ProjectReference Include="D:\Projects\AsterPackages\src\Mediator\Aster.Mediator.SourceGenerator\Aster.Mediator.SourceGenerator.csproj"
                      OutputItemType="Analyzer"
                      ReferenceOutputAssembly="false" />
    <ProjectReference Include="D:\Projects\AsterPackages\src\Mapping\Aster.Mapping.SourceGenerator\Aster.Mapping.SourceGenerator.csproj"
                      OutputItemType="Analyzer"
                      ReferenceOutputAssembly="false" />

    <!-- Dependency của chính app bạn (nếu app chưa có Web SDK / Hosting) -->
    <PackageReference Include="Microsoft.Extensions.DependencyInjection" Version="10.0.15" />
  </ItemGroup>
</Project>
```

> Nếu đặt project mới vào trong cây thư mục của repo ASTER, nhớ thêm vào `Aster.slnx` hoặc cô lập cấu hình nếu không muốn bị dính `TreatWarningsAsErrors` / CPM của ASTER. Đặt ở thư mục ngoài repo thường sạch và an toàn hơn.

---

## Cách 3: Tham chiếu DLL trực tiếp (`<Reference>` + `<Analyzer>`)

> **Khuyến nghị:** **Không dùng cách này trừ khi bắt buộc** (ví dụ môi trường build cô lập hoàn toàn không cho tạo feed NuGet cục bộ). Cách 1 (feed NuGet cục bộ) giải quyết tự động mọi thứ mà cách 3 phải làm bằng tay.

### Hạn chế của tham chiếu DLL trực tiếp

1. **Không tự kéo dependency bắc cầu:** File `.dll` không mang theo thông tin NuGet dependency. Bạn phải tự thêm đầy đủ các `Aster.*.dll` nền tảng lẫn toàn bộ thư viện bên thứ ba (`Microsoft.Extensions.*`, `RabbitMQ.Client`, `Confluent.Kafka`, `Microsoft.EntityFrameworkCore.*`, `OpenTelemetry.Api`, `Microsoft.Extensions.Diagnostics.HealthChecks`...).
2. **Dễ lệch phiên bản theo TFM:** Phải trỏ đúng thư mục `bin/Release/<tfm>/` khớp với `<TargetFramework>` của project (`net8.0`, `net10.0`, hoặc `net11.0`).
3. **Source Generator không dùng `<Reference>`:** Analyzer phải khai báo bằng `<Analyzer Include="..." />` trỏ tới thư mục **`netstandard2.0`**.

### Đường dẫn DLL sau khi chạy `dotnet build Aster.slnx -c Release`

Giả sử TFM của app bạn là `<tfm>` (`net10.0`, `net8.0` hoặc `net11.0`):

- **Runtime DLLs:** `src\<Nhóm>\<Project>\bin\Release\<tfm>\<Project>.dll`
- **Source Generator DLLs:**
  - `src\Mediator\Aster.Mediator.SourceGenerator\bin\Release\netstandard2.0\Aster.Mediator.SourceGenerator.dll`
  - `src\Mapping\Aster.Mapping.SourceGenerator\bin\Release\netstandard2.0\Aster.Mapping.SourceGenerator.dll`

### Bảng dependency bắc cầu bắt buộc khi dùng DLL trực tiếp

| Khi tham chiếu DLL | Phải tự thêm thêm các DLL / Package sau |
|---|---|
| `Aster.Mediator.dll` | `Microsoft.Extensions.DependencyInjection.Abstractions` |
| `Aster.Mapping.dll` | `Microsoft.Extensions.DependencyInjection.Abstractions` |
| `Aster.Messaging.Abstractions.dll` | *(Chỉ phụ thuộc .NET BCL)* |
| `Aster.Messaging.Transport.Abstractions.dll` | `Aster.Messaging.Abstractions.dll` |
| `Aster.Messaging.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Microsoft.Extensions.DependencyInjection.Abstractions`, `Microsoft.Extensions.Hosting.Abstractions`, `Microsoft.Extensions.Logging.Abstractions`, `Microsoft.Extensions.Options` |
| `Aster.Messaging.Transport.InMemory.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Microsoft.Extensions.Logging.Abstractions` |
| `Aster.Messaging.Transport.RabbitMQ.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Microsoft.Extensions.Logging.Abstractions`, **`RabbitMQ.Client` (`7.3.0`)** |
| `Aster.Messaging.Transport.Kafka.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Microsoft.Extensions.Logging.Abstractions`, **`Confluent.Kafka` (`2.16.0`)** |
| `Aster.Messaging.Transport.Redis.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Microsoft.Extensions.Logging.Abstractions`, **`StackExchange.Redis` (`3.4.35`)** |
| `Aster.Messaging.Persistence.Abstractions.dll` | `Aster.Messaging.Abstractions.dll` |
| `Aster.Messaging.Persistence.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Aster.Messaging.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Microsoft.Extensions.{DependencyInjection,Hosting,Logging}.Abstractions`, `Microsoft.Extensions.Options` |
| `Aster.Messaging.Persistence.EFCore.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Aster.Messaging.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Aster.Messaging.Persistence.dll`, **`Microsoft.EntityFrameworkCore.Relational`**, `Microsoft.Extensions.{DependencyInjection,Hosting,Logging}.Abstractions`, `Microsoft.Extensions.Options` |
| `Aster.Messaging.Persistence.SqlServer.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Aster.Messaging.Persistence.EFCore.dll`, **`Microsoft.EntityFrameworkCore.SqlServer`** |
| `Aster.Messaging.Persistence.PostgreSql.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Aster.Messaging.Persistence.EFCore.dll`, **`Npgsql.EntityFrameworkCore.PostgreSQL`** |
| `Aster.Messaging.Persistence.Dapper.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Aster.Messaging.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Aster.Messaging.Persistence.dll`, **`Dapper` (`2.1.100`)**, `Microsoft.Extensions.{DependencyInjection,Hosting,Logging}.Abstractions`, `Microsoft.Extensions.Options` |
| `Aster.Messaging.Persistence.Dapper.SqlServer.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Aster.Messaging.Persistence.dll`, `Aster.Messaging.Persistence.Dapper.dll`, **`Microsoft.Data.SqlClient`**, `Microsoft.Extensions.{DependencyInjection,Logging}.Abstractions`, `Microsoft.Extensions.Options` |
| `Aster.Messaging.Persistence.Dapper.PostgreSql.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Aster.Messaging.Persistence.dll`, `Aster.Messaging.Persistence.Dapper.dll`, **`Npgsql`**, `Microsoft.Extensions.{DependencyInjection,Logging}.Abstractions`, `Microsoft.Extensions.Options` |
| `Aster.Messaging.Persistence.MongoDb.dll` | `Aster.Messaging.Abstractions.dll`, `Aster.Messaging.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, `Aster.Messaging.Persistence.dll`, **`MongoDB.Driver` (`3.14.1`)**, `Microsoft.Extensions.{Hosting,Logging}.Abstractions`, `Microsoft.Extensions.Options` |
| `Aster.Messaging.Serialization.NewtonsoftJson.dll` | `Aster.Messaging.dll`, **`Newtonsoft.Json` (`13.0.4`)** |
| `Aster.Messaging.OpenTelemetry.dll` | `Aster.Messaging.dll`, **`OpenTelemetry.Api` (`1.20.1`)** |
| `Aster.Messaging.HealthChecks.dll` | `Aster.Messaging.dll`, `Aster.Messaging.Transport.Abstractions.dll`, `Aster.Messaging.Persistence.Abstractions.dll`, **`Microsoft.Extensions.Diagnostics.HealthChecks`** |

*(Phiên bản gợi ý cho `Microsoft.Extensions.*` và `Microsoft.EntityFrameworkCore.*`: `10.0.15` cho `net10.0`, `11.0.0` cho `net11.0`, `8.0.34` cho EF Core trên `net8.0`.)*

### Ví dụ `.csproj` tham chiếu DLL trực tiếp (`net10.0`)

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net10.0</TargetFramework>
    <Nullable>enable</Nullable>
    <ImplicitUsings>enable</ImplicitUsings>
  </PropertyGroup>

  <ItemGroup>
    <!-- Phải tự khai báo dependency bắc cầu mà Aster.Mediator / Aster.Mapping cần -->
    <PackageReference Include="Microsoft.Extensions.DependencyInjection" Version="10.0.15" />

    <Reference Include="Aster.Mediator">
      <HintPath>D:\Projects\AsterPackages\src\Mediator\Aster.Mediator\bin\Release\net10.0\Aster.Mediator.dll</HintPath>
    </Reference>
    <Reference Include="Aster.Mapping">
      <HintPath>D:\Projects\AsterPackages\src\Mapping\Aster.Mapping\bin\Release\net10.0\Aster.Mapping.dll</HintPath>
    </Reference>

    <!-- Generator phải khai báo bằng <Analyzer>, lấy bản netstandard2.0 -->
    <Analyzer Include="D:\Projects\AsterPackages\src\Mediator\Aster.Mediator.SourceGenerator\bin\Release\netstandard2.0\Aster.Mediator.SourceGenerator.dll" />
    <Analyzer Include="D:\Projects\AsterPackages\src\Mapping\Aster.Mapping.SourceGenerator\bin\Release\netstandard2.0\Aster.Mapping.SourceGenerator.dll" />
  </ItemGroup>
</Project>
```
