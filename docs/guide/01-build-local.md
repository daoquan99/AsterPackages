# 01 — Build và chạy test cục bộ trên máy

Hướng dẫn này giúp bạn clone, build toàn bộ solution `Aster.slnx`, chạy từng nhóm test đúng cách và xử lý các lỗi môi trường thường gặp.

---

## 1. Kiểm tra SDK trước khi bắt đầu

Mở terminal tại thư mục gốc của repo và kiểm tra SDK đang kích hoạt theo `global.json`:

```powershell
Get-Content global.json
dotnet --list-sdks
dotnet --version
```

`global.json` yêu cầu:

```json
{
  "sdk": { "version": "11.0.100", "rollForward": "latestFeature", "allowPrerelease": false }
}
```

Nếu máy chưa có SDK `11.0.100` (hoặc bản feature mới hơn cùng nhánh `11.0.x` non-prerelease), hãy cài đúng .NET 11 SDK trước khi chạy `dotnet build` trong repo.

---

## 2. Restore và Build toàn bộ solution

ASTER bật `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>`, `<EnforceCodeStyleInBuild>true</EnforceCodeStyleInBuild>`, `<Nullable>enable</Nullable>` và `Microsoft.CodeAnalysis.PublicApiAnalyzers` trên tất cả các project trong `Directory.Build.props`:

```powershell
dotnet restore Aster.slnx
dotnet build Aster.slnx -c Release --no-restore
```

> **Mẹo:** Bạn có thể chạy ngắn gọn `dotnet build Aster.slnx -c Release`. Lệnh này build cả `src/`, `tests/`, và `samples/` trên đầy đủ các TFM (`net8.0`, `net10.0`, `net11.0`, và `netstandard2.0` cho 2 source generator).

Nếu muốn kiểm tra ở chế độ release nghiêm ngặt (bắt buộc mọi `PublicAPI.Unshipped.txt` phải rỗng ngoài `#nullable enable` khi chạy architecture test):

```powershell
dotnet build Aster.slnx -c Release -p:AsterReleaseBuild=true
```

---

## 3. Chạy Unit, Contract và Architecture tests (không cần Docker)

Không chạy `dotnet test Aster.slnx` trần nếu bạn chỉ muốn test nhanh mà không bật Docker, vì lệnh trần sẽ kích hoạt cả 3 bộ integration test dùng Testcontainers cùng lúc. Thay vào đó, lọc bỏ `IntegrationTests`:

```powershell
dotnet test Aster.slnx -c Release --no-build --filter "FullyQualifiedName!~IntegrationTests"
```

Lệnh trên chạy toàn bộ Unit tests, Parity tests cho Source Generator, Contract tests cho Transport, và Architecture tests trên cả 3 TFM (`net8.0`, `net10.0`, `net11.0`).

Bạn cũng có thể chạy riêng từng nhóm:

```powershell
# Architecture tests (kiểm tra ranh giới package, DocLint, DocPresence, Release workflow & PublicAPI baseline)
dotnet test tests/Architecture/Aster.Architecture.Tests -c Release --no-build

# Parity tests (so khớp hành vi runtime vs Source Generator)
dotnet test tests/Parity/Aster.Generators.ParityTests -c Release --no-build

# Transport contract tests
dotnet test tests/Contract/Aster.Messaging.Transport.ContractTests -c Release --no-build

# Unit tests của từng khu vực
dotnet test tests/Unit/Aster.Mediator.Tests -c Release --no-build
dotnet test tests/Unit/Aster.Mapping.Tests -c Release --no-build
dotnet test tests/Unit/Aster.Messaging.Tests -c Release --no-build
```

---

## 4. Chạy Integration tests (yêu cầu Docker)

Các bộ integration test nằm trong:

- `tests/Integration/RabbitMQ/Aster.Messaging.Transport.RabbitMQ.IntegrationTests`
- `tests/Integration/Kafka/Aster.Messaging.Transport.Kafka.IntegrationTests`
- `tests/Integration/SqlServer/Aster.Messaging.Persistence.SqlServer.IntegrationTests`

**Không chạy 3 project này song song** vì container SQL Server, Kafka và RabbitMQ sẽ tranh chấp RAM/CPU và gây timeout giả. Hãy dùng script có sẵn [`eng/scripts/test-integration.ps1`](../../eng/scripts/test-integration.ps1) (yêu cầu PowerShell 7 `pwsh`):

```powershell
# Xem trước danh sách lệnh sẽ chạy (không chạy thật)
pwsh eng/scripts/test-integration.ps1 -WhatIf

# Chạy lần lượt toàn bộ integration tests chuẩn (bỏ qua Category=Disruptive) trên cả 3 TFM
pwsh eng/scripts/test-integration.ps1

# Chỉ chạy SQL Server integration tests trên net10.0
pwsh eng/scripts/test-integration.ps1 -Projects SqlServer -TargetFrameworks net10.0 -NoBuild

# Chạy riêng các test Disruptive (ngắt kết nối/container) trong lượt tách biệt
pwsh eng/scripts/test-integration.ps1 -Disruptive
```

Script tự đặt `MSSQL_MEMORY_LIMIT_MB=2048` (nếu chưa có) để giới hạn RAM container SQL Server trên máy dev.

---

## 5. Chạy Sample và build trang tài liệu DocFX

### Chạy 3 project mẫu

```powershell
dotnet run --project samples/Mediator.Sample -c Release
dotnet run --project samples/Mapping.Sample -c Release
dotnet run --project samples/ModularMonolith.Sample -c Release -- --help
```

Chi tiết chạy `ModularMonolith.Sample` với Docker Compose (RabbitMQ + SQL Server) hoặc `--in-memory` xem tại [`samples/ModularMonolith.Sample/README.md`](../../samples/ModularMonolith.Sample/README.md).

### Build trang tài liệu DocFX cục bộ

`.config/dotnet-tools.json` đã pin sẵn `docfx` (`2.81.0`) và `microsoft.sbom.dotnettool` (`4.1.13`):

```powershell
dotnet tool restore
dotnet tool run docfx docs/site/docfx.json --warningsAsErrors
```

> **Lưu ý:** Thư mục đầu ra `docs/site/_site/` và `docs/site/api/` đã được ignore trong `docs/site/.gitignore`, không commit chúng vào Git.

---

## 6. Lỗi thường gặp và cách xử lý

| Triệu chứng / Lỗi | Nguyên nhân | Cách khắc phục |
|---|---|---|
| `The command could not be loaded` / `A compatible .NET SDK was not found` (`11.0.100`) | `global.json` pin `11.0.100` với `allowPrerelease: false`. | Cài .NET SDK `11.0.100` (hoặc bản feature mới hơn cùng nhánh `11.0.x`), kiểm tra lại bằng `dotnet --list-sdks`. |
| `error ASTER: TargetFramework '...' is not covered by the per-TFM version table` | Project mới thêm nhắm tới TFM ngoài `net8.0;net10.0;net11.0` (chỉ Source Generator mới được dùng `netstandard2.0` với `IsRoslynComponent=true`). | Kiểm tra `Directory.Build.targets`; chỉ dùng `net8.0`, `net10.0` hoặc `net11.0`. |
| Testcontainers báo `Docker is either not running or misconfigured` | Chưa bật Docker Desktop / Docker daemon hoặc pipe chưa sẵn sàng. | Mở Docker, đợi daemon sẵn sàng rồi chạy lại `pwsh eng/scripts/test-integration.ps1`. Nếu không cần broker/SQL, chạy `--filter "FullyQualifiedName!~IntegrationTests"`. |
| Integration test timeout hoặc container OOM khi chạy `dotnet test Aster.slnx` | Chạy `dotnet test Aster.slnx` không filter khiến SQL Server, Kafka, RabbitMQ dựng đồng thời trên cả 3 TFM. | Luôn dùng `pwsh eng/scripts/test-integration.ps1` để chạy tuần tự từng project và từng TFM. |
| Lỗi `RS0016` / `RS0017` khi thêm/sửa public API | `PublicAPI.Shipped.txt` / `PublicAPI.Unshipped.txt` chưa khớp code mới hoặc có warning XML doc (`CS1591`). | Nếu phát triển thêm API mới, khai báo ký hiệu vào `PublicAPI.Unshipped.txt` và bổ sung XML doc đầy đủ (vì `TreatWarningsAsErrors=true`). |
| Source generator giữ kết quả cũ sau khi sửa | MSBuild compiler server (VBCSCompiler) còn giữ cache trong RAM. | Chạy `dotnet build-server shutdown` rồi build lại. |
| `PublicApi_UnshippedEmpty_OnlyWhenReleaseBuild` fail sau khi chuyển flag | `Aster.Architecture.Tests` lưu cờ `AsterReleaseBuild` trong assembly metadata của chính nó. | Build lại `Aster.Architecture.Tests` với `-p:AsterReleaseBuild=true` hoặc `false` tương ứng trước khi chạy `--no-build`. |
