# 09 — Đóng gói và Publish lên NuGet

Tài liệu này hướng dẫn quy trình đánh version, kiểm soát Public API, đóng gói `.nupkg`/`.snupkg`, sinh SBOM/giấy phép, kiểm tra smoke và cách phát hành lên NuGet.org hoặc GitHub Packages (thủ công hoặc qua GitHub Actions). Chi tiết cổng kiểm duyệt kỹ thuật xem thêm tại [Release Process](../release/release-process.md) và [API Review Checklist](../api/api-review-checklist.md).

> **Nguyên tắc dừng cứng (Hard-stop):** Agent tự động **không bao giờ** chạy `dotnet nuget push`, gắn tag hay publish thật. Việc phát hành lên NuGet.org (tổ chức **`AsterPackages`**, bộ package `Aster.*`) **chỉ** thực hiện từ nhánh `main` đã push lên GitHub thông qua workflow `.github/workflows/release.yml` (OIDC Trusted Publishing) sau khi maintainer phê duyệt. **Không bao giờ** publish gói pack cục bộ lên NuGet.org.

---

## 1. Versioning SemVer & Quản lý `PublicAPI.Shipped` / `Unshipped`

### Versioning (`Directory.Build.props`)

Phiên bản chung của toàn solution đặt tại `<Version>` trong [`Directory.Build.props`](../../Directory.Build.props) (hiện đang chuẩn bị phát hành `1.0.0-rc.5`). Quy trình release yêu cầu chuỗi **SemVer 2.0** chặt chẽ (không dùng `01.0.0`, không dùng `+build`, khớp regex của `release.yml`):

```text
^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?$
```

### Quy trình `PublicAPI.Unshipped.txt` → `PublicAPI.Shipped.txt`

Mỗi thư viện runtime trong `src/` (21 project) có cặp file `PublicAPI.Shipped.txt` và `PublicAPI.Unshipped.txt` được kiểm tra liên tục bởi `Microsoft.CodeAnalysis.PublicApiAnalyzers` (warning = error).

1. **Khi đang phát triển API mới:** thêm chữ ký public API mới vào `PublicAPI.Unshipped.txt` của package tương ứng.
2. **Khi chuẩn bị release (bỏ hậu tố `-preview`):**
   - Hoàn tất soát xét theo [API Review Checklist](../api/api-review-checklist.md).
   - Chuyển toàn bộ ký hiệu từ `PublicAPI.Unshipped.txt` sang `PublicAPI.Shipped.txt`, chỉ giữ lại dòng `#nullable enable` trong `PublicAPI.Unshipped.txt`.
3. **Build & xác minh ở chế độ Release:**
   ```powershell
   dotnet build Aster.slnx -c Release -p:AsterReleaseBuild=true
   dotnet test tests/Architecture/Aster.Architecture.Tests -c Release --no-build
   ```
   *(Cờ `-p:AsterReleaseBuild=true` ghi metadata vào `Aster.Architecture.Tests` để hai test `PublicApi_UnshippedEmpty_OnlyWhenReleaseBuild` và `PublicApi_UnshippedEmpty_WhenNotPreview` kiểm tra mọi `PublicAPI.Unshipped.txt` phải rỗng. Luôn build lại `Aster.Architecture.Tests` mỗi khi đổi giá trị `AsterReleaseBuild`.)*

---

## 2. Pack, kiểm tra `.nupkg`/`.snupkg`, SBOM và Package Smoke

### Bước 1 — Pack toàn bộ 23 package

```powershell
dotnet pack Aster.slnx -c Release -p:AsterReleaseBuild=true -o artifacts
```

Kiểm tra nhanh danh sách đầu ra trong `artifacts/`:
- Phải có đúng **23 file `.nupkg`** (chỉ từ `src/**`; không có test/sample/benchmark nhờ `<IsPackable>false</IsPackable>` ở root).
- Phải có **21 file `.snupkg`** (portable PDB symbols cho 21 runtime library; 2 gói `*.SourceGenerator` tắt `IncludeSymbols`).
- Dùng công cụ giải nén ZIP (hoặc PowerShell `[System.IO.Compression.ZipFile]`) kiểm tra file `.nuspec` bên trong `.nupkg`:
  - Đúng `<id>`, `<version>`, `<license type="expression">Apache-2.0</license>`, `<icon>icon.png</icon>`, `<readme>README.md</readme>`, `<projectUrl>`, `<tags>`, và `<repository type="git" url="https://github.com/daoquan99/AsterPackages" commit="..." />`.
  - Gói runtime có `lib/net8.0/`, `lib/net10.0/`, `lib/net11.0/` kèm `.xml` doc, `icon.png`, `README.md`, `LICENSE`, `NOTICE`.
  - Hai gói `Aster.Mediator.SourceGenerator` và `Aster.Mapping.SourceGenerator` **chỉ** có `analyzers/dotnet/cs/*.dll` kèm `icon.png`, `README.md`, `LICENSE`, `NOTICE` và **không** có thư mục `lib/`.

### Bước 2 — Tạo báo cáo giấy phép, SBOM SPDX 2.2 và kiểm tra Package Smoke

Chạy tuần tự các script đã chuẩn bị sẵn trong `eng/scripts/` (xem thêm [`docs/release/release-process.md`](../release/release-process.md)):

```powershell
# Khôi phục tool cục bộ (sbom-tool 4.1.13 và docfx 2.81.0)
dotnet tool restore

# 1. Tạo artifacts/THIRD-PARTY-LICENSES.md offline từ project.assets.json
pwsh eng/scripts/licenses.ps1

# 2. Pack (hoặc thêm -SkipPack nếu đã pack ở Bước 1), kiểm tra chỉ có src/**,
#    tạo artifacts/SHA256SUMS và artifacts/_manifest/spdx_2.2/manifest.spdx.json
pwsh eng/scripts/sbom.ps1 -ReleaseBuild -SkipPack

# 3. Smoke test cài gói thật vào project tách biệt trên floor SDK 9.0.300 (net8.0) và ceiling SDK 11.0.100 (net10.0)
pwsh eng/scripts/package-smoke.ps1 -SkipPack
```

> **Lưu ý trước khi phát hành chính thức:** Script `sbom.ps1` mặc định truyền `-nsb https://aster.invalid/sbom`. Hãy thay bằng domain thuộc sở hữu của tổ chức bạn trước khi phát hành chính thức.

---

## 3. Lưu ý Publish lên Feed ngoài CI (NuGet.org vs GitHub Packages)

> **Lưu ý an toàn:** Không hardcode API key hoặc PAT vào script/command file. Tuyệt đối không publish gói pack cục bộ lên NuGet.org.

### A. NuGet.org (`AsterPackages`) — Chỉ publish qua CI từ `main`

**Không** tạo API key dài hạn để push gói pack cục bộ lên NuGet.org:

- Metadata SourceLink và `<repository commit="..." />` bên trong `.nuspec`/`.snupkg` phải trỏ tới commit đã thực sự tồn tại trên `daoquan99/AsterPackages` (nhánh `main` trên GitHub).
- Toàn bộ quá trình build, test, package-smoke, `SHA256SUMS`, SBOM và đẩy gói lên NuGet.org đều chạy qua [`.github/workflows/release.yml`](../../.github/workflows/release.yml) bằng **OIDC Trusted Publishing** (xem Mục 4). Nếu cần thử nghiệm trên máy, chỉ pack ra thư mục cục bộ (như `D:\LocalNuGet` ở bài [02](02-dung-trong-project.md)).

### B. Đẩy lên GitHub Packages (Feed riêng tư của tổ chức / cá nhân)

GitHub NuGet registry hỗ trợ đẩy package nội bộ theo URL `https://nuget.pkg.github.com/<OWNER>/index.json` (thay `<OWNER>` bằng tên user hoặc organization GitHub của bạn).

1. Tạo Personal Access Token (PAT classic) có scope `write:packages` (và `read:packages` cho phía tiêu thụ).
2. `src/Directory.Build.props` đã cấu hình sẵn `<RepositoryUrl>https://github.com/daoquan99/AsterPackages</RepositoryUrl>`, `<PackageProjectUrl>https://github.com/daoquan99/AsterPackages</PackageProjectUrl>` và `<PublishRepositoryUrl>true</PublishRepositoryUrl>`. Nếu xuất bản từ một fork/repo GitHub khác, hãy cập nhật cả `<RepositoryUrl>` và `<PackageProjectUrl>` trong `src/Directory.Build.props` (cùng `PackageMetadataTests` và các liên kết README theo package nếu muốn đồng bộ) — script `eng/scripts/package-smoke.ps1` sẽ tự đọc URL kỳ vọng từ `src/Directory.Build.props`.
3. Đẩy gói lên GitHub Packages:

```powershell
$env:GITHUB_PACKAGES_TOKEN = "<your-github-pat-with-write-packages>"

dotnet nuget push "artifacts/*.nupkg" `
  --api-key $env:GITHUB_PACKAGES_TOKEN `
  --source "https://nuget.pkg.github.com/<OWNER>/index.json" `
  --skip-duplicate

Remove-Item Env:GITHUB_PACKAGES_TOKEN
```

4. Khi ứng dụng của bạn tải từ GitHub Packages private feed, khai báo source trong `nuget.config` (không commit token; truyền username/PAT qua biến môi trường hoặc `dotnet nuget update source`):

```powershell
dotnet nuget add source "https://nuget.pkg.github.com/<OWNER>/index.json" `
  --name github-aster `
  --username "<your-github-username>" `
  --password $env:GITHUB_PACKAGES_TOKEN
```

---

## 4. Publish tự động qua `.github/workflows/release.yml` (Trusted Publishing OIDC)

Workflow [`.github/workflows/release.yml`](../../.github/workflows/release.yml) chỉ kích hoạt thủ công qua `workflow_dispatch` (không tự chạy khi push/tag) và chia 5 job nối tiếp nhau: `build-test` → `pack` → `sbom` → `sign` → `publish`. Job `publish` sử dụng **NuGet Trusted Publishing (OIDC)** qua `NuGet/login@8d196754b4036150537f80ac539e15c2f1028841` (`v1.2.0`, cấp `id-token: write` riêng cho job `publish`), hoàn toàn không cần API key dài hạn.

### Thiết lập NuGet.org Trusted Publishing & GitHub Environment (làm một lần)

1. Trên **nuget.org** (tổ chức **`AsterPackages`**), cấu hình chính sách Trusted Publishing (`aster-github-release`) với đúng các thông số:
   - **Owner:** `AsterPackages`
   - **Repository:** `daoquan99/AsterPackages`
   - **Workflow:** `release.yml` (chỉ tên file workflow)
   - **Environment:** `nuget-release`
   - **Glob / phạm vi package:** `Aster.*` (push new packages and package versions)
2. Vào **Settings → Environments** trên GitHub repository, tạo environment tên **`nuget-release`**:
   - Bật **Required reviewers** (ít nhất 1 maintainer duyệt tay trước khi job `publish` chạy).
   - Đặt **Deployment branches and tags** chỉ cho phép nhánh **`main`**.
   - Trong environment `nuget-release` (hoặc Repository Variables), thêm biến **`NUGET_USER`** chứa username tài khoản `nuget.org` (`vars.NUGET_USER`, **không** phải secret; không cấu hình secret API key dài hạn).
3. *(Nếu bật ký package)* Thêm `ASTER_SIGNING_CERT_BASE64` và `ASTER_SIGNING_CERT_PASSWORD`, đồng thời cấu hình lại [`.github/workflows/sign.yml`](../../.github/workflows/sign.yml) (xem chi tiết tại [`docs/release/signing.md`](../release/signing.md)). Hiện `sign.yml` đang là placeholder với `if: false`; lưu ý nếu bật ký thật thì bắt buộc upload artifact đã ký và tính lại `SHA256SUMS` + SBOM sau khi ký.

### Thứ tự chạy release qua GitHub Actions

1. **Đẩy commit lên `main` trước khi chạy:** chỉ phát hành từ nhánh **`main`** đã push lên GitHub (để commit SHA trong `.nuspec`/SourceLink tồn tại trên GitHub; không publish gói pack cục bộ).
2. **Chạy thử lần đầu (`dry_run = true`):**
   - Vào tab **Actions → `release` → Run workflow**.
   - Nhập `version` (ví dụ `1.0.0-rc.5` hoặc `1.0.0`) và giữ nguyên **`dry_run = true`**.
   - Xác nhận toàn bộ `build-test`, `pack`, `sbom`, `sign` đều xanh; kiểm tra artifact `release-packages` (23 `.nupkg` + 21 `.snupkg` + `SHA256SUMS` + `THIRD-PARTY-LICENSES.md`) và `release-sbom`.
3. **Chạy phát hành thật (`dry_run = false`):**
   - Chạy lại `workflow_dispatch` **trên nhánh `main`**, nhập `version` trùng khớp `<Version>` trong `Directory.Build.props`, đặt **`dry_run = false`**.
   - Khi job `publish` dừng chờ duyệt trên environment `nuget-release`, reviewer kiểm tra lại version và bấm **Approve and deploy**.
   - Job `publish` sparse-checkout `Directory.Build.props` với `persist-credentials: false`, kiểm tra `inputs.version` khớp `<Version>` trong `Directory.Build.props`, đối chiếu SHA-256 của từng `.nupkg` và `.snupkg` với `SHA256SUMS` và `manifest.spdx.json`, kiểm tra `v3-flatcontainer` trên NuGet.org để fail sớm nếu version đã tồn tại, kiểm tra `vars.NUGET_USER` không rỗng, đổi OIDC token lấy API key tạm thời qua `NuGet/login@8d196754b4036150537f80ac539e15c2f1028841` (`v1.2.0`), rồi mới chạy `dotnet nuget push "artifacts/*.nupkg" --skip-duplicate` (tự động đẩy kèm các file `.snupkg`).

### Xử lý sự cố khi push dở dang (Partial-Push Failure)

- **Chạy lại cùng `version` sẽ bị chặn:** Nếu `dotnet nuget push` đã đẩy thành công một phần trong số 23 package rồi gặp lỗi giữa chừng (lỗi mạng tạm thời, lỗi feed hoặc hết hạn OIDC token), việc chạy lại `release.yml` với **cùng `version`** sẽ **dừng (abort)** ngay ở bước pre-check `v3-flatcontainer` vì phát hiện đã có package ở version đó trên NuGet.org (dù bước push có `--skip-duplicate`).
- **Không hỗ trợ đẩy bù riêng các package còn thiếu:** NuGet.org không cho ghi đè hoặc xoá version đã xuất bản, và quy trình dự án không hỗ trợ push tay từ máy cục bộ hay dispatch riêng phần còn thiếu (`release.yml` luôn kiểm chứng và đẩy đồng bộ toàn bộ 23 package từ `main`).
- **Cách khôi phục:** Tăng `<Version>` trong `Directory.Build.props` (cùng các tài liệu/test pin version như `PackageMetadataTests`) lên phiên bản prerelease hoặc patch kế tiếp (ví dụ `1.0.0-rc.5` → `1.0.0-rc.6`, hoặc `1.0.0` → `1.0.1`), commit và push lên `main`, rồi chạy lại `release.yml` cho phiên bản mới (`dry_run = true` trước, rồi `dry_run = false`).

### Sau lần publish `1.0.0` chính thức đầu tiên

Sau khi phiên bản `1.0.0` đã xuất hiện thật trên feed NuGet, hãy khai báo `<PackageValidationBaselineVersion>1.0.0</PackageValidationBaselineVersion>` **trên từng file `.csproj`** của thư viện runtime đã publish (tránh đặt chung trong `Directory.Build.props` nếu sau này thêm package mới chưa có bản baseline, và không tắt `EnablePackageValidation=true`). Chi tiết cách chạy `ApiCompat` offline và xử lý `.semaphore` xem tại [`docs/release/release-process.md`](../release/release-process.md).
