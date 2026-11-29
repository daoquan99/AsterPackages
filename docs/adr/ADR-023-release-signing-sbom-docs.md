# ADR-023: Phát hành, ký, SBOM, tài liệu và baseline API

**Status:** Proposed (2026-11-30, Pha 9, quyết định của người dùng U5)

**Quyết định**

1. **Version `1.0.0-rc.1`.** Toàn bộ API chuyển sang `PublicAPI.Shipped.txt`. Chỉ đặt `PackageValidationBaselineVersion` sau lần publish thật đầu tiên, vì hiện chưa có gói gốc để làm baseline. Trong gói, `EnablePackageValidation` vẫn bật.
2. **SBOM** sinh bằng Microsoft `sbom-tool` (local tool được pin) theo định dạng SPDX 2.2 cho thư mục `artifacts`. Báo cáo license được sinh offline từ `project.assets.json`. Namespace base đặt tạm là `https://aster.invalid/sbom` cho tới khi có domain thật.
3. **Ký package** chỉ là placeholder. `sign.yml` tham chiếu secret theo tên, và bước ký thật có `if: false`. Không có chứng chỉ nào trong repo.
4. **Release workflow** chỉ chạy bằng `workflow_dispatch`, với `dry_run=true` làm mặc định. Bước publish yêu cầu environment `nuget-release` có reviewer, dùng `secrets.NUGET_API_KEY` và `--skip-duplicate`. Permissions để ở mức tối thiểu, action được pin theo SHA.
5. **Site tài liệu dùng DocFX** (`docs/site`), build ở local với `--warningsAsErrors`. Thư mục `_site` không được commit.
6. **Chính sách hỗ trợ:** net10 (LTS) là baseline khuyến nghị, net11 là STS, net8 chỉ ở mức compatibility-only. Theo SemVer, chỉ minor mới nhất được hỗ trợ. Lỗ hổng bảo mật được báo qua private advisory theo `SECURITY.md`.

**Phương án bị loại:**
- Tự động publish khi tạo tag: vi phạm điểm dừng cứng và phải có người duyệt.
- Commit chứng chỉ ký đã mã hoá vào repo.
- Dùng MkDocs: cần thêm Python toolchain, trong khi DocFX tận dụng được XML doc.

**Hệ quả:** Muốn phát hành thật cần quyết định của người dùng ở điểm dừng cứng (4): secret, chứng chỉ, việc xác nhận tên NuGet `Aster.*` (blueprint §15) và push.

**Revision R1 (2026-11-30)**
- NIT18: `inputs.version` chỉ đi qua `env:` và được validate SemVer. Cấm `secrets: inherit`. Chỉ có một job pack, kèm `SHA256SUMS`. Job publish kiểm SHA256 với cả `SHA256SUMS` lẫn manifest SBOM. Publish kiểm trước xem version đã tồn tại chưa, vì `--skip-duplicate` sẽ im lặng bỏ qua. SBOM chỉ gồm các package sinh từ `src/`.
- NIT17: test "Unshipped rỗng" chỉ chạy trong release build (`AsterReleaseBuild=true`). Sau 1.0, interface mở rộng được phải dùng default interface member.
