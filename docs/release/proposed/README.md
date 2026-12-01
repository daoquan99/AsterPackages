# Proposed Release Workflows and Tests (Lane `w4-release`)

Per `tasks-p6-p9.md` and `test-plan-p6-p9.md` (§R1 NIT17/NIT18), `.github/workflows/**` and `tests/Architecture/**` are Coordinator-owned scaffolding. This directory holds the proposed deliverables for Coordinator review and merge:

- `release.yml` → apply to `.github/workflows/release.yml` (replace each `0000...` placeholder action SHA with the verified 40-char commit SHA).
- `sign.yml` → apply to `.github/workflows/sign.yml` (replace placeholder action SHA).
- `ci-additions.yml` → merge jobs (`generators`, `benchmark-smoke`, `integration-tests`, `integration-disruptive`, `sbom-licenses-docs`) into `.github/workflows/ci.yml`, pin existing `ci.yml` actions to 40-char commit SHAs, and add `--filter "FullyQualifiedName!~IntegrationTests"` to the existing `build-test` job.
- `ReleaseWorkflowAndApiBaselineTests.cs` → move to `tests/Architecture/Aster.Architecture.Tests/ReleaseWorkflowAndApiBaselineTests.cs`, and add `<AssemblyMetadata Include="AsterReleaseBuild" Value="$(AsterReleaseBuild)" />` to `Aster.Architecture.Tests.csproj` so `PublicApi_UnshippedEmpty_OnlyWhenReleaseBuild` enforces empty `PublicAPI.Unshipped.txt` strictly when `-p:AsterReleaseBuild=true` is passed (NIT17).

## Note on `docs/release/release-process.md` and `docs/release/signing.md`

Both `docs/release/release-process.md` and `docs/release/signing.md` were already created in lane `w4-docs-p6` (`D:\Projects\AsterPackages.worktrees\w4-docs-p6`). To prevent a merge conflict across Wave 4 lanes, `w4-release-p6` did not duplicate those files. After Coordinator merges both `w4-docs` and `w4-release`, update those two files only to remove the "not yet merged" notes for `eng/scripts/*.ps1` and `.github/workflows/{release,sign}.yml`.
