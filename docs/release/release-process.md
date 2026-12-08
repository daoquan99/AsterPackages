# ASTER Release Process

This document defines the hardening, validation, SBOM, packaging, and release workflow steps for ASTER (see `docs/specs/aster/tech-design-p6-p9.md` §6.1–§6.4, §R1.14, and ADR-023).

> **Hard-stop rule:** Never run `dotnet nuget push`, create release tags, or publish to any NuGet feed from local builds or without explicit maintainer approval in the `nuget-release` GitHub environment. Public NuGet.org releases under the `AsterPackages` organization occur exclusively from pushed `main` via `.github/workflows/release.yml` (OIDC Trusted Publishing).

## 1. Current Repository State (`1.0.0` GA Baseline)

On the current branch:

- `Directory.Build.props` sets `<Version>1.0.0</Version>`, `<Deterministic>true</Deterministic>`, and enables `<ContinuousIntegrationBuild>true</ContinuousIntegrationBuild>` only when `GITHUB_ACTIONS=true` or `CI=true` (preserving local source paths and debugging).
- `src/Directory.Build.props` configures shared NuGet metadata for all 23 packable `src/` projects (including the 2 source generators):
  - `RepositoryUrl` = `https://github.com/daoquan99/AsterPackages`, `RepositoryType` = `git`, `PackageProjectUrl` = `https://github.com/daoquan99/AsterPackages`.
  - `PublishRepositoryUrl` = `true` and `EmbedUntrackedSources` = `true` via the built-in .NET 8+ SDK SourceLink (without adding `Microsoft.SourceLink.GitHub`).
  - `PackageLicenseExpression` = `Apache-2.0`, `PackageIcon` = `icon.png` (from `eng/branding/icon.png`, 128×128; source `eng/branding/icon-512.png`), `PackageReadmeFile` = `README.md` (per-package `src/**/README.md` with absolute GitHub links, falling back to `eng/branding/PACKAGE_README.md`).
  - `PackageTags` inherits common `aster;dotnet` and appends family tags in each `.csproj` (`mediator;cqrs;pipeline`, `mapping;object-mapper;source-generator`, `messaging;message-bus;outbox;inbox;saga`, plus transport/persistence/Roslyn tags), alongside per-package `Description`.
- All 21 packable runtime libraries have moved their declared symbols from `PublicAPI.Unshipped.txt` into `PublicAPI.Shipped.txt`, leaving only `#nullable enable` in `PublicAPI.Unshipped.txt` (alongside 2 source-generator analyzer packages under `src/`, `23` packable packages total).
- `.config/dotnet-tools.json` pins `microsoft.sbom.dotnettool` (`4.1.13`) and `docfx` (`2.81.0`).
- `eng/scripts/*.ps1` and `.github/workflows/{ci,release,sign,perf}.yml` are applied and validated.

## 2. API Baseline Transition (Wave 5, Initial `1.0.0-rc.1` Cut)

When promoting from `0.1.0-preview.1` to `1.0.0-rc.1` (and before cutting subsequent `rc.N` / GA versions across all 23 packable `src/` projects):

1. Complete [API Review Checklist](../api/api-review-checklist.md) for all 15 packable projects under `src/`.
2. Move all declared symbols from `PublicAPI.Unshipped.txt` into `PublicAPI.Shipped.txt` across each packable library, leaving only `#nullable enable` in `PublicAPI.Unshipped.txt`.
3. Update `<Version>1.0.0-rc.1</Version>` in `Directory.Build.props`.
4. Verify with `dotnet build Aster.slnx -c Release -p:AsterReleaseBuild=true` and run `Aster.Architecture.Tests` (confirming `PublicApi_UnshippedEmpty_OnlyWhenReleaseBuild` and `PublicApi_UnshippedEmpty_WhenNotPreview` pass).
   > **Note (`AsterReleaseBuild`):** `-p:AsterReleaseBuild=true` only populates the `AsterReleaseBuild` assembly metadata on `Aster.Architecture.Tests` (it does **not** toggle Roslyn analyzers — `Microsoft.CodeAnalysis.PublicApiAnalyzers` runs on `src/**` on every build). `Aster.Architecture.Tests` checks that metadata to enforce empty `PublicAPI.Unshipped.txt` files during release builds (and only when `Version` has no `-preview` suffix for `PublicApiShippedBaselineTests`, per Coordinator ruling R5-1). Rebuild `Aster.Architecture.Tests` whenever toggling `AsterReleaseBuild` so the assembly metadata updates.
5. Keep `EnablePackageValidation=true` enabled on all runtime libraries (verifying cross-TFM compatibility across `net8.0`, `net10.0`, and `net11.0`).
6. **Baseline validation (`PackageValidationBaselineVersion` & offline `ApiCompat`):**
   - **Once a baseline version exists on a reachable NuGet feed:** prefer setting `<PackageValidationBaselineVersion>` **per-project** (rather than globally across new packages) on packages that existed in that baseline. Never opt a new package out by setting `<EnablePackageValidation>false</EnablePackageValidation>`—that disables **all** package validation, including cross-TFM compatibility checks across `net8.0`/`net10.0`/`net11.0`. Instead, keep `EnablePackageValidation=true` and omit `<PackageValidationBaselineVersion>` on brand-new packages (such as `Aster.Messaging.Persistence.Dapper`, `.Dapper.SqlServer`, and `.Dapper.PostgreSql` relative to `1.0.0-rc.3`) until after their first publish.
   - **Offline `ApiCompat` procedure (when the baseline is local `.nupkg` artifacts instead of on a feed):**
     1. **Delete cached ApiCompat semaphores first** or MSBuild will silently skip validation:
        ```powershell
        Get-ChildItem src -Recurse -Filter "Microsoft.NET.ApiCompat.ValidatePackage.semaphore" | Remove-Item -Force
        ```
     2. Build once (`dotnet build Aster.slnx -c Release -p:AsterReleaseBuild=true`), then pack each existing runtime project passing `-p:PackageValidationBaselinePath=<path-to-previous-nupkg>` (skipping brand-new packages that have no prior baseline `.nupkg` until after their first publish):
        ```powershell
        dotnet pack <project.csproj> -c Release -p:AsterReleaseBuild=true --no-build -p:PackageValidationBaselinePath=<prev-nupkg>
        ```

## 3. Local Build, Test, Pack, SBOM, and Docs Verification

Execute the full 7-level verification locally before cutting a release:

1. **Compile & Public API:**
   ```bash
   dotnet build Aster.slnx -c Release -p:AsterReleaseBuild=true
   ```
   *(Passes `AsterReleaseBuild=true` into `Aster.Architecture.Tests` assembly metadata so release baseline tests enforce empty `PublicAPI.Unshipped.txt`; does not toggle analyzers.)*
2. **Unit, Contract, and Architecture Tests (all TFMs: `net8.0`, `net10.0`, `net11.0`):**
   ```bash
   dotnet test Aster.slnx -c Release
   ```
   Run integration suites (`tests/Integration/RabbitMQ`, `tests/Integration/SqlServer`, `tests/Integration/Kafka`) sequentially per project and per TFM (`-f net8.0`, `-f net10.0`, `-f net11.0`), separating `Category=Disruptive` tests into an isolated pass (`eng/scripts/test-integration.ps1`).
3. **Pack & Package Smoke:**
   ```bash
   dotnet pack Aster.slnx -c Release -p:AsterReleaseBuild=true -o artifacts
   ```
   Verify package smoke against both the floor SDK (`9.0.300`, Roslyn 4.14 minimum) and ceiling SDK (`11.0.100`) using `eng/scripts/package-smoke.ps1`. Confirm source generator packages pack strictly into `analyzers/dotnet/cs` with no `lib/` folder, runtime packages include `net8.0`, `net10.0`, `net11.0` assemblies and XML docs, and every `.nupkg` includes `icon.png`, `README.md`, `LICENSE`, `NOTICE`, `<license type="expression">Apache-2.0</license>`, `<projectUrl>`, `<tags>`, and `<repository type="git" url="..." commit="..." />`.
4. **SBOM (SPDX 2.2) and Third-Party Licenses:**
   Using `eng/scripts/sbom.ps1` and `eng/scripts/licenses.ps1`:
   - Pack only `src/**` `IsPackable=true` packages into `artifacts/`.
   - Generate SPDX 2.2 manifest via pinned local tool:
     ```bash
     dotnet tool run sbom-tool generate -b artifacts -bc src -bl <buildListFile> -pn ASTER -pv <Version> -ps "ASTER contributors" -nsb https://aster.invalid/sbom -V Warning
     ```
     *(Replace the `.invalid` placeholder namespace base once a real organization domain is assigned.)*
   - Generate `artifacts/THIRD-PARTY-LICENSES.md` offline from `project.assets.json` metadata.
5. **Documentation Site:**
   ```bash
   dotnet tool run docfx docs/site/docfx.json --warningsAsErrors
   ```
   Ensure `_site/` and generated `api/` metadata are never committed.

## 4. Automated Release Workflow Design (`.github/workflows/release.yml`)

The release pipeline (§6.4 and §R1.14 NIT18) follows these security and reliability invariants:

- **Trigger:** `workflow_dispatch` only (never automatic push/tag triggers), with inputs `version` and `dry_run` (default `true`).
- **Input safety:** Pass `inputs.version` strictly through `env: ASTER_VERSION: ${{ inputs.version }}` (never inline `${{ inputs.version }}` inside `run:` scripts) and validate against strict SemVer 2.0 (`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?$`).
- **Least privilege & no `secrets: inherit`:** Minimal `permissions` (`id-token: write` is scoped strictly to the `publish` job; all other jobs remain `contents: read`), third-party actions pinned by verified 40-char commit SHA (including `NuGet/login@8d196754b4036150537f80ac539e15c2f1028841 # v1.2.0`), and zero long-lived NuGet API key secrets.
- **Single-pack integrity chain:**
  1. `build-test` restores and builds with `-p:AsterReleaseBuild=true -p:Version="$ASTER_VERSION"` and runs unit, contract, and architecture tests across `net8.0`/`net10.0`/`net11.0`.
  2. `pack` runs a single `dotnet pack` into `artifacts/`, verifies only `src/**` packages and exact `.nuspec` versions, emits `SHA256SUMS` and `THIRD-PARTY-LICENSES.md`, and runs `eng/scripts/package-smoke.ps1 -SkipPack`.
  3. `sbom` downloads `release-packages` and runs `eng/scripts/sbom.ps1 -SkipPack` to emit and verify `manifest.spdx.json` exclusively over the packed `src/` `.nupkg` and `.snupkg` artifacts.
  4. `sign` invokes `.github/workflows/sign.yml` (placeholder; see [Package Signing](signing.md)). *Limitation:* when `sign.yml` is invoked standalone via `workflow_dispatch`, `actions/download-artifact` defaults to the current workflow run and will not find `release-packages` unless extended to accept and pass a prior `release.yml` `run-id` (with `actions: read`).
  5. `publish` runs only when `github.ref == 'refs/heads/main' && !inputs.dry_run`, requires GitHub environment `nuget-release`, performs a sparse checkout of `Directory.Build.props` with `persist-credentials: false` on `main` and enforces that `inputs.version` matches `<Version>` in `Directory.Build.props`, verifies every `.nupkg` and `.snupkg` SHA-256 against `SHA256SUMS` and `manifest.spdx.json`, queries NuGet `v3-flatcontainer` so an already-published version aborts fast before `--skip-duplicate`, verifies `vars.NUGET_USER` is non-empty, obtains a short-lived token via `NuGet/login@8d196754b4036150537f80ac539e15c2f1028841` (`v1.2.0`, OIDC Trusted Publishing), and pushes `artifacts/*.nupkg` (which automatically pushes adjacent `artifacts/*.snupkg` symbol packages) via `dotnet nuget push --skip-duplicate`.
- Lint workflow YAML locally with `actionlint` (when installed) and parse-validate with `YamlDotNet`.

### Partial-Push Failure Recovery

- **Re-running the same version aborts:** If `dotnet nuget push` publishes a subset of packages and fails mid-run (partial-push failure), re-running `release.yml` with the same `version` will abort at the `v3-flatcontainer` pre-check step because any already-published package at that version triggers a fail-closed abort before `--skip-duplicate` is reached.
- **Selective / manual re-run is not supported:** Manually pushing only the missing packages from local artifacts or dispatching a partial package list is not supported (`release.yml` verifies and publishes all 23 packages together from pushed `main`).
- **Recovery procedure:** Bump `<Version>` in `Directory.Build.props` (along with version-pinned docs/tests such as `PackageMetadataTests`) to the next prerelease or patch version (e.g., `1.0.0` → `1.0.1`, or `1.1.0-rc.1` → `1.1.0-rc.2`), commit and push to `main`, and dispatch `release.yml` for the new version (`dry_run=true` first, then `dry_run=false`).

## 5. Trusted Publishing & Pre-Publish Checklist

Repository-side `1.0.0` GA readiness:

- [x] **Version & Public API lock:** `Directory.Build.props` sets `<Version>1.0.0</Version>` and all 21 runtime libraries keep `PublicAPI.Unshipped.txt` header-only (`#nullable enable`) with all public symbols locked in `PublicAPI.Shipped.txt`.
- [x] **NuGet metadata & branding:** `src/Directory.Build.props`, `eng/branding/`, per-package descriptions/tags, and per-package READMEs with absolute GitHub links are configured for all 23 packable packages.

Before running a non-dry-run release (`dry_run=false`):

- [ ] **Configure NuGet.org Trusted Publishing policy:** on `nuget.org` under organization **`AsterPackages`**, configure the Trusted Publishing policy (`aster-github-release`) with:
  - **Owner (NuGet):** `AsterPackages`
  - **Repository:** `daoquan99/AsterPackages` (GitHub owner `daoquan99`, repository `AsterPackages`)
  - **Workflow filename:** `release.yml`
  - **Environment:** `nuget-release`
  - **Package scope / glob:** `Aster.*` (push new packages and package versions)
- [ ] **Configure GitHub environment `nuget-release`:** enable **Required reviewers** (at least one maintainer sign-off before `publish` executes), restrict **Deployment branches and tags** strictly to branch **`main`**, and set variable **`NUGET_USER`** to the `nuget.org` username (`vars.NUGET_USER`, plain variable — **not** a secret; no long-lived API key secret is used).
- [ ] **Publish only from pushed `main` in CI (never publish local packs):** commit and push changes to `main` on GitHub before dispatching `release.yml` so the 40-char `<repository commit="..." />` and SourceLink metadata inside `.nuspec`/`.snupkg` resolve to a real commit on GitHub. Always execute a **`dry_run=true`** run first to verify `build-test`, `pack`, `sbom`, and `sign` before running **`dry_run=false`** for maintainer approval.
- [ ] **Optional signing & SBOM namespace:** provision `ASTER_SIGNING_CERT_BASE64` / `ASTER_SIGNING_CERT_PASSWORD` in `nuget-release` before enabling real signing in `sign.yml`, and replace `https://aster.invalid/sbom` once an owned domain is assigned.
- [ ] **Baseline validation reminder (`src/Directory.Build.props` / per-project):** `<PackageValidationBaselineVersion>1.0.0-rc.4</PackageValidationBaselineVersion>` is commented out in `src/Directory.Build.props` because `1.0.0-rc.4` packages are not published to `nuget.org` or present in local offline feeds. Once a baseline version is live on a configured NuGet feed, prefer setting `<PackageValidationBaselineVersion>` **per-project** on existing runtime packages (never opt new packages out with `EnablePackageValidation=false`, which disables all cross-TFM validation—leave `PackageValidationBaselineVersion` unset on brand-new packages until their first release). For offline validation against local `.nupkg` files before publishing, delete `obj/**/Microsoft.NET.ApiCompat.ValidatePackage.semaphore` first and pass `-p:PackageValidationBaselinePath=<prev nupkg>`.
