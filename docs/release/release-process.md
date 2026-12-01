# ASTER Release Process

This document defines the hardening, validation, SBOM, packaging, and release workflow steps for ASTER (see `docs/specs/aster/tech-design-p6-p9.md` §6.1–§6.4, §R1.14, and ADR-023).

> **Hard-stop rule:** Never run `dotnet nuget push`, create release tags, or publish to any NuGet feed without explicit user/maintainer sign-off and cleared NuGet package IDs/trademarks (the working name `"ASTER"` is provisional per blueprint §15).

## 1. Current Repository State vs. `1.0.0-rc.1` Baseline

On the current branch:

- `Directory.Build.props` sets `<Version>0.1.0-preview.1</Version>`.
- Wave 5 prepares the `1.0.0-rc.1` API baseline after all functional Wave 4 lanes (`w4-bench`, `w4-docs`, `w4-release`) and remaining store lanes (`w3-saga-store`) merge.
- `.config/dotnet-tools.json` pins `microsoft.sbom.dotnettool` (`4.1.13`) and `docfx` (`2.81.0`).

## 2. API Baseline Transition (Wave 5)

When promoting from `0.1.0-preview.1` to `1.0.0-rc.1`:

1. Complete [API Review Checklist](../api/api-review-checklist.md) for all 15 packable projects under `src/`.
2. Move all declared symbols from `PublicAPI.Unshipped.txt` into `PublicAPI.Shipped.txt` across each packable library, leaving only `#nullable enable` in `PublicAPI.Unshipped.txt`.
3. Update `<Version>1.0.0-rc.1</Version>` in `Directory.Build.props`.
4. Verify with `dotnet build Aster.slnx -c Release -p:AsterReleaseBuild=true` and run `Aster.Architecture.Tests` (confirming `PublicApi_UnshippedEmpty_OnlyWhenReleaseBuild` / `PublicApi_UnshippedEmpty_WhenNotPreview` passes).
5. Keep `EnablePackageValidation=true` enabled on all runtime libraries (verifying cross-TFM compatibility across `net8.0`, `net10.0`, and `net11.0`).
6. **After the first real NuGet publish of `1.0.0`:** set `<PackageValidationBaselineVersion>1.0.0</PackageValidationBaselineVersion>` for every packable runtime library so future `1.0.x` / `1.x` builds validate binary and source compatibility against the published package on the feed. (Do **not** set `PackageValidationBaselineVersion` before a baseline package exists on the feed.)

## 3. Local Build, Test, Pack, SBOM, and Docs Verification

Execute the full 7-level verification locally before cutting a release:

1. **Compile & Public API:**
   ```bash
   dotnet build Aster.slnx -c Release -p:AsterReleaseBuild=true
   ```
2. **Unit, Contract, and Architecture Tests (all TFMs: `net8.0`, `net10.0`, `net11.0`):**
   ```bash
   dotnet test Aster.slnx -c Release
   ```
   Run integration suites (`tests/Integration/RabbitMQ`, `tests/Integration/SqlServer`, `tests/Integration/Kafka`) sequentially per project and per TFM (`-f net8.0`, `-f net10.0`, `-f net11.0`), separating `Category=Disruptive` tests into an isolated pass (`eng/scripts/test-integration.ps1` in `w4-release`).
3. **Pack & Package Smoke:**
   ```bash
   dotnet pack Aster.slnx -c Release -o artifacts
   ```
   Verify package smoke against both the floor SDK (`9.0.300`, Roslyn 4.14 minimum) and ceiling SDK (`11.0.100`) using `eng/scripts/package-smoke.ps1` (delivered by `w4-release`). Confirm source generator packages pack strictly into `analyzers/dotnet/cs` with no `lib/` folder, and runtime packages include `net8.0`, `net10.0`, `net11.0` assemblies, XML docs, `README.md`, `LICENSE`, and `NOTICE`.
4. **SBOM (SPDX 2.2) and Third-Party Licenses:**
   Using `eng/scripts/sbom.ps1` and `eng/scripts/licenses.ps1` (delivered by `w4-release`):
   - Pack only `src/**` `IsPackable=true` packages into `artifacts/`.
   - Generate SPDX 2.2 manifest via pinned local tool:
     ```bash
     dotnet tool run sbom-tool generate -b artifacts -bc . -pn ASTER -pv <Version> -ps "ASTER contributors" -nsb https://aster.invalid/sbom -V Warning
     ```
     *(Replace the `.invalid` placeholder namespace base once a real organization domain is assigned.)*
   - Generate `artifacts/THIRD-PARTY-LICENSES.md` offline from `project.assets.json` metadata.
5. **Documentation Site:**
   ```bash
   dotnet tool run docfx docs/site/docfx.json --warningsAsErrors
   ```
   Ensure `_site/` and generated `api/` metadata are never committed.

## 4. Automated Release Workflow Design (`.github/workflows/release.yml`)

The release pipeline specification (`w4-release`, §6.4 and §R1.14 NIT18) follows these security and reliability invariants:

- **Trigger:** `workflow_dispatch` only (never automatic push/tag triggers), with inputs `version` and `dry_run` (default `true`).
- **Input safety:** Pass `inputs.version` strictly through `env: ASTER_VERSION: ${{ inputs.version }}` (never inline `${{ inputs.version }}` inside `run:` scripts) and validate against SemVer 2.0 (`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`).
- **Least privilege & no `secrets: inherit`:** Minimal `permissions`, third-party actions pinned by full commit SHA, and secrets referenced explicitly by name (`${{ secrets.NUGET_API_KEY }}`).
- **Single-pack integrity chain:**
  1. `build-test-pack` builds, runs tests across `net8.0`/`net10.0`/`net11.0`, packs into `artifacts/`, and emits `SHA256SUMS`.
  2. `sbom` generates `manifest.spdx.json` exclusively over the packed `src/` `.nupkg` artifacts.
  3. `sign` invokes `.github/workflows/sign.yml` (placeholder; see [Package Signing](signing.md)).
  4. `publish` runs only when `!inputs.dry_run`, requires GitHub environment `nuget-release` (configured with mandatory human reviewers), verifies every `.nupkg` SHA-256 against both `SHA256SUMS` and `manifest.spdx.json`, checks `dotnet package search --exact-match` so an already-published version fails fast instead of being silently ignored by `--skip-duplicate`, and pushes via `dotnet nuget push --skip-duplicate`.
- Lint workflow YAML locally with `actionlint` when available.
