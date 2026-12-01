# Support Policy

This policy defines target framework support, package versioning, deprecation timelines, and security response channels for ASTER (`Aster.*`).

## .NET Target Frameworks

ASTER multi-targets three .NET Target Framework Monikers (TFMs) across its library packages:

| TFM | Support Tier | Policy |
| --- | --- | --- |
| **`net10.0`** (LTS) | **Recommended baseline** | Primary supported runtime target. Receives all feature updates, bug fixes, and performance work. |
| **`net11.0`** (STS) | **Supported** | Actively tested and supported in CI alongside `net10.0`. |
| **`net8.0`** | **Compatibility only** | Compiled and tested in CI for migration convenience. Microsoft's standard support for .NET 8 ended on **2026-11-10**; ASTER does **not** backport runtime security patches or provide dedicated `net8.0` runtime servicing beyond best-effort compilation compatibility. |

> [!NOTE]
> Always prefer `net10.0` for production deployments requiring long-term servicing, and `net11.0` when adopting current Standard Term Support SDK features.

## Roslyn & SDK Requirements for Source Generators

The Roslyn source generator packages (`Aster.Mediator.SourceGenerator` and `Aster.Mapping.SourceGenerator`) target `netstandard2.0` and require:

- **Minimum Roslyn compiler version:** `4.14` (`Microsoft.CodeAnalysis.CSharp` `4.14.x`)
- **Minimum toolchain:** `.NET SDK 9.0.300` or later, or Visual Studio 2022 `17.14` or later

Projects building on older compilers cannot execute ASTER source generators and should upgrade their SDK or remove the generator package reference.

## Versioning & API Stability

ASTER follows **Semantic Versioning (SemVer 2.0.0)**:

- **`0.x` previews (e.g., `0.1.0-preview.1`):** Pre-release milestones. Public APIs tracked in `PublicAPI.Unshipped.txt` may change between previews.
- **`1.0.0-rc.x` and `1.0.0+`:** Shipped public APIs are locked in `PublicAPI.Shipped.txt` per package and checked continuously via `Microsoft.CodeAnalysis.PublicApiAnalyzers` with warnings treated as errors.
- **Breaking public API changes:** Permitted only in major releases (`X.0.0`), with migration notes provided in `CHANGELOG.md` and [Migration Guide](migration-guide.md).
- **Deprecations:** Superseded APIs are marked `[Obsolete]` with migration guidance for at least one minor release before removal in the next major version.

## Supported Release Branches

- **Post-`1.0` servicing:** Only the **latest minor release** of the current major version (`1.x`) is actively maintained with bug and security fixes. Older minor versions are out of support once a newer `1.y` release is published.
- **Pre-`1.0` previews:** Preview releases are not backport-serviced; upgrade forward to the latest RC or stable release.

## Security Vulnerability Reporting

- **Do not** disclose suspected vulnerabilities in public GitHub issues, pull requests, or discussions.
- Report vulnerabilities privately using **GitHub Security Advisories** as described in `SECURITY.md` at the repository root.
- For cryptographic verification, SBOM, license compliance, and release-gate requirements, see [Security](security.md) and `docs/security/security-review-checklist.md`.
