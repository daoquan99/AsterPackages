# ASTER Package Signing

This document describes NuGet package signing options and the placeholder signing design for ASTER (see `docs/specs/aster/tech-design-p6-p9.md` §6.3 and ADR-023).

## Policy

- **No signing certificates or private keys in source control:** Never commit `.pfx`, `.p12`, `.snk`, `.pem`, private keys, or certificate passwords (even encrypted) to the repository.
- **Placeholder workflow only before release keys exist:** While no production code-signing certificate is provisioned, `.github/workflows/sign.yml` (`w4-release`) acts as a structural placeholder whose actual `dotnet nuget sign` execution step is guarded by `if: false`.

## Signing Options for Production Releases

1. **Author Signing (Code-Signing Certificate)**
   - Sign `.nupkg` and `.snupkg` artifacts using an organization code-signing certificate trusted by the NuGet root store before pushing to NuGet.org.
   - Store the certificate and passphrase exclusively in protected CI environment secrets:
     - `ASTER_SIGNING_CERT_BASE64` — base64-encoded PKCS#12 (`.pfx`) certificate bundle.
     - `ASTER_SIGNING_CERT_PASSWORD` — certificate passphrase.
   - During the `sign` job:
     - Decode `ASTER_SIGNING_CERT_BASE64` to a temporary runner file outside the artifact directory (and delete it in an `always()` cleanup step).
     - Run `dotnet nuget sign` with an RFC 3161 `--timestamper` URL and verify with `dotnet nuget verify --all`.
     - Regenerate or re-verify `SHA256SUMS` / SBOM only over the final signed artifacts if signing precedes SBOM/publish verification.

2. **NuGet.org Repository Signing**
   - When publishing to `nuget.org`, NuGet automatically applies a repository counter-signature upon upload even if author signing is omitted.
   - Author signing remains recommended for end-to-end publisher provenance and offline feed verification.

## Placeholder Workflow Contract (`.github/workflows/sign.yml`)

When implemented in `w4-release`, `.github/workflows/sign.yml` adheres to:

- Triggers: `workflow_call` (invoked by `release.yml`) and `workflow_dispatch`.
- Permissions: `contents: read` (minimum required).
- Secrets: referenced strictly by name (`${{ secrets.ASTER_SIGNING_CERT_BASE64 }}`, `${{ secrets.ASTER_SIGNING_CERT_PASSWORD }}`), never via `secrets: inherit`, and never logged or echoed.
- Actual signing step: commented guidance with `if: false` until maintainers provision real signing secrets and enable production signing.
