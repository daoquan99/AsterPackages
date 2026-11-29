# ADR-002 — Target frameworks

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Multi-target `net8.0;net10.0;net11.0`; do not target
`net9.0` by default.

**Reason:** Preserve .NET 8 binary compatibility while focusing
production guidance on supported .NET 10/11.

**Consequence:** CI must test each target and package-specific
dependency versions. .NET 8 is compatibility-only because Microsoft
support ended 2026-11-10.

**Build note (2026-11-29):** `CheckEolTargetFramework=false` suppresses NETSDK1138 for the deliberately
compatibility-only `net8.0` target. It must be re-reviewed whenever the TFM list or SDK changes, and at the
latest when `net11.0` (STS) reaches end of support.
