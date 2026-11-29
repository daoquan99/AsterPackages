# ADR-001 — Modular package boundaries

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Split Core, Mediator, Mapping, Messaging, transport
adapters and persistence adapters into separate NuGet packages.

**Reason:** Independent adoption, smaller dependency graphs, easier
maintenance.

**Consequence:** More projects and release coordination.

**Rejected:** One large `Aster` package.
