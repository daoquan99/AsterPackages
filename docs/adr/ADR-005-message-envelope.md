# ADR-005 — Stable message envelope

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Use explicit contract name/version and metadata; never use
CLR assembly-qualified type names as wire identity.

**Reason:** Independent deployment and language/runtime evolution.

**Consequence:** Maintain contract compatibility and versioning policy.
