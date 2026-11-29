# ADR-010 — Native DI

**Status:** Accepted (blueprint v1.0-draft, 2026-11-29)

**Decision:** Support `Microsoft.Extensions.DependencyInjection`
directly and use scopes per message.

**Reason:** No third-party container requirement.

**Consequence:** Generic registration and behavior closure must work
with the built-in container.
