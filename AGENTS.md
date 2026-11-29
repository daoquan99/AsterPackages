# AGENTS.md — ASTER

- Kind: standalone .NET library ecosystem (NuGet packages), not an application.
- Source of truth: `ASTER-Technical-Blueprint-v1.md`; refinements in `docs/adr/` (see ADR-015) and
  `docs/specs/aster/tech-design.md` (frozen public API for Phases 0–3).
- Build/test: `dotnet build Aster.slnx -c Release` (warnings are errors) and `dotnet test Aster.slnx -c Release`.
- Never copy code from other frameworks. Never add a dependency not listed in tech-design §1.
- Library code: `ConfigureAwait(false)`, `CancellationToken` on async APIs, XML docs on public API,
  `PublicAPI.Unshipped.txt` kept in sync, no payload/secret logging, no ambient env/config reads.
- Do not `dotnet nuget push`, tag or publish.
