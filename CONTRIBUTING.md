# Contributing to ASTER

1. **Clean room.** Never copy code or substantial implementation from MediatR, AutoMapper, MassTransit,
   Wolverine or any other project (ADR-003). Contributions are accepted under Apache-2.0.
2. **Build:** `dotnet build Aster.slnx -c Release` must have zero warnings (warnings are errors).
3. **Test:** `dotnet test Aster.slnx -c Release` on net8.0, net10.0 and net11.0.
4. **Public API:** every public change must update `PublicAPI.Unshipped.txt` and have XML docs.
   Removing or changing a shipped signature is a breaking change and needs an ADR.
5. **Design changes** to the blueprint go through `docs/adr/`.
6. Commit messages follow Conventional Commits (`feat:`, `fix:`, `docs:`, `test:`, `chore:`).
