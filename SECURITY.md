# Security Policy

## Supported Versions

ASTER packages target `.NET 8`, `.NET 10`, and `.NET 11` (and `netstandard2.0` for Roslyn analyzer packages):

| Series / TFM | Support Status | Security Updates |
|---|---|---|
| `1.0.x` (and pre-release `0.1.0-preview.1` / `1.0.0-rc.1` baseline) | Active development | Latest minor of the current major |
| `net10.0` (LTS) | Recommended baseline | Supported |
| `net11.0` (STS) | Supported | Supported |
| `net8.0` | **Compatibility-only** | No runtime security servicing (Microsoft .NET 8 support ended on 2026-11-10) |

See [Support Policy](docs/site/articles/support-policy.md) for full details on Semantic Versioning and target framework support.

## Reporting a Vulnerability

**Do not open public GitHub issues, discussions, or pull requests for suspected security vulnerabilities.**

Report vulnerabilities privately through GitHub Security Advisories (**Private Vulnerability Reporting** on the repository hosting ASTER) so maintainers can investigate, prepare a fix, and coordinate disclosure safely.

When submitting a report, please include:

- The affected package(s) and version(s) (for example `Aster.Messaging.Transport.Kafka` or `Aster.Messaging`).
- Target framework and transport/persistence configuration.
- A minimal, self-contained reproduction or proof of concept (without live credentials or customer data).
- The security impact and any suggested remediation.

## Security Commitments and Boundaries

- **No payload or secret logging:** ASTER never logs message payloads, user-supplied headers, connection strings, broker URIs, SASL/TLS passwords, or raw consumer/database exception messages.
- **Allow-list deserialization:** `Aster.Messaging` resolves message contracts strictly through `IMessageContractRegistry` (`[AsterMessage]` / `AddMessageContract<T>`) and never deserializes arbitrary CLR type names from the wire.
- **Anti-confused-deputy request/reply validation:** `ConsumeContext.Respond` only sends responses to validated temporary reply endpoints matching `^aster\.reply\.[0-9a-f]{32}$`.
- **`TenantId` is metadata, not authorization:** `MessageEnvelope.TenantId` and `SagaInstance.TenantId` / `SagaContext.TenantId` record informational metadata and consistency checks; applications remain responsible for authentication and authorization.
- **Security checklist:** Review [Security Review Checklist](docs/security/security-review-checklist.md) before deploying ASTER in production.
