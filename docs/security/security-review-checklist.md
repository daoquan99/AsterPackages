# ASTER Security Review Checklist

Use this checklist when auditing ASTER code changes or reviewing a service deploying ASTER packages in production (see `docs/specs/aster/tech-design-p6-p9.md` §6.6).

## 1. Secrets and Credentials

- [ ] **RabbitMQ connection URIs (`amqp://` / `amqps://`)** are passed via secure configuration/secret stores at runtime and are **never** hardcoded, logged, serialized, or included in exception messages (`RabbitMqValidation.ValidateAndParseUri` scrubs details).
- [ ] **RabbitMQ client TLS certificates** use `RabbitMqTlsOptions.ClientCertificatePasswordProvider` (delegate) rather than static plaintext configuration files in source control; `amqps://` enforces `SslPolicyErrors.None` and `CheckCertificateRevocation = true`, and restricts `SslProtocols` to TLS 1.2+.
- [ ] **Kafka SASL/TLS secrets** use `KafkaSecurityOptions.SaslPasswordProvider` and `SslKeyPasswordProvider`, which are invoked once at `KafkaTransport.Start` to populate in-memory librdkafka configuration and are never persisted in fields, `ToString()`, logs, or exceptions.
- [ ] **Kafka `AllowPlaintextCredentials`** remains `false` in production; `KafkaSecurityProtocol.SaslPlaintext` + `KafkaSaslMechanism.Plain` is rejected unless explicitly enabled for controlled test environments.
- [ ] **Kafka `Ssl` / `SaslSsl`** keeps certificate verification (`enable.ssl.certificate.verification=true`) and HTTPS endpoint identification (`ssl.endpoint.identification.algorithm=https`) enabled (cannot be disabled).
- [ ] **SQL Server connection strings** passed to `AddAsterSqlServerOutboxStore` / `AddAsterSqlServerMessagingSchema` are never logged or embedded in `MessagingConfigurationException` messages.
- [ ] **Forbidden Kafka `ClientProperties`** (`bootstrap.servers`, `group.id`, `security.protocol`, `sasl.*`, `ssl.key.password`, `ssl.keystore.password`, `enable.ssl.certificate.verification`, `ssl.endpoint.identification.algorithm`, `ssl.key.pem`, `ssl.certificate.pem`, `ssl_key`, `plugin.library.paths`, `ssl.engine.location`, etc.) remain blocked.

## 2. Log, Exception, and Telemetry Privacy

- [ ] All runtime/adapter logging uses compile-time `[LoggerMessage]` source generation within designated EventId ranges (`2000–2199` runtime, `2200–2399` RabbitMQ specs / `4001–4015` RabbitMQ adapter, `2400–2599` Kafka, `2600–2699` InMemory, `2700–2799` RequestClient, `3000–3299` Persistence, `3300–3349` HealthChecks, `3400–3499` Sagas).
- [ ] Logs, log scopes, exception messages, `Activity` spans, `Meter` tags, `OutboxDeliveries.LastError`, and `DeadLetterMessageInfo` **never** record:
  - Message bodies/payloads
  - User-supplied headers
  - `TenantId` or `PartitionKey` values
  - Raw consumer, serializer, `SqlException`, or `KafkaException` error messages (`Error.Reason`)
- [ ] `KafkaLogFilter` strips librdkafka client log lines containing secret indicators (`sasl.`, `password`, `ssl.key`, etc.).
- [ ] OpenTelemetry metric tags use bounded allow-listed values only (`aster.reply`, `_unknown`, `_other`, `_OTHER`); `tracestate` values exceeding 512 characters are dropped; W3C `baggage` is neither read nor written.
- [ ] `DeadLetterOptions.RecordExceptionType` records at most the exception CLR type `FullName` (never `Message` or stack trace).

## 3. Deserialization, Payload Size, and Header Limits

- [ ] Deserialization targets only contracts explicitly registered in `IMessageContractRegistry` (`[AsterMessage]` or `AddMessageContract<T>`); unallow-listed contracts are rejected as `MessageRejectedException` and dead-lettered as `rejected`.
- [ ] `AsterMessagingBuilder.MaxMessageBodyBytes` (default 4 MiB), `RabbitMqTransport.MaxMessageBytes` (default 16 MiB), and `KafkaTransport.MaxMessageBytes` (default 4,521,984 B with 327,680 B header budget) are sized appropriately to prevent memory exhaustion.
- [ ] Oversized RabbitMQ deliveries are rejected (`basic.reject(requeue: false)`) without copying the payload into memory so the broker DLX moves them safely.
- [ ] Reserved headers (`aster-*`, `traceparent`, `tracestate` in `MessageOptions.Headers`) are rejected on send/publish; incoming unknown `aster-*` headers and broker `x-*` headers are ignored (user `x-*` headers round-trip escaped as `aster-u-x-*` on RabbitMQ).
- [ ] Kafka header validation enforces strict UTF-8 decoding, max 64 user headers, duplicate header key rejection, and max field lengths (`128`/`256`/`4096`).

## 4. Confused-Deputy, Tenant Metadata, and Admin Boundaries

- [ ] **Request/reply address validation:** `ConsumeContext.Respond` validates `TransportMessage.ReplyTo` strictly against `^aster\.reply\.[0-9a-f]{32}$` and strips `aster-reply-to`/`aster-in-reply-to` from `Envelope.Headers` before invoking user handlers.
- [ ] **`TenantId` is metadata, not authorization:** Verify consumers and sagas enforce real authentication and authorization independently; `SagaConsumerInvoker` rejects mismatched `TenantId` metadata as a consistency guard (`MessageRejectedException`, EventId `3403`) without logging the tenant value.
- [ ] **DLQ admin scoping:** `IDeadLetterAdmin.Inspect` and `Requeue` only operate on non-temporary endpoints registered in `IMessagingTopology.Endpoints` and validate `maxMessages` in `1..10_000`.
- [ ] **RabbitMQ DLQ property allow-list:** DLQ copy/rotation copies only `MessageId`, `CorrelationId`, `ContentType`, `Type`, `DeliveryMode = Persistent`, `Timestamp`, and headers—never `UserId`, `Expiration`, `AppId`, `Priority`, or `ReplyTo`.
- [ ] **SQL parameterization & target verification:** `SqlServerOutboxStore` and `SqlServerMessagingCleanupStore` validate schema names via regex (`\A[A-Za-z_][A-Za-z0-9_]{0,127}\z`) and parameterize all runtime values. `SqlServerStoreSchemaValidator` fails closed when outbox `DbContext` and store target checks fail, without disclosing server or database names.

## 5. Least-Privilege Broker Permissions

### RabbitMQ

Grant the service account only the permissions required for ASTER's deterministic topology (avoid wildcard `.*` admin access in production):

- **Configure:** `^aster\.(dead-letter|redelivery)$`, `^aster\.[^.]+\.v[0-9]+$`, configured `<endpoint>`, `<endpoint>\.dead-letter`, `<endpoint>\.retry\.[0-9]+`, and `^aster\.reply\.[0-9a-f]{32}$` (when using request/reply).
- **Write:** `""` (default exchange for point-to-point `Send`, delayed redelivery, and DLQ admin), `^aster\.` exchanges, `<endpoint>`, `<endpoint>\.dead-letter`, `<endpoint>\.retry\.[0-9]+`, and `^aster\.reply\.[0-9a-f]{32}$`.
- **Read:** configured `<endpoint>`, `<endpoint>\.dead-letter` (only if using `IDeadLetterAdmin`), and `^aster\.reply\.[0-9a-f]{32}$`.
- **Verification:** Note that channel-level `403 ACCESS_REFUSED`, `404 NOT_FOUND`, or `406 PRECONDITION_FAILED` on an open connection is classified by `IsChannelLevelRefusal` as `MessagingException` (dead-lettered by outbox after `MaxAttempts`), not `TransportUnavailableException`.

### Apache Kafka

Scope Kafka ACLs to ASTER's deterministic topic and group names:

- **Broker / Cluster:** Keep `auto.create.topics.enable=false` on brokers; set `CreateTopics=false` in production and pre-provision topics (`aster.<name>.v<N>`, `<endpoint>`, `<endpoint>.dead-letter`) via IaC/CI, or grant `Create`/`Describe` on those specific topic names only if runtime provisioning is intended.
- **Topics (Producer):** `Write` and `Describe` on `aster.<name>.v<N>`, target `<endpoint>` topics (for `Send` / `Requeue`), and `<endpoint>.dead-letter`.
- **Topics (Consumer):** `Read` and `Describe` on `<endpoint>` and subscribed `aster.<name>.v<N>` topics (plus `<endpoint>.dead-letter` only for instances running `IDeadLetterAdmin`).
- **Consumer Groups:** `Read` on `<ConsumerGroupPrefix><endpoint>` and (for admin tools) `<ConsumerGroupPrefix>aster.dlq-admin.<endpoint>` and `<ConsumerGroupPrefix>aster.dlq-inspect.*`.

## 6. Supply Chain and Build Hygiene

- [ ] Central Package Management (`Directory.Packages.props`) is the single source of package versions; `NuGetAudit` remains enabled across `src/` and tests (with any benchmark-only advisories suppressed strictly inside `tests/Benchmarks/Aster.Benchmarks.Comparison`).
- [ ] Local CLI tools in `.config/dotnet-tools.json` (`microsoft.sbom.dotnettool`, `docfx`) are pinned without floating ranges.
- [ ] Any CI/release workflow files follow [Release Process](../release/release-process.md) and [Package Signing](../release/signing.md): no secret literals, SHA-pinned third-party actions, and manual reviewer gate for publishing.
