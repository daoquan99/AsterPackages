# Security

ASTER enforces defense-in-depth defaults across serialization, broker connectivity, request/reply routing, persistence, logging, and telemetry. See `SECURITY.md` for vulnerability reporting and `docs/security/security-review-checklist.md` for the full production audit checklist.

## Key Security Controls

### 1. Credential and TLS Hygiene

- **Connection strings & URIs:** RabbitMQ URIs and SQL Server connection strings are validated without ever echoing credentials, hosts, or database names into logs or exceptions (`RabbitMqValidation`, `SqlServerStoreSchemaValidator`).
- **Password providers:** RabbitMQ TLS client certificate passphrases (`RabbitMqTlsOptions.ClientCertificatePasswordProvider`) and Kafka SASL/TLS passphrases (`KafkaSecurityOptions.SaslPasswordProvider`, `SslKeyPasswordProvider`) use callbacks invoked during startup rather than storing plaintext secrets in public properties.
- **Strict TLS defaults:**
  - RabbitMQ `amqps://` enforces `SslPolicyErrors.None`, `CheckCertificateRevocation = true`, and `SslProtocols` `Tls12`/`Tls13`.
  - Kafka `Ssl` / `SaslSsl` locks `enable.ssl.certificate.verification=true` and `ssl.endpoint.identification.algorithm=https` on, and blocks `SaslPlaintext` + `Plain` unless `AllowPlaintextCredentials = true` is explicitly set.
- **Kafka `ClientProperties` deny-list:** Blocks overriding security, offset commit, idempotence, and plugin-loading properties (`sasl.*`, `security.protocol`, `ssl.key.password`, `ssl.key.pem`, `plugin.library.paths`, etc.).

### 2. Log, Exception, and Telemetry Privacy

- Message bodies, user headers, `TenantId` values, `PartitionKey` values, credentials, and raw consumer/SQL/Kafka exception messages (`Error.Reason`) are never emitted in logs, log scopes, exception messages, spans, metrics, `OutboxDeliveries.LastError`, or `DeadLetterMessageInfo`.
- `DeadLetterOptions.RecordExceptionType` records only the CLR type `FullName` when enabled.
- OpenTelemetry metric tags are constrained to finite allow-listed values (`aster.reply`, `_unknown`, `_other`, `_OTHER`), `tracestate` > 512 chars is dropped, and W3C `baggage` is ignored.

### 3. Allow-List Deserialization & Limits

- Only types explicitly registered in `IMessageContractRegistry` (`[AsterMessage]` on consumer/saga contracts or `AddMessageContract<TMessage>()`) can be deserialized. Arbitrary CLR type resolution from wire metadata is never performed.
- Envelopes and payloads enforce explicit bounds (`MaxMessageBodyBytes`, RabbitMQ `MaxMessageSizeBytes`, Kafka `MaxMessageBytes` + `HeaderBudgetBytes`, `MaxHeaderCount = 64`), and reject reserved `aster-*` / `traceparent` / `tracestate` keys in user `MessageOptions.Headers`.

### 4. Request/Reply Anti-Confused-Deputy & Admin Scoping

- `ConsumeContext.Respond` reads `TransportMessage.ReplyTo` (never `Envelope.Headers`) and rejects any reply destination not matching `^aster\.reply\.[0-9a-f]{32}$`, preventing malicious producers from tricking a consumer into replying to arbitrary queues or endpoints.
- `IDeadLetterAdmin.Inspect` and `Requeue` reject endpoint names outside the configured `IMessagingTopology.Endpoints`.

### 5. `TenantId` Semantics

- `MessageEnvelope.TenantId` and `SagaInstance.TenantId` / `SagaContext.TenantId` are **informational metadata only**. Saga consistency checks reject cross-tenant mismatches on an existing correlation ID, **not** as an authentication or authorization substitute. Applications must enforce caller authentication and tenant authorization independently.

### 6. Database Target Verification & Parameterized SQL

- `SqlServerOutboxStore` and `SqlServerMessagingCleanupStore` validate schema names against `\A[A-Za-z_][A-Za-z0-9_]{0,127}\z` and parameterize all runtime values.
- `SqlServerStoreSchemaValidator` fails closed if it cannot verify that every outbox `DbContext` and the outbox store target the same SQL Server instance and database (`SERVERPROPERTY('ServerName')` and `DB_NAME()`, 10 s timeout).
