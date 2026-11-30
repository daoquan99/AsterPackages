# Changelog

All notable changes follow [Keep a Changelog](https://keepachangelog.com/) and Semantic Versioning (`0.x` = pre-release API).

## [Unreleased] — 0.1.0-preview.1

### Added
- Repository foundation: central package management, analyzers (warnings are errors), deterministic builds,
  multi-target net8.0/net10.0/net11.0, PublicAPI tracking, architecture tests (assembly, csproj, evaluated and transitive
  dependency graph), CI matrix.
- `Aster.Mediator`: request/response and no-response requests, notifications (sequential / parallel), ordered pipeline
  behaviors (open and closed), explicit assembly scanning, native `Microsoft.Extensions.DependencyInjection` integration,
  cached dispatch (no per-call reflection).
- `Aster.Mapping`: convention + explicit mapping (`ForMember`/`MapFrom`/`Ignore`/`ReverseMap`), nested and collection
  mapping, lossless numeric conversions only, exact-name enum conversions, custom converters, startup validation that
  reports every error at once, compiled delegates, `MaxDepth` (1..1024) with stack guard.
- `Aster.Messaging.Abstractions`, `Aster.Messaging.Transport.Abstractions`, `Aster.Messaging`: envelope, versioned
  contract ids, allow-list contract registry, consumers, publish/send, named transports, capability model, static and
  start-time validation, per-message DI scope, deterministic lifecycle (start barrier, two-phase stop/dispose).
- `Aster.Messaging.Transport.InMemory`: deterministic non-durable transport and the shared transport contract suite.
- Runtime extension points: `ITransportEnvelopePublisher`, `IMessageEnvelopeFactory`, `IConsumeMiddleware`,
  `AddAsterConsumeMiddleware<T>`, `IMessageBusState` (incl. `GetTransportCapabilities`), `TransportUnavailableException`.
- `Aster.Messaging.Transport.RabbitMQ` (RabbitMQ.Client 7): publisher confirms, mandatory routing for send,
  quorum queues with dead-letter arguments, explicit dead-lettering with reason headers, connection/channel/consumer
  recovery, `StartupConnectMode`, TLS (TLS 1.2+).
- `Aster.Messaging.Persistence.Abstractions`, `.EFCore`, `.SqlServer`: transactional outbox (`IOutboxPublisher<TDbContext>`)
  shared by multiple module DbContexts, per-destination deliveries, lease-based atomic claim, dispatcher with backoff,
  circuit and poison handling, transactional inbox middleware, cleanup store, messaging-schema migrations.
- `samples/Mediator.Sample`, `samples/Mapping.Sample`, `samples/ModularMonolith.Sample` (two modules, outbox → broker → inbox).
- Phases 6–9 scaffolding (Wave 0, not functional yet): projects `Aster.Messaging.Transport.Kafka`,
  `Aster.Messaging.OpenTelemetry`, `Aster.Messaging.HealthChecks`, `Aster.Mediator.SourceGenerator`,
  `Aster.Mapping.SourceGenerator` with their test projects; public API declared as stubs
  (`NotImplementedException("Planned: <lane>")`) except `DefaultErrorClassifier`. Local tools pinned in
  `.config/dotnet-tools.json`: `microsoft.sbom.dotnettool` 4.1.13, `docfx` 2.81.0.

### Changed (behavior)
- `ITransportCapabilities` gains `DelayedRedelivery`, `TemporaryEndpoints` and `MessagingSystem` (source-breaking for
  external implementers; no API has shipped yet). Built-in transports report `false`/`null` until their Phase 6 lanes land.
- Reserved headers: `aster-*` (case-insensitive), `traceparent` and `tracestate` are rejected in `MessageOptions.Headers`
  on every transport (`ArgumentException`); `tracestate` is propagated from `Activity.Current`.
- On transport stop, messages that were queued but not yet started are not processed (in-memory: discarded; durable
  brokers: returned to the broker).
- `MessagingRuntime` disposal never throws: cleanup failures are logged (EventId 2003, exception type only);
  `StopAsync` still reports cleanup failures as `AggregateException`.
- Outbox dispatcher refuses to start when a transport in the topology has publisher confirms disabled.
