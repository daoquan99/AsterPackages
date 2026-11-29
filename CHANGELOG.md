# Changelog

All notable changes follow [Keep a Changelog](https://keepachangelog.com/) and Semantic Versioning (`0.x` = pre-release API).

## [Unreleased] — 0.1.0-preview.1

### Added
- Repository foundation: central package management, analyzers, deterministic builds, multi-target net8.0/net10.0/net11.0, architecture tests, CI matrix.
- `Aster.Mediator`: request/response, notifications (sequential/parallel), ordered pipeline behaviors, explicit assembly scanning, MS.DI integration.
- `Aster.Mapping`: convention + explicit mapping, nested/collection mapping, lossless numeric conversions, safe enum conversions, converters, startup validation, compiled delegates, `MaxDepth`.
- `Aster.Messaging.*` (Phase 3): envelope, contract registry (allow-list), consumers, publish/send, named transports, capability model, InMemory transport, transport contract suite.
- Messaging runtime extension points: `ITransportEnvelopePublisher`, `IMessageEnvelopeFactory`, `IConsumeMiddleware`, `IMessageBusState`.
- `Aster.Messaging.Transport.RabbitMQ` (Phase 4, preview).

### Changed (behavior)
- Reserved headers: `aster-*` (case-insensitive), `traceparent` and `tracestate` are now rejected in `MessageOptions.Headers`
  on every transport (`ArgumentException`); `tracestate` is propagated from `Activity.Current`.
- On transport stop, messages that were queued but not yet started are not processed (in-memory: discarded; durable
  brokers: returned to the broker).
