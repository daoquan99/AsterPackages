# Aster.Messaging.Persistence.Abstractions

Provider-neutral persistence contracts and models for ASTER Messaging (`IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, `InboxDuplicateCheck`, `OutboxDeliveryStatus`, `OutboxStatistics`, `ClaimedOutboxDelivery`, and `OutboxLeaseRef`). Install this package when building custom persistence providers or referencing administrative contracts such as `IOutboxAdmin` without provider-specific dependencies.

## Installation

```bash
dotnet add package Aster.Messaging.Persistence.Abstractions
```

## Quick Start

```csharp
using Aster.Messaging.Persistence;

public static async Task<OutboxStatistics> ReadBacklogAsync(
    IOutboxAdmin admin,
    CancellationToken cancellationToken) =>
    await admin.GetStatistics(cancellationToken);
```

## Documentation

- [Outbox, Inbox & Scheduling Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/outbox-inbox.md)
- [Delivery Semantics](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/delivery-semantics.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
