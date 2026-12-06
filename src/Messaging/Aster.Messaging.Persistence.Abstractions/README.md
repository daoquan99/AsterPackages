# Aster.Messaging.Persistence.Abstractions

Provider-neutral persistence contracts and models for ASTER Messaging (`IOutboxStore`, `IOutboxBatchStore`, `IOutboxAdmin`, `IMessagingCleanupStore`, `ISagaCleanupStore`, `InboxDuplicateCheck`, `OutboxDeliveryStatus`, `OutboxStatistics`, `ClaimedOutboxDelivery`, and `OutboxLeaseRef`). Install this package when building custom persistence providers or referencing administrative contracts such as `IOutboxAdmin` without provider-specific dependencies.

## Installation

```bash
dotnet add package Aster.Messaging.Persistence.Abstractions --prerelease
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

- [Outbox, Inbox & Scheduling Guide](../../../docs/site/articles/outbox-inbox.md)
- [Delivery Semantics](../../../docs/site/articles/delivery-semantics.md)
