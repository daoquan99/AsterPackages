using Aster.Messaging;

namespace ModularMonolith.Sample;

/// <summary>
/// Integration event published by the Orders module when a new order is persisted.
/// </summary>
[AsterMessage("orders.order-created", 1)]
public sealed record OrderCreated(Guid OrderId, string Sku, int Quantity, decimal TotalAmount);
