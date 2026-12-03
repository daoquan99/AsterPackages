using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using MassTransit;
using MassTransit.Mediator;
using Wolverine;
using Wolverine.Attributes;

namespace Aster.Benchmarks.Messaging;

// =============================================================================
// A1: InMemory publish -> consume 1 message (ASTER)
// =============================================================================

public sealed class EnvelopePayloadObservation
{
    private volatile bool _shouldInspectEnvelope = true;
    private volatile string? _contentType;
    private long _bodyLength;

    public bool ShouldInspectEnvelope
    {
        get => _shouldInspectEnvelope;
        set => _shouldInspectEnvelope = value;
    }

    public string? ContentType => _contentType;
    public long BodyLength => Interlocked.Read(ref _bodyLength);

    public void Record(string? contentType, long bodyLength)
    {
        _contentType = contentType;
        Interlocked.Exchange(ref _bodyLength, bodyLength);
    }
}

[AsterMessage("bench.a1.ping", 1)]
public sealed record A1PingMessage(long Seq, int Value, string Tag);

[WolverineIgnore]
public sealed class A1PingConsumer(OpCompletionLatch latch, EnvelopePayloadObservation observation) : Aster.Messaging.IConsumer<A1PingMessage>
{
    public const int ExpectedValue = 42;
    public const string ExpectedTag = "aster-a1";

    public Task Consume(Aster.Messaging.ConsumeContext<A1PingMessage> context)
    {
        if (observation.ShouldInspectEnvelope)
        {
            observation.Record(context.Envelope.ContentType, context.Envelope.Body.Length);
        }

        if (context.Message.Value != ExpectedValue
            || !string.Equals(context.Message.Tag, ExpectedTag, StringComparison.Ordinal))
        {
            latch.RecordInvalidPayload();
        }

        latch.CompleteOp(context.Message.Seq);
        return Task.CompletedTask;
    }
}

// =============================================================================
// A2: Batch 100 vs 100 x Publish (ASTER)
// =============================================================================

[AsterMessage("bench.a2.batch", 1)]
public sealed record A2BatchMessage(long BatchId, int Index, int Value);

[WolverineIgnore]
public sealed class A2BatchConsumer(BatchCompletionLatch latch) : Aster.Messaging.IConsumer<A2BatchMessage>
{
    public const int ExpectedValue = 42;

    public Task Consume(Aster.Messaging.ConsumeContext<A2BatchMessage> context)
    {
        var valid = context.Message.Value == ExpectedValue;
        latch.CompleteItem(context.Message.BatchId, context.Message.Index, valid);
        return Task.CompletedTask;
    }
}

// =============================================================================
// A3: EnvelopeBuild + No-Op IOutboxStore (ASTER-only CPU/alloc)
// =============================================================================

[AsterMessage("bench.a3.envelope", 1)]
public sealed record A3EnvelopeMessage(string OrderId, long Sequence, decimal Amount, string Notes);

[WolverineIgnore]
public sealed class NoOpOutboxStore : IOutboxStore
{
    private long _markPublishedCalls;

    public long MarkPublishedCalls => Volatile.Read(ref _markPublishedCalls);

    public void ResetCallCounts() => Volatile.Write(ref _markPublishedCalls, 0);

    public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        CancellationToken cancellationToken = default) =>
        Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>([]);

    public Task<bool> MarkPublished(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _markPublishedCalls);
        return Task.FromResult(true);
    }

    public Task<bool> Reschedule(
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        CancellationToken cancellationToken = default) =>
        Task.FromResult(true);

    public Task<bool> MarkDeadLettered(
        Guid deliveryId,
        Guid leaseToken,
        string error,
        CancellationToken cancellationToken = default) =>
        Task.FromResult(true);

    public Task<bool> ReleaseLease(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default) =>
        Task.FromResult(true);
}

// =============================================================================
// A4: Serializer (STJ Reflection vs STJ Source-Gen)
// =============================================================================

public sealed record A4LineItem(string Sku, int Qty, decimal UnitPrice);

[AsterMessage("bench.a4.serializer", 1)]
public sealed record A4SerializerMessage(
    string OrderId,
    long Sequence,
    decimal Amount,
    DateTimeOffset CreatedAtUtc,
    bool Priority,
    string Notes,
    A4LineItem[] Items);

public sealed record A4UnregisteredNegativeControl(string ProbeId, int Count);

public sealed class A4NewtonsoftPolymorphicNegativeControl
{
    [Newtonsoft.Json.JsonProperty(TypeNameHandling = Newtonsoft.Json.TypeNameHandling.All)]
    public object? Payload { get; init; }
}

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(A4SerializerMessage))]
[JsonSerializable(typeof(A4LineItem))]
internal sealed partial class A4JsonSerializerContext : JsonSerializerContext;

internal sealed class CountingJsonTypeInfoResolver(IJsonTypeInfoResolver inner) : IJsonTypeInfoResolver
{
    private int _callCount;

    public int CallCount => Volatile.Read(ref _callCount);

    public JsonTypeInfo? GetTypeInfo(Type type, JsonSerializerOptions options)
    {
        Interlocked.Increment(ref _callCount);
        return inner.GetTypeInfo(type, options);
    }
}

// =============================================================================
// B1: In-Process Publish -> Consume (Aster vs MassTransit vs Wolverine)
// =============================================================================

public static class B1PayloadConstants
{
    public const int ExpectedValue = 42;
    public const string ExpectedTag = "b1-payload";
}

[AsterMessage("bench.b1.aster", 1)]
public sealed record B1AsterMessage(long Seq, int Value, string Tag);

[WolverineIgnore]
public sealed class B1AsterConsumer(OpCompletionLatch latch, EnvelopePayloadObservation observation)
    : Aster.Messaging.IConsumer<B1AsterMessage>
{
    public Task Consume(Aster.Messaging.ConsumeContext<B1AsterMessage> context)
    {
        if (observation.ShouldInspectEnvelope)
        {
            observation.Record(context.Envelope.ContentType, context.Envelope.Body.Length);
        }

        if (context.Message.Value != B1PayloadConstants.ExpectedValue
            || !string.Equals(context.Message.Tag, B1PayloadConstants.ExpectedTag, StringComparison.Ordinal))
        {
            latch.RecordInvalidPayload();
        }

        latch.CompleteOp(context.Message.Seq);
        return Task.CompletedTask;
    }
}

public sealed record B1MassTransitMessage(long Seq, int Value, string Tag);

[WolverineIgnore]
public sealed class B1MassTransitConsumer(OpCompletionLatch latch, B1MassTransitObservation observation)
    : MassTransit.IConsumer<B1MassTransitMessage>
{
    public Task Consume(MassTransit.ConsumeContext<B1MassTransitMessage> context)
    {
        if (observation.ShouldInspectEnvelope)
        {
            observation.Record(
                context.ReceiveContext.ContentType?.MediaType,
                context.ReceiveContext.Body.Length ?? context.ReceiveContext.Body.GetBytes().Length);
        }

        if (context.Message.Value != B1PayloadConstants.ExpectedValue
            || !string.Equals(context.Message.Tag, B1PayloadConstants.ExpectedTag, StringComparison.Ordinal))
        {
            latch.RecordInvalidPayload();
        }

        latch.CompleteOp(context.Message.Seq);
        return Task.CompletedTask;
    }
}

public sealed class B1MassTransitObservation
{
    private volatile bool _shouldInspectEnvelope = true;
    private volatile string? _contentType;
    private long _bodyLength;

    public bool ShouldInspectEnvelope
    {
        get => _shouldInspectEnvelope;
        set => _shouldInspectEnvelope = value;
    }

    public string? ContentType => _contentType;
    public long BodyLength => Interlocked.Read(ref _bodyLength);

    public void Record(string? contentType, long bodyLength)
    {
        _contentType = contentType;
        Interlocked.Exchange(ref _bodyLength, bodyLength);
    }
}

public sealed record B1WolverineMessage(long Seq, int Value, string Tag);

public sealed class B1WolverineHandler(OpCompletionLatch latch, B1WolverineObservation observation)
{
    private static readonly PropertyInfo? SerializedDataIfAnyProperty =
        typeof(Envelope).GetProperty("SerializedDataIfAny", BindingFlags.Instance | BindingFlags.NonPublic);

    internal static bool HasSerializedDataIfAnyProperty => SerializedDataIfAnyProperty is not null;

    public Task HandleAsync(B1WolverineMessage message, Envelope envelope)
    {
        if (observation.ShouldInspectEnvelope)
        {
            // Read Wolverine's internal SerializedDataIfAny during GlobalSetup verification only
            // so we never trigger Envelope.Data's lazy serialization.
            var prop = SerializedDataIfAnyProperty;
            MessagingParityAssertions.Require(
                prop is not null,
                $"{nameof(B1WolverineHandler)}: Envelope.SerializedDataIfAny internal property was not found (inspection would be vacuous).");
            var rawObj = prop!.GetValue(envelope);
            MessagingParityAssertions.Require(
                rawObj is null or byte[],
                $"{nameof(B1WolverineHandler)}: expected Envelope.SerializedDataIfAny to be byte[] or null, got {rawObj?.GetType().FullName}.");
            var raw = rawObj as byte[];
            observation.Record(raw?.Length ?? 0, envelope.ContentType, envelope.Destination?.ToString());
        }

        if (message.Value != B1PayloadConstants.ExpectedValue
            || !string.Equals(message.Tag, B1PayloadConstants.ExpectedTag, StringComparison.Ordinal))
        {
            latch.RecordInvalidPayload();
        }

        latch.CompleteOp(message.Seq);
        return Task.CompletedTask;
    }
}

public sealed class B1WolverineObservation
{
    private volatile bool _shouldInspectEnvelope = true;
    private volatile int _serializedDataLength = -1;
    private volatile string? _contentType;
    private volatile string? _destination;

    public bool ShouldInspectEnvelope
    {
        get => _shouldInspectEnvelope;
        set => _shouldInspectEnvelope = value;
    }

    public int SerializedDataLength => _serializedDataLength;
    public string? ContentType => _contentType;
    public string? Destination => _destination;

    public void Record(int serializedDataLength, string? contentType, string? destination)
    {
        _serializedDataLength = serializedDataLength;
        _contentType = contentType;
        _destination = destination;
    }
}

// =============================================================================
// B2: 3-Step Messaging + Mediator Workflow
// (1) consume OrderPlaced -> (2) mediator ReserveStock -> StockReservation -> (3) publish StockReserved -> final handler
// =============================================================================

public static class B2WorkflowConstants
{
    public const string ExpectedOrderId = "ord-b2";
    public const int ExpectedQuantity = 7;
}

[AsterMessage("bench.b2.aster.order-placed", 1)]
public sealed record B2AsterOrderPlaced(long Seq, string OrderId, int Quantity);

public sealed record B2AsterReserveStock(long Seq, string OrderId, int Quantity)
    : Aster.Mediator.IRequest<B2AsterStockReservation>;

public sealed record B2AsterStockReservation(bool Ok, int Qty);

[AsterMessage("bench.b2.aster.stock-reserved", 1)]
public sealed record B2AsterStockReserved(long Seq, string OrderId, int Qty);

[WolverineIgnore]
public sealed class B2AsterOrderPlacedConsumer(
    Aster.Mediator.IMediator mediator,
    WorkflowCompletionTracker tracker)
    : Aster.Messaging.IConsumer<B2AsterOrderPlaced>
{
    public async Task Consume(Aster.Messaging.ConsumeContext<B2AsterOrderPlaced> context)
    {
        var msg = context.Message;
        if (!string.Equals(msg.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || msg.Quantity != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep1(msg.Seq);

        var reservation = await mediator.Send(
            new B2AsterReserveStock(msg.Seq, msg.OrderId, msg.Quantity),
            context.CancellationToken);

        if (!reservation.Ok || reservation.Qty != msg.Quantity)
        {
            tracker.RecordInvalidPayload();
        }

        await context.PublishEndpoint.Publish(
            new B2AsterStockReserved(msg.Seq, msg.OrderId, reservation.Qty),
            options: null,
            context.CancellationToken);
    }
}

[WolverineIgnore]
public sealed class B2AsterReserveStockHandler(WorkflowCompletionTracker tracker)
    : Aster.Mediator.IRequestHandler<B2AsterReserveStock, B2AsterStockReservation>
{
    public Task<B2AsterStockReservation> Handle(B2AsterReserveStock request, CancellationToken ct)
    {
        if (!string.Equals(request.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || request.Quantity != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep2(request.Seq);
        return Task.FromResult(new B2AsterStockReservation(Ok: true, Qty: request.Quantity));
    }
}

[WolverineIgnore]
public sealed class B2AsterStockReservedConsumer(WorkflowCompletionTracker tracker)
    : Aster.Messaging.IConsumer<B2AsterStockReserved>
{
    public Task Consume(Aster.Messaging.ConsumeContext<B2AsterStockReserved> context)
    {
        var msg = context.Message;
        if (!string.Equals(msg.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || msg.Qty != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep3AndComplete(msg.Seq);
        return Task.CompletedTask;
    }
}

public sealed record B2MassTransitOrderPlaced(long Seq, string OrderId, int Quantity);

public sealed record B2MassTransitReserveStock(long Seq, string OrderId, int Quantity);

public sealed record B2MassTransitStockReservation(bool Ok, int Qty);

public sealed record B2MassTransitStockReserved(long Seq, string OrderId, int Qty);

[WolverineIgnore]
public sealed class B2MassTransitOrderPlacedConsumer(
    IScopedMediator scopedMediator,
    WorkflowCompletionTracker tracker)
    : MassTransit.IConsumer<B2MassTransitOrderPlaced>
{
    public async Task Consume(MassTransit.ConsumeContext<B2MassTransitOrderPlaced> context)
    {
        var msg = context.Message;
        if (!string.Equals(msg.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || msg.Quantity != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep1(msg.Seq);

        var client = scopedMediator.CreateRequestClient<B2MassTransitReserveStock>();
        var response = await client.GetResponse<B2MassTransitStockReservation>(
            new B2MassTransitReserveStock(msg.Seq, msg.OrderId, msg.Quantity),
            context.CancellationToken);

        if (!response.Message.Ok || response.Message.Qty != msg.Quantity)
        {
            tracker.RecordInvalidPayload();
        }

        await context.Publish(
            new B2MassTransitStockReserved(msg.Seq, msg.OrderId, response.Message.Qty),
            context.CancellationToken);
    }
}

[WolverineIgnore]
public sealed class B2MassTransitReserveStockConsumer(WorkflowCompletionTracker tracker)
    : MassTransit.IConsumer<B2MassTransitReserveStock>
{
    public Task Consume(MassTransit.ConsumeContext<B2MassTransitReserveStock> context)
    {
        var msg = context.Message;
        if (!string.Equals(msg.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || msg.Quantity != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep2(msg.Seq);
        return context.RespondAsync(new B2MassTransitStockReservation(Ok: true, Qty: msg.Quantity));
    }
}

[WolverineIgnore]
public sealed class B2MassTransitStockReservedConsumer(WorkflowCompletionTracker tracker)
    : MassTransit.IConsumer<B2MassTransitStockReserved>
{
    public Task Consume(MassTransit.ConsumeContext<B2MassTransitStockReserved> context)
    {
        var msg = context.Message;
        if (!string.Equals(msg.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || msg.Qty != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep3AndComplete(msg.Seq);
        return Task.CompletedTask;
    }
}

public sealed record B2WolverineOrderPlaced(long Seq, string OrderId, int Quantity);

public sealed record B2WolverineReserveStock(long Seq, string OrderId, int Quantity);

public sealed record B2WolverineStockReservation(bool Ok, int Qty);

public sealed record B2WolverineStockReserved(long Seq, string OrderId, int Qty);

public sealed class B2WolverineOrderPlacedHandler(WorkflowCompletionTracker tracker)
{
    public async Task HandleAsync(B2WolverineOrderPlaced message, IMessageBus bus, CancellationToken ct)
    {
        if (!string.Equals(message.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || message.Quantity != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep1(message.Seq);

        var reservation = await bus.InvokeAsync<B2WolverineStockReservation>(
            new B2WolverineReserveStock(message.Seq, message.OrderId, message.Quantity),
            ct);

        if (!reservation.Ok || reservation.Qty != message.Quantity)
        {
            tracker.RecordInvalidPayload();
        }

        await bus.PublishAsync(new B2WolverineStockReserved(message.Seq, message.OrderId, reservation.Qty));
    }
}

public sealed class B2WolverineReserveStockHandler(WorkflowCompletionTracker tracker)
{
    public Task<B2WolverineStockReservation> HandleAsync(B2WolverineReserveStock request, CancellationToken ct)
    {
        _ = ct;
        if (!string.Equals(request.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || request.Quantity != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep2(request.Seq);
        return Task.FromResult(new B2WolverineStockReservation(Ok: true, Qty: request.Quantity));
    }
}

public sealed class B2WolverineStockReservedHandler(WorkflowCompletionTracker tracker)
{
    public Task HandleAsync(B2WolverineStockReserved message)
    {
        if (!string.Equals(message.OrderId, B2WorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
            || message.Qty != B2WorkflowConstants.ExpectedQuantity)
        {
            tracker.RecordInvalidPayload();
        }

        tracker.RecordStep3AndComplete(message.Seq);
        return Task.CompletedTask;
    }
}
