#pragma warning disable CA1708 // Fixture names differing only by case (Ahandler/AHandler) are the point of the ordinal-sort parity test.
using Aster.Mediator;

namespace Aster.Generators.ParityTests.Mediator;

// Shared fixture model for the Mediator parity suite (test-plan-p6-p9 §5.4). This assembly references
// Aster.Mediator.SourceGenerator, so it carries a generated registration module; the runtime path is the same
// assembly scanned with UseGeneratedRegistrations = false. Every handler here must stay public/internal and
// non-duplicated, otherwise the generator would (correctly) fall back to reflection and the parity tests fail.
public sealed class ParityLog
{
    private readonly List<string> _entries = [];

    public IReadOnlyList<string> Entries
    {
        get
        {
            lock (_entries)
            {
                return [.. _entries];
            }
        }
    }

    public void Record(string entry)
    {
        lock (_entries)
        {
            _entries.Add(entry);
        }
    }
}

public sealed record ParityPing(int Value) : IRequest<int>;

public sealed class ParityPingHandler(ParityLog log) : IRequestHandler<ParityPing, int>
{
    public Task<int> Handle(ParityPing request, CancellationToken ct)
    {
        log.Record("handler:" + nameof(ParityPingHandler));
        return Task.FromResult(request.Value + 1);
    }
}

public sealed record ParityBox<T>(T Value) : IRequest<List<T>>;

internal sealed class ParityIntBoxHandler : IRequestHandler<ParityBox<int>, List<int>>
{
    public Task<List<int>> Handle(ParityBox<int> request, CancellationToken ct) => Task.FromResult(new List<int> { request.Value });
}

public sealed record ParityVoid : IRequest;

public static class ParityRequestOuter
{
    public sealed class NestedVoidHandler : IRequestHandler<ParityVoid>
    {
        public Task<Unit> Handle(ParityVoid request, CancellationToken ct) => Unit.Task;
    }
}

/// <summary>Implements two response types; only <c>int</c> has a handler (response mismatch parity).</summary>
public sealed record ParityMulti : IRequest<int>, IRequest<string>;

public sealed class ParityMultiHandler : IRequestHandler<ParityMulti, int>
{
    public Task<int> Handle(ParityMulti request, CancellationToken ct) => Task.FromResult(7);
}

/// <summary>No handler anywhere (missing-handler parity).</summary>
public sealed record ParityOrphan : IRequest<int>;

public interface IParityEvent : INotification;

public sealed record ParityEvent(int Value) : IParityEvent;

public sealed record ParityEnvelope<T>(T Payload) : INotification;

public sealed class Ahandler(ParityLog log) : INotificationHandler<ParityEvent>
{
    public Task Handle(ParityEvent notification, CancellationToken ct)
    {
        log.Record(typeof(Ahandler).FullName!);
        return Task.CompletedTask;
    }
}

public sealed class AHandler(ParityLog log) : INotificationHandler<ParityEvent>
{
    public Task Handle(ParityEvent notification, CancellationToken ct)
    {
        log.Record(typeof(AHandler).FullName!);
        return Task.CompletedTask;
    }
}

public sealed class ZParityEventDualHandler(ParityLog log) : INotificationHandler<IParityEvent>, INotificationHandler<ParityEvent>
{
    Task INotificationHandler<IParityEvent>.Handle(IParityEvent notification, CancellationToken ct)
    {
        log.Record(typeof(ZParityEventDualHandler).FullName! + ":base");
        return Task.CompletedTask;
    }

    Task INotificationHandler<ParityEvent>.Handle(ParityEvent notification, CancellationToken ct)
    {
        log.Record(typeof(ZParityEventDualHandler).FullName! + ":derived");
        return Task.CompletedTask;
    }
}

public sealed class BaseOnlyParityHandler(ParityLog log) : INotificationHandler<IParityEvent>
{
    public Task Handle(IParityEvent notification, CancellationToken ct)
    {
        log.Record(typeof(BaseOnlyParityHandler).FullName!);
        return Task.CompletedTask;
    }
}

public static class ParityNotificationOuter
{
    public sealed class NestedHandler(ParityLog log) : INotificationHandler<ParityEvent>
    {
        public Task Handle(ParityEvent notification, CancellationToken ct)
        {
            log.Record(typeof(NestedHandler).FullName!);
            return Task.CompletedTask;
        }
    }
}

internal sealed class ParityEnvelopeIntHandler(ParityLog log) : INotificationHandler<ParityEnvelope<int>>
{
    public Task Handle(ParityEnvelope<int> notification, CancellationToken ct)
    {
        log.Record(typeof(ParityEnvelopeIntHandler).FullName!);
        return Task.CompletedTask;
    }
}

public sealed class ParityOuterBehavior<TRequest, TResponse>(ParityLog log) : IPipelineBehavior<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    public async Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)
    {
        log.Record("before:outer");
        var response = await next().ConfigureAwait(false);
        log.Record("after:outer");
        return response;
    }
}

public sealed class ParityPingClosedBehavior(ParityLog log) : IPipelineBehavior<ParityPing, int>
{
    public async Task<int> Handle(ParityPing request, RequestHandlerDelegate<int> next, CancellationToken ct)
    {
        log.Record("before:closed");
        var response = await next().ConfigureAwait(false);
        log.Record("after:closed");
        return response;
    }
}

public sealed class ParityInnerBehavior<TRequest, TResponse>(ParityLog log) : IPipelineBehavior<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    public async Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)
    {
        log.Record("before:inner");
        var response = await next().ConfigureAwait(false);
        log.Record("after:inner");
        return response;
    }
}
#pragma warning restore CA1708
