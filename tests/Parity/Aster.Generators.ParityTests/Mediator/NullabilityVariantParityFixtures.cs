using Aster.Mediator;

namespace Aster.Generators.ParityTests.Mediator;

// Handlers that re-implement a handler interface differing only by nullability: one runtime interface each
// (security P2, polish round). The generator must neither report ASTER1001 nor emit duplicate registrations.
// The variant re-implementation is legal C# but warns (CS8631/CS86xx) in user code; warnings are disabled while the
// nullable annotations stay on, so the generator still sees both annotated interfaces.
#nullable disable warnings
public sealed record NullabilityVariantReq(int Value) : IRequest<string?>;

public abstract class NullabilityVariantBaseHandler : IRequestHandler<NullabilityVariantReq, string?>
{
    public abstract Task<string?> Handle(NullabilityVariantReq request, CancellationToken ct);
}

public sealed class NullabilityVariantHandler : NullabilityVariantBaseHandler, IRequestHandler<NullabilityVariantReq, string>
{
    public override Task<string?> Handle(NullabilityVariantReq request, CancellationToken ct) =>
        Task.FromResult<string?>("implicit:" + request.Value);

    Task<string> IRequestHandler<NullabilityVariantReq, string>.Handle(NullabilityVariantReq request, CancellationToken ct) =>
        Task.FromResult("explicit:" + request.Value);
}

public sealed record NullabilityVariantEvent(string? Value) : INotification;

public sealed record NullabilityVariantEnvelope<T>(T Value) : INotification;

public abstract class NullabilityVariantEventBase(ParityLog log) : INotificationHandler<NullabilityVariantEnvelope<string?>>
{
    protected ParityLog Log { get; } = log;

    public abstract Task Handle(NullabilityVariantEnvelope<string?> notification, CancellationToken ct);
}

public sealed class NullabilityVariantNotificationHandler(ParityLog log)
    : NullabilityVariantEventBase(log), INotificationHandler<NullabilityVariantEnvelope<string>>
{
    public override Task Handle(NullabilityVariantEnvelope<string?> notification, CancellationToken ct)
    {
        Log.Record("variant:implicit");
        return Task.CompletedTask;
    }

    Task INotificationHandler<NullabilityVariantEnvelope<string>>.Handle(NullabilityVariantEnvelope<string> notification, CancellationToken ct)
    {
        Log.Record("variant:explicit");
        return Task.CompletedTask;
    }
}
#nullable restore warnings
