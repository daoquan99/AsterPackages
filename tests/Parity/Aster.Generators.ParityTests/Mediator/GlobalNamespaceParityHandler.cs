#pragma warning disable CA1050 // Deliberately in the global namespace: parity fixture for FullName ordering without a namespace.
using Aster.Generators.ParityTests.Mediator;
using Aster.Mediator;

public sealed class GlobalNamespaceParityHandler(ParityLog log) : INotificationHandler<ParityEvent>
{
    public Task Handle(ParityEvent notification, CancellationToken ct)
    {
        log.Record(typeof(GlobalNamespaceParityHandler).FullName!);
        return Task.CompletedTask;
    }
}
#pragma warning restore CA1050
