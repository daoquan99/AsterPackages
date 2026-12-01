namespace Aster.Messaging.Transport.InMemory;

/// <summary>
/// Internal test hooks (tech-design-p6-p9 §R1.13) for deterministic fake-time delayed redelivery tests.
/// </summary>
internal sealed class InMemoryTestHooks
{
    public Action<TimeSpan>? OnRedeliveryTimerArmed { get; set; }
}
