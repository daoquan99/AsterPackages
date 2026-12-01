namespace Aster.Messaging.Sagas;

/// <summary>
/// Internal test hooks (tech-design-p6-p9 §R1.7 / §R1.13) for deterministic saga concurrency barrier testing.
/// </summary>
internal sealed class SagaTestHooks
{
    public Func<int, Task>? AfterLoad { get; set; }

    public Action? OnConcurrencyConflict { get; set; }
}
