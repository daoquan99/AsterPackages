namespace Aster.Messaging;

/// <summary>
/// Internal test hooks (tech-design-p6-p9 §R1.13) for deterministic timing and race testing in runtime unit/integration suites.
/// </summary>
internal sealed class MessagingRuntimeTestHooks
{
    public Action<TimeSpan>? OnRetryDelayArmed { get; set; }

    public Func<string, Task>? BeforeCompletePending { get; set; }

    public Func<Task>? BeforeSendBufferedResponses { get; set; }
}
