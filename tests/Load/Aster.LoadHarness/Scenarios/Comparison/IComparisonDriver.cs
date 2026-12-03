namespace Aster.LoadHarness.Scenarios.Comparison;

/// <summary>
/// Pre-declared RabbitMQ topology names shared identically across ASTER, MassTransit, and Wolverine
/// comparison runs (ADR-030 R30-3).
/// </summary>
public sealed record ComparisonTopologySpec(
    string Queue1Name,
    string Exchange1Name,
    string? Queue2Name = null,
    string? Exchange2Name = null)
{
    public bool IsTwoHopWorkflow => !string.IsNullOrWhiteSpace(Queue2Name) && !string.IsNullOrWhiteSpace(Exchange2Name);
}

/// <summary>
/// Neutral framework driver abstraction for ADR-030 C1/C2 RabbitMQ comparison scenarios (R30-1).
/// </summary>
public interface IComparisonDriver : IAsyncDisposable
{
    string FrameworkName { get; }

    string ScenarioLabel { get; }

    bool IsWolverine { get; }

    bool IsMassTransit { get; }

    int SerializedBodyBytes { get; }

    Task StartAsync(
        LoadOptions options,
        string rabbitMqUri,
        ComparisonTopologySpec topology,
        ComparisonTrackerRegistry registry,
        ConcurrencyProbe concurrencyProbe,
        CancellationToken cancellationToken);

    Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken);

    Task StopAsync(CancellationToken cancellationToken);
}
