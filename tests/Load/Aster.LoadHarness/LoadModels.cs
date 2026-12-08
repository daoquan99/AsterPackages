using System.Diagnostics;
using System.Text.Json.Serialization;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using DotNet.Testcontainers.Containers;

namespace Aster.LoadHarness;

public interface ILoadScenario
{
    Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken);
}

public sealed record LoadRunResult
{
    public required string Scenario { get; init; }
    public required int RunIndex { get; init; }
    public required bool Passed { get; init; }
    public bool NoConsumer { get; init; }
    public string? Status { get; init; }
    public string EffectiveStatus => !string.IsNullOrWhiteSpace(Status)
        ? Status
        : (Passed && MissingMessages == 0 ? (NoConsumer ? "PASSED_NO_CONSUMER" : "PASSED") : "FAILED");
    public string? FailureReason { get; init; }
    public long ExpectedMessages { get; init; }
    public long UniqueReceivedMessages { get; init; }
    public long DuplicateMessages { get; init; }
    public long MissingMessages => Math.Max(0, ExpectedMessages - UniqueReceivedMessages);
    public double ElapsedSeconds { get; init; }
    public double MessagesPerSecond { get; init; }
    public double? DrainMessagesPerSecond { get; init; }
    public double LatencyP50Ms { get; init; }
    public double LatencyP90Ms { get; init; }
    public double LatencyP99Ms { get; init; }
    public double LatencyMaxMs { get; init; }
    public double ClientCpuPercent { get; init; }
    public double AllocBytesPerMessage { get; init; }
    public int Gen0Collections { get; init; }
    public int Gen1Collections { get; init; }
    public int Gen2Collections { get; init; }
    public string? ContainerImage { get; init; }
    public SoakSummary? Soak { get; init; }
    public ChaosSummary? Chaos { get; init; }
}

public sealed record SoakSummary
{
    public double DurationSeconds { get; init; }
    public double WarmupSeconds { get; init; }
    public double TargetRateMsgPerSec { get; init; }
    public int SampleCount { get; init; }
    public long BaselineRssBytes { get; init; }
    public long PeakRssBytes { get; init; }
    public long FinalRssBytes { get; init; }
    public double RssNetGrowthPercent { get; init; }
    public double RssGrowthPercentPerHour { get; init; }
    public int Gen2Delta { get; init; }
    public int BaselineHandles { get; init; }
    public int FinalHandles { get; init; }
    public int PeakHandles { get; init; }
    public int BaselineTcpConnections { get; init; }
    public int FinalTcpConnections { get; init; }
    public int PeakTcpConnections { get; init; }
    public int? BaselineBrokerConnections { get; init; }
    public int? FinalBrokerConnections { get; init; }
    public int? PeakBrokerConnections { get; init; }
    public int? BaselineBrokerChannels { get; init; }
    public int? FinalBrokerChannels { get; init; }
    public int? PeakBrokerChannels { get; init; }
    public string? SamplesFile { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? OutboxIdMode { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? CleanupDeadlockCount { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? BatchMarkFailedCount { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? MarkPublishedFailedCount { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? LeaseLostCount { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? TotalWarningCount { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IReadOnlyList<SoakOutboxIndexStats>? OutboxIndexStats { get; init; }
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IReadOnlyList<SoakLatencyWindow>? LatencyWindows { get; init; }
}

public sealed record SoakLatencyWindow(
    int WindowIndex,
    double StartSeconds,
    double EndSeconds,
    long SampleCount,
    double P50Ms,
    double P90Ms,
    double P99Ms,
    double MaxMs);

public sealed record SoakOutboxIndexStats(
    string TableName,
    string IndexName,
    double AvgFragmentationPercent,
    double AvgPageSpaceUsedPercent,
    long PageCount,
    long LeafAllocationCount,
    long LeafInsertCount);

public sealed record ChaosSummary
{
    public required string Target { get; init; }
    public int PauseSeconds { get; init; }
    public int Rounds { get; init; }
    public string? EventsFile { get; init; }
    public IReadOnlyList<ChaosFaultEvent> Events { get; init; } = [];
}

public sealed record ChaosFaultEvent(
    int Round,
    string FaultType,
    string Target,
    DateTimeOffset StartedAtUtc,
    double FaultDurationSeconds,
    double RecoverySeconds,
    bool Recovered,
    long SentBefore,
    long ReceivedBefore,
    long SentAfterRecovery,
    long ReceivedAfterRecovery,
    string? Notes);

public sealed class LoadRunContext : IAsyncDisposable
{
    public const long ContainerCpuNanoCores = 2_000_000_000L; // 2 CPU (ADR-025 §1)
    public const long ContainerMemoryBytes = 2L * 1024 * 1024 * 1024; // 2 GiB (ADR-025 §1)

    private readonly List<IAsyncDisposable> _resources = [];
    private readonly object _gate = new();
    private Reporting.LoadCorrectnessTracker? _activeTracker;
    private Func<(long Expected, long Unique, long Duplicates)>? _activeProgressProvider;
    private long _activeExpectedMessages;
    private string? _activeContainerImage;

    public string? OutputDirectory { get; internal set; }

    public void SetActiveTracker(Reporting.LoadCorrectnessTracker tracker, long expectedMessages, string? containerImage = null)
    {
        ArgumentNullException.ThrowIfNull(tracker);
        lock (_gate)
        {
            _activeTracker = tracker;
            _activeProgressProvider = null;
            _activeExpectedMessages = expectedMessages;
            _activeContainerImage = containerImage;
        }
    }

    public void SetActiveProgressProvider(
        Func<(long Expected, long Unique, long Duplicates)> progressProvider,
        string? containerImage = null)
    {
        ArgumentNullException.ThrowIfNull(progressProvider);
        lock (_gate)
        {
            _activeTracker = null;
            _activeProgressProvider = progressProvider;
            _activeExpectedMessages = 0;
            _activeContainerImage = containerImage;
        }
    }

    public void ClearActiveTracker()
    {
        lock (_gate)
        {
            _activeTracker = null;
            _activeProgressProvider = null;
            _activeExpectedMessages = 0;
            _activeContainerImage = null;
        }
    }

    public (long ExpectedMessages, long UniqueReceivedMessages, long DuplicateMessages, string? ContainerImage) GetCancellationProgress(long defaultExpectedMessages)
    {
        lock (_gate)
        {
            if (_activeProgressProvider is not null)
            {
                var (exp, uniq, dup) = _activeProgressProvider();
                return (exp > 0 ? exp : defaultExpectedMessages, uniq, dup, _activeContainerImage);
            }

            if (_activeTracker is null)
            {
                return (defaultExpectedMessages, 0L, 0L, _activeContainerImage);
            }

            return (
                _activeExpectedMessages > 0 ? _activeExpectedMessages : defaultExpectedMessages,
                _activeTracker.UniqueReceived,
                _activeTracker.DuplicateDeliveries,
                _activeContainerImage);
        }
    }

    public void RegisterForDisposal(IAsyncDisposable resource)
    {
        ArgumentNullException.ThrowIfNull(resource);
        lock (_gate)
        {
            _resources.Add(resource);
        }
    }

    public static TBuilder ApplyContainerLimits<TBuilder, TContainer, TConfiguration>(
        TBuilder builder,
        long? memoryBytes = null)
        where TBuilder : ContainerBuilder<TBuilder, TContainer, TConfiguration>
        where TContainer : IContainer
        where TConfiguration : IContainerConfiguration
    {
        var effectiveMemoryBytes = memoryBytes ?? ContainerMemoryBytes;
        return builder
            .WithCleanUp(true)
            .WithCreateParameterModifier(p =>
            {
                p.HostConfig ??= new();
                p.HostConfig.NanoCPUs = ContainerCpuNanoCores;
                p.HostConfig.Memory = effectiveMemoryBytes;
            });
    }

    public static MeasurementSnapshot BeginMeasurement() => BeginMeasurement(TimeProvider.System);

    internal static MeasurementSnapshot BeginMeasurement(TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        return new(
            timeProvider.GetTimestamp(),
            Process.GetCurrentProcess().TotalProcessorTime,
            GC.GetTotalAllocatedBytes(precise: true),
            GC.CollectionCount(0),
            GC.CollectionCount(1),
            GC.CollectionCount(2));
    }

    public static MeasurementDelta EndMeasurement(MeasurementSnapshot start, long messageCount) =>
        EndMeasurement(start, messageCount, TimeProvider.System);

    internal static MeasurementDelta EndMeasurement(MeasurementSnapshot start, long messageCount, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        var wall = timeProvider.GetElapsedTime(start.Timestamp);
        var cpuEnd = Process.GetCurrentProcess().TotalProcessorTime;
        var allocEnd = GC.GetTotalAllocatedBytes(precise: true);
        var wallSec = Math.Max(wall.TotalSeconds, 1e-6);
        var cpuPct = ((cpuEnd - start.CpuTime).TotalSeconds / (wallSec * Environment.ProcessorCount)) * 100.0;
        var allocPerMsg = messageCount > 0 ? Math.Max(0, allocEnd - start.AllocatedBytes) / (double)messageCount : 0.0;

        return new MeasurementDelta(
            wallSec,
            CalculateMessagesPerSecond(messageCount, wall),
            Math.Max(0.0, cpuPct),
            allocPerMsg,
            GC.CollectionCount(0) - start.Gen0,
            GC.CollectionCount(1) - start.Gen1,
            GC.CollectionCount(2) - start.Gen2);
    }

    public static double CalculateMessagesPerSecond(long messageCount, TimeSpan elapsed)
    {
        if (messageCount <= 0)
        {
            return 0.0;
        }

        var wallSec = Math.Max(elapsed.TotalSeconds, 1e-6);
        return messageCount / wallSec;
    }

    internal static Task<(MeasurementDelta Delta, double DrainMessagesPerSecond)> MeasureDrainPhaseAsync(
        long messageCount,
        Func<Task> drainAction) =>
        MeasureDrainPhaseAsync(messageCount, drainAction, TimeProvider.System);

    internal static async Task<(MeasurementDelta Delta, double DrainMessagesPerSecond)> MeasureDrainPhaseAsync(
        long messageCount,
        Func<Task> drainAction,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(drainAction);
        ArgumentNullException.ThrowIfNull(timeProvider);
        var snapshot = BeginMeasurement(timeProvider);
        var drainStartTimestamp = timeProvider.GetTimestamp();
        await drainAction().ConfigureAwait(false);
        var drainElapsed = timeProvider.GetElapsedTime(drainStartTimestamp);
        var delta = EndMeasurement(snapshot, messageCount, timeProvider);
        var drainMessagesPerSecond = CalculateMessagesPerSecond(messageCount, drainElapsed);
        return (delta, drainMessagesPerSecond);
    }

    public async ValueTask DisposeAsync()
    {
        IAsyncDisposable[] snapshot;
        lock (_gate)
        {
            snapshot = [.. _resources];
            _resources.Clear();
        }

        for (var i = snapshot.Length - 1; i >= 0; i--)
        {
            try
            {
                await snapshot[i].DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup in finally even after cancellation or Ctrl+C.
            }
        }
    }

    public readonly record struct MeasurementSnapshot(
        long Timestamp,
        TimeSpan CpuTime,
        long AllocatedBytes,
        int Gen0,
        int Gen1,
        int Gen2);

    public readonly record struct MeasurementDelta(
        double ElapsedSeconds,
        double MessagesPerSecond,
        double ClientCpuPercent,
        double AllocBytesPerMessage,
        int Gen0,
        int Gen1,
        int Gen2);
}
