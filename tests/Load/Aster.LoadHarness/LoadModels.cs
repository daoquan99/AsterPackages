using System.Diagnostics;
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
    public string? FailureReason { get; init; }
    public long ExpectedMessages { get; init; }
    public long UniqueReceivedMessages { get; init; }
    public long DuplicateMessages { get; init; }
    public long MissingMessages => Math.Max(0, ExpectedMessages - UniqueReceivedMessages);
    public double ElapsedSeconds { get; init; }
    public double MessagesPerSecond { get; init; }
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
}

public sealed class LoadRunContext : IAsyncDisposable
{
    public const long ContainerCpuNanoCores = 2_000_000_000L; // 2 CPU (ADR-025 §1)
    public const long ContainerMemoryBytes = 2L * 1024 * 1024 * 1024; // 2 GiB (ADR-025 §1)

    private readonly List<IAsyncDisposable> _resources = [];
    private readonly object _gate = new();

    public void RegisterForDisposal(IAsyncDisposable resource)
    {
        ArgumentNullException.ThrowIfNull(resource);
        lock (_gate)
        {
            _resources.Add(resource);
        }
    }

    public static TBuilder ApplyContainerLimits<TBuilder, TContainer, TConfiguration>(TBuilder builder)
        where TBuilder : ContainerBuilder<TBuilder, TContainer, TConfiguration>
        where TContainer : IContainer
        where TConfiguration : IContainerConfiguration
    {
        return builder
            .WithCleanUp(true)
            .WithCreateParameterModifier(p =>
            {
                p.HostConfig ??= new();
                p.HostConfig.NanoCPUs = ContainerCpuNanoCores;
                p.HostConfig.Memory = ContainerMemoryBytes;
            });
    }

    public static MeasurementSnapshot BeginMeasurement() => new(
        Stopwatch.GetTimestamp(),
        Process.GetCurrentProcess().TotalProcessorTime,
        GC.GetTotalAllocatedBytes(precise: true),
        GC.CollectionCount(0),
        GC.CollectionCount(1),
        GC.CollectionCount(2));

    public static MeasurementDelta EndMeasurement(MeasurementSnapshot start, long messageCount)
    {
        var wall = Stopwatch.GetElapsedTime(start.Timestamp);
        var cpuEnd = Process.GetCurrentProcess().TotalProcessorTime;
        var allocEnd = GC.GetTotalAllocatedBytes(precise: true);
        var wallSec = Math.Max(wall.TotalSeconds, 1e-6);
        var cpuPct = ((cpuEnd - start.CpuTime).TotalSeconds / (wallSec * Environment.ProcessorCount)) * 100.0;
        var allocPerMsg = messageCount > 0 ? Math.Max(0, allocEnd - start.AllocatedBytes) / (double)messageCount : 0.0;

        return new MeasurementDelta(
            wallSec,
            messageCount > 0 ? messageCount / wallSec : 0.0,
            Math.Max(0.0, cpuPct),
            allocPerMsg,
            GC.CollectionCount(0) - start.Gen0,
            GC.CollectionCount(1) - start.Gen1,
            GC.CollectionCount(2) - start.Gen2);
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
