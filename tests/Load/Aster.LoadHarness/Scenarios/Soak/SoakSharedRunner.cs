using System.Diagnostics;
using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;

namespace Aster.LoadHarness.Scenarios.Soak;

internal static class SoakSharedRunner
{
    internal readonly record struct SoakPacing(int MaxBatchPerTick, int MaxInFlightPerWorker);

    internal static SoakPacing ResolvePacing(
        LoadOptions options,
        double targetRate,
        int workerCount,
        int defaultInFlightPerWorker = 1)
    {
        var maxInFlightPerWorker = options.ResolveSoakInFlight(defaultInFlightPerWorker);
        var maxBatchPerTick = options.PublishMode == PublishMode.Batch
            ? Math.Clamp(options.BatchSize, 1, 100)
            : (maxInFlightPerWorker > 1
                ? 1
                : Math.Clamp((int)Math.Ceiling(targetRate / (workerCount * 20.0)), 1, 50));
        return new SoakPacing(maxBatchPerTick, maxInFlightPerWorker);
    }

    public static (TimeSpan Total, TimeSpan Warmup, TimeSpan Measured) ResolveDurations(LoadOptions options)
    {
        var total = options.SoakDuration ?? TimeSpan.FromHours(1);
        var defaultWarmup = total <= TimeSpan.FromMinutes(2)
            ? TimeSpan.FromSeconds(Math.Max(5, total.TotalSeconds * 0.2))
            : TimeSpan.FromMinutes(Math.Min(5.0, Math.Max(0.5, total.TotalMinutes * 0.1)));
        var warmup = options.SoakWarmup ?? defaultWarmup;
        if (warmup >= total)
        {
            warmup = TimeSpan.FromTicks(total.Ticks / 4);
        }

        var measured = total - warmup;
        return (total, warmup, measured);
    }

    public static async Task<LoadRunResult> RunBrokerSoakAsync(
        string scenarioId,
        LoadOptions options,
        LoadRunContext context,
        double defaultTargetRate,
        IServiceProvider provider,
        LoadTrackerRouter router,
        IEnumerable<int> watchedPorts,
        string? rabbitManagementHost,
        int? rabbitManagementPort,
        string containerImage,
        Func<long, string?>? partitionKeySelector,
        CancellationToken cancellationToken,
        int defaultInFlightPerWorker = 1)
    {
        var (totalDuration, warmupDuration, measuredDuration) = ResolveDurations(options);
        var targetRate = options.TargetRate ?? defaultTargetRate;
        var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

        var samplesFileName = $"{scenarioId}.soak-samples.jsonl";
        var samplesPath = string.IsNullOrWhiteSpace(context.OutputDirectory)
            ? null
            : Path.Combine(context.OutputDirectory, samplesFileName);

        var warmupRunId = $"sw-{Guid.NewGuid():N}";
        var measuredRunId = $"sm-{Guid.NewGuid():N}";
        var warmupTracker = new SoakSequenceTracker();
        var measuredTracker = new SoakSequenceTracker();
        router.Register(warmupRunId, warmupTracker);
        router.Register(measuredRunId, measuredTracker);

        long warmupPublished = 0;
        long measuredPublished = 0;
        var currentPhase = warmupDuration > TimeSpan.Zero ? "warmup" : "measured";

        await using var monitor = new SoakMetricsMonitor(
            options.SampleInterval,
            samplesPath,
            watchedPorts,
            rabbitManagementHost,
            rabbitManagementPort,
            () => Volatile.Read(ref currentPhase) == "warmup"
                ? (Volatile.Read(ref warmupPublished), warmupTracker.UniqueReceived, warmupTracker.DuplicateDeliveries)
                : (Volatile.Read(ref measuredPublished), measuredTracker.UniqueReceived, measuredTracker.DuplicateDeliveries),
            () => Volatile.Read(ref currentPhase),
            () => Volatile.Read(ref currentPhase) == "warmup"
                ? warmupTracker.ConsumeIntervalLatencySummaryMs()
                : measuredTracker.ConsumeIntervalLatencySummaryMs());

        context.SetActiveProgressProvider(
            () => (Volatile.Read(ref measuredPublished), measuredTracker.UniqueReceived, measuredTracker.DuplicateDeliveries),
            containerImage);

        try
        {
            await monitor.StartAsync(cancellationToken).ConfigureAwait(false);

            var batchEndpoint = options.PublishMode == PublishMode.Batch
                ? Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetRequiredService<IBatchPublishEndpoint>(provider)
                : null;
            var publishEndpoint = options.PublishMode == PublishMode.Individual
                ? Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetRequiredService<IPublishEndpoint>(provider)
                : null;

            Task PublishSliceAsync(string runId, long startSeq, int count, CancellationToken ct) =>
                PublishSoakSliceAsync(
                    publishEndpoint,
                    batchEndpoint,
                    runId,
                    startSeq,
                    count,
                    padding,
                    partitionKeySelector,
                    ct);

            var workerCount = Math.Clamp(options.Producers, 1, 64);
            var pacing = ResolvePacing(options, targetRate, workerCount, defaultInFlightPerWorker);
            var maxBatchPerTick = pacing.MaxBatchPerTick;
            var maxInFlightPerWorker = pacing.MaxInFlightPerWorker;

            if (warmupDuration > TimeSpan.Zero)
            {
                Volatile.Write(ref currentPhase, "warmup");
                Console.WriteLine($"[soak] {scenarioId}: warmup {warmupDuration} at {targetRate:F0} msg/s (producers={workerCount}, inFlightPerProducer={maxInFlightPerWorker})...");
                var wCount = await SoakRatePacer.RunAsync(
                    targetRate,
                    workerCount,
                    maxBatchPerTick,
                    (startSeq, count, ct) => PublishSliceAsync(warmupRunId, startSeq, count, ct),
                    warmupDuration,
                    cancellationToken,
                    shouldBackpressure: () => (Volatile.Read(ref warmupPublished) - warmupTracker.UniqueReceived) > 150_000,
                    onPublishedBatch: added => Interlocked.Add(ref warmupPublished, added),
                    maxInFlightPerWorker: maxInFlightPerWorker).ConfigureAwait(false);
                Volatile.Write(ref warmupPublished, wCount);
                await warmupTracker.WaitForAllPublishedReceivedAsync(wCount, TimeSpan.FromMinutes(3), cancellationToken).ConfigureAwait(false);
            }

            Volatile.Write(ref currentPhase, "measured");
            measuredTracker.BeginLatencyWindows();
            await monitor.CaptureSampleNowAsync(cancellationToken).ConfigureAwait(false);
            Console.WriteLine($"[soak] {scenarioId}: measured {measuredDuration} at {targetRate:F0} msg/s (producers={workerCount}, inFlightPerProducer={maxInFlightPerWorker})...");

            var snapshot = LoadRunContext.BeginMeasurement();
            var mCount = await SoakRatePacer.RunAsync(
                targetRate,
                workerCount,
                maxBatchPerTick,
                (startSeq, count, ct) => PublishSliceAsync(measuredRunId, startSeq, count, ct),
                measuredDuration,
                cancellationToken,
                shouldBackpressure: () => (Volatile.Read(ref measuredPublished) - measuredTracker.UniqueReceived) > 150_000,
                onPublishedBatch: added => Interlocked.Add(ref measuredPublished, added),
                maxInFlightPerWorker: maxInFlightPerWorker).ConfigureAwait(false);
            Volatile.Write(ref measuredPublished, mCount);

            await measuredTracker.WaitForAllPublishedReceivedAsync(mCount, TimeSpan.FromMinutes(5), cancellationToken).ConfigureAwait(false);
            var delta = LoadRunContext.EndMeasurement(snapshot, mCount);
            await monitor.StopAsync().ConfigureAwait(false);

            var samples = monitor.GetSamplesSnapshot();
            var verdict = SoakLeakEvaluator.Evaluate(
                samples,
                options.MaxRssGrowthPercentPerHour,
                samplesPath is null ? null : samplesFileName,
                totalDuration.TotalSeconds,
                warmupDuration.TotalSeconds,
                targetRate,
                measuredTracker.GetLatencyWindowsMs());

            var latency = measuredTracker.GetLatencySummaryMs();
            var result = LoadCorrectnessTracker.EvaluateResult(
                scenarioId,
                1,
                mCount,
                measuredTracker.UniqueReceived,
                measuredTracker.DuplicateDeliveries,
                delta,
                latency,
                containerImage,
                extraConditionPassed: verdict.Passed,
                extraFailureReason: verdict.FailureReason);

            return result with { Soak = verdict.Summary };
        }
        finally
        {
            context.ClearActiveTracker();
            router.Unregister(warmupRunId);
            router.Unregister(measuredRunId);
        }
    }

    private static async Task PublishSoakSliceAsync(
        IPublishEndpoint? publishEndpoint,
        IBatchPublishEndpoint? batchEndpoint,
        string runId,
        long startSeq,
        int count,
        string padding,
        Func<long, string?>? partitionKeySelector,
        CancellationToken cancellationToken)
    {
        if (batchEndpoint is not null)
        {
            var batch = new LoadTestMessage[count];
            for (var i = 0; i < count; i++)
            {
                batch[i] = LoadPayloadHelper.CreateMessage(runId, startSeq + i, padding);
            }

            await batchEndpoint.PublishBatch(
                batch,
                m => new PublishOptions
                {
                    MessageId = string.Create(CultureInfo.InvariantCulture, $"{m.RunId}:{m.Sequence}"),
                    PartitionKey = partitionKeySelector?.Invoke(m.Sequence),
                },
                cancellationToken).ConfigureAwait(false);
            return;
        }

        for (var i = 0; i < count; i++)
        {
            var seq = startSeq + i;
            var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
            await publishEndpoint!.Publish(
                msg,
                new PublishOptions
                {
                    MessageId = string.Create(CultureInfo.InvariantCulture, $"{msg.RunId}:{msg.Sequence}"),
                    PartitionKey = partitionKeySelector?.Invoke(seq),
                },
                cancellationToken).ConfigureAwait(false);
        }
    }
}
