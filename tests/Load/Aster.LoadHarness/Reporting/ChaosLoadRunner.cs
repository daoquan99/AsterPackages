using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Aster.LoadHarness.Reporting;

internal static class ChaosLoadRunner
{
    private static readonly UTF8Encoding Utf8NoBom = new(encoderShouldEmitUTF8Identifier: false);
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = false,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static async Task<LoadRunResult> RunAsync(
        string scenarioId,
        string targetLabel,
        LoadOptions options,
        LoadRunContext context,
        SoakSequenceTracker tracker,
        string containerImage,
        double defaultRateMsgPerSec,
        Func<long, CancellationToken, Task> publishOrEnqueueOneAsync,
        Func<string, int, CancellationToken, Task<string?>> injectFaultAsync,
        Func<CancellationToken, Task>? postDrainVerificationAsync,
        CancellationToken cancellationToken)
    {
        var faults = ParseResult.ParseChaosFaultList(options.ChaosFaults);
        var eventsFileName = $"{scenarioId}.chaos-events.jsonl";
        var eventsPath = string.IsNullOrWhiteSpace(context.OutputDirectory)
            ? null
            : Path.Combine(context.OutputDirectory, eventsFileName);

        if (!string.IsNullOrWhiteSpace(eventsPath))
        {
            var dir = Path.GetDirectoryName(eventsPath);
            if (!string.IsNullOrWhiteSpace(dir))
            {
                Directory.CreateDirectory(dir);
            }

            File.WriteAllText(eventsPath, string.Empty, Utf8NoBom);
        }

        var targetRate = options.TargetRate ?? defaultRateMsgPerSec;
        var workerCount = Math.Clamp(options.Producers, 2, 16);
        var perWorkerDelayMs = Math.Max(1, (int)Math.Round((workerCount * 1000.0) / targetRate));

        long nextSeq = -1;
        long publishedConfirmed = 0;

        context.SetActiveProgressProvider(
            () => (Volatile.Read(ref publishedConfirmed), tracker.UniqueReceived, tracker.DuplicateDeliveries),
            containerImage);

        using var stopProducingCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var abortWorkersCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var stopToken = stopProducingCts.Token;
        var abortToken = abortWorkersCts.Token;

        var snapshot = LoadRunContext.BeginMeasurement();
        var workers = new Task[workerCount];
        for (var w = 0; w < workerCount; w++)
        {
            workers[w] = Task.Run(async () =>
            {
                while (!stopToken.IsCancellationRequested)
                {
                    if ((Volatile.Read(ref publishedConfirmed) - tracker.UniqueReceived) > 25_000)
                    {
                        try
                        {
                            await Task.Delay(25, stopToken).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }

                        continue;
                    }

                    var seq = Interlocked.Increment(ref nextSeq);
                    var retryDelayMs = 100;
                    var committed = false;

                    while (!committed)
                    {
                        abortToken.ThrowIfCancellationRequested();
                        try
                        {
                            await publishOrEnqueueOneAsync(seq, abortToken).ConfigureAwait(false);
                            committed = true;
                        }
                        catch (OperationCanceledException) when (abortToken.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch
                        {
                            // Expected during chaos fault injection (pause/restart/kill-connection).
                            await Task.Delay(retryDelayMs, abortToken).ConfigureAwait(false);
                            retryDelayMs = Math.Min(retryDelayMs * 2, 1_000);
                        }
                    }

                    Interlocked.Increment(ref publishedConfirmed);

                    try
                    {
                        await Task.Delay(perWorkerDelayMs, stopToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }, CancellationToken.None);
        }

        var recordedEvents = new List<ChaosFaultEvent>();
        string? faultFailure = null;
        OperationCanceledException? outerCancel = null;

        try
        {
            // Ensure healthy baseline end-to-end flow before injecting the first fault.
            await LoadContainerHelpers.WaitUntilAsync(
                () => Task.FromResult(tracker.UniqueReceived >= 20),
                options.ChaosRecoveryTimeout,
                $"Chaos baseline flow did not reach 20 messages within {options.ChaosRecoveryTimeout.TotalSeconds:F0}s.",
                cancellationToken).ConfigureAwait(false);

            for (var round = 1; round <= options.ChaosRounds && faultFailure is null; round++)
            {
                foreach (var fault in faults)
                {
                    await Task.Delay(options.ChaosInterval, cancellationToken).ConfigureAwait(false);

                    var sentBefore = Volatile.Read(ref publishedConfirmed);
                    var recvBefore = tracker.UniqueReceived;
                    var startedAt = DateTimeOffset.UtcNow;
                    var faultSw = Stopwatch.StartNew();

                    Console.WriteLine($"[chaos] {scenarioId} round={round} fault={fault} target={targetLabel} (sent={sentBefore}, recv={recvBefore})...");
                    string? notes = null;
                    try
                    {
                        notes = await injectFaultAsync(fault, round, cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                    {
                        faultSw.Stop();
                        var failedEvent = new ChaosFaultEvent(
                            round,
                            fault,
                            targetLabel,
                            startedAt,
                            faultSw.Elapsed.TotalSeconds,
                            0.0,
                            Recovered: false,
                            sentBefore,
                            recvBefore,
                            Volatile.Read(ref publishedConfirmed),
                            tracker.UniqueReceived,
                            Notes: $"Fault injection threw {ex.GetType().Name}: {ex.Message}");
                        recordedEvents.Add(failedEvent);
                        await AppendEventAsync(eventsPath, failedEvent).ConfigureAwait(false);
                        faultFailure = failedEvent.Notes;
                        break;
                    }

                    faultSw.Stop();
                    var postFaultPubBaseline = Volatile.Read(ref publishedConfirmed);
                    var postFaultRecvBaseline = tracker.UniqueReceived;
                    var recSw = Stopwatch.StartNew();
                    var recovered = true;

                    try
                    {
                        await LoadContainerHelpers.WaitUntilAsync(
                            () => Task.FromResult(
                                Volatile.Read(ref publishedConfirmed) >= postFaultPubBaseline + 10
                                && tracker.UniqueReceived >= postFaultRecvBaseline + 10),
                            options.ChaosRecoveryTimeout,
                            $"Did not recover within {options.ChaosRecoveryTimeout.TotalSeconds:F0}s after '{fault}' (round {round}).",
                            cancellationToken).ConfigureAwait(false);
                    }
                    catch (TimeoutException ex)
                    {
                        recovered = false;
                        notes = string.IsNullOrWhiteSpace(notes) ? ex.Message : $"{notes}; {ex.Message}";
                        faultFailure = ex.Message;
                    }

                    recSw.Stop();
                    var sentAfter = Volatile.Read(ref publishedConfirmed);
                    var recvAfter = tracker.UniqueReceived;
                    Console.WriteLine(string.Create(
                        CultureInfo.InvariantCulture,
                        $"[chaos] {scenarioId} round={round} fault={fault} recovered={recovered} faultSec={faultSw.Elapsed.TotalSeconds:F1} recoverySec={recSw.Elapsed.TotalSeconds:F1} sent={sentAfter} recv={recvAfter} dup={tracker.DuplicateDeliveries}"));

                    var evt = new ChaosFaultEvent(
                        round,
                        fault,
                        targetLabel,
                        startedAt,
                        faultSw.Elapsed.TotalSeconds,
                        recSw.Elapsed.TotalSeconds,
                        recovered,
                        sentBefore,
                        recvBefore,
                        sentAfter,
                        recvAfter,
                        notes);
                    recordedEvents.Add(evt);
                    await AppendEventAsync(eventsPath, evt).ConfigureAwait(false);

                    if (!recovered)
                    {
                        break;
                    }
                }
            }

            if (faultFailure is null)
            {
                await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            await stopProducingCts.CancelAsync().ConfigureAwait(false);
            if (faultFailure is not null)
            {
                await abortWorkersCts.CancelAsync().ConfigureAwait(false);
            }
            try
            {
                await Task.WhenAll(workers).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
            {
                outerCancel = ex;
            }
            catch
            {
                // Surface main scenario result; individual worker errors only happen on outer cancellation.
            }
        }

        if (outerCancel is not null)
        {
            throw outerCancel;
        }

        var totalExpected = Volatile.Read(ref nextSeq) + 1;
        // Wait for publishedConfirmed to match totalExpected (already guaranteed because workers only exit after committing their taken seq).
        totalExpected = Math.Max(totalExpected, Volatile.Read(ref publishedConfirmed));

        string? drainFailure = null;
        if (faultFailure is null)
        {
            try
            {
                await tracker.WaitForAllPublishedReceivedAsync(totalExpected, options.ChaosRecoveryTimeout, cancellationToken)
                    .ConfigureAwait(false);
                if (postDrainVerificationAsync is not null)
                {
                    await postDrainVerificationAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                drainFailure = $"{ex.GetType().Name}: {ex.Message}";
            }
        }

        var delta = LoadRunContext.EndMeasurement(snapshot, totalExpected);
        context.ClearActiveTracker();
        var latency = tracker.GetLatencySummaryMs();

        var dupRatio = totalExpected > 0 ? tracker.DuplicateDeliveries / (double)totalExpected : 0.0;
        string? dupFailure = null;
        if (dupRatio > options.ChaosMaxDuplicateRatio)
        {
            dupFailure = string.Create(
                CultureInfo.InvariantCulture,
                $"Duplicate ratio {dupRatio:P2} ({tracker.DuplicateDeliveries}/{totalExpected}) exceeded limit {options.ChaosMaxDuplicateRatio:P2}.");
        }

        var failureReasons = new[] { faultFailure, drainFailure, dupFailure }
            .Where(static s => !string.IsNullOrWhiteSpace(s))
            .ToArray();
        var extraOk = failureReasons.Length == 0;
        var extraReason = extraOk ? null : string.Join("; ", failureReasons);

        var result = LoadCorrectnessTracker.EvaluateResult(
            scenarioId,
            1,
            totalExpected,
            tracker.UniqueReceived,
            tracker.DuplicateDeliveries,
            delta,
            latency,
            containerImage,
            extraConditionPassed: extraOk,
            extraFailureReason: extraReason);

        return result with
        {
            Chaos = new ChaosSummary
            {
                Target = targetLabel,
                PauseSeconds = options.ChaosPauseSeconds,
                Rounds = options.ChaosRounds,
                EventsFile = eventsPath is null ? null : eventsFileName,
                Events = recordedEvents,
            },
        };
    }

    private static async Task AppendEventAsync(string? eventsPath, ChaosFaultEvent evt)
    {
        if (string.IsNullOrWhiteSpace(eventsPath))
        {
            return;
        }

        var line = JsonSerializer.Serialize(evt, JsonOptions) + "\n";
        await File.AppendAllTextAsync(eventsPath, line, Utf8NoBom, CancellationToken.None).ConfigureAwait(false);
    }
}
