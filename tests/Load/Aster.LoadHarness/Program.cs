using System.Diagnostics;
using System.Reflection;
using System.Text.RegularExpressions;
using Aster.BenchTools;

namespace Aster.LoadHarness;

internal static class Program
{
    private static Task<int> Main(string[] args) => RunAsync(args, Console.Out, Console.Error);

    internal static async Task<int> RunAsync(
        string[] args,
        TextWriter output,
        TextWriter error,
        Func<Dictionary<string, Type>>? discoverScenarios = null)
    {
        var parse = ParseResult.Parse(args);
        if (parse.Outcome == ParseOutcome.Help)
        {
            PrintHelp(output);
            return 0;
        }

        if (parse.Outcome == ParseOutcome.InvalidArgs)
        {
            await error.WriteLineAsync($"Invalid arguments: {parse.ErrorMessage}").ConfigureAwait(false);
            return 2;
        }

        var options = parse.Options!;
        var scenarios = (discoverScenarios ?? DiscoverScenarios)();

        if (!scenarios.TryGetValue(options.Scenario, out var scenarioType))
        {
            if (ParseResult.KnownScenarioIds.Contains(options.Scenario))
            {
                await error.WriteLineAsync($"Scenario '{options.Scenario}' is not implemented on this commit.").ConfigureAwait(false);
                return 3;
            }

            await error.WriteLineAsync($"Unknown scenario '{options.Scenario}'.").ConfigureAwait(false);
            return 2;
        }

        var topology = CpuTopologyDetector.Detect();
        AffinityResolution affinityResolution;
        try
        {
            affinityResolution = CpuTopologyDetector.ResolveAffinity(options.Affinity, topology);
        }
        catch (ArgumentException ex)
        {
            await error.WriteLineAsync($"Invalid --affinity: {ex.Message}").ConfigureAwait(false);
            return 2;
        }

        var sha = ResolveCommitShortSha();
        var outDir = options.OutDirectory ?? Path.Combine(FindRepoRoot(), "artifacts", "load", sha);
        var reproduce = "dotnet run -c Release --project tests/Load/Aster.LoadHarness -- " + string.Join(' ', args);

        using var durationCts = new CancellationTokenSource(options.MaxDuration);
        using var userCancelCts = new CancellationTokenSource();
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(durationCts.Token, userCancelCts.Token);
        var cancelledByUser = 0;
        ConsoleCancelEventHandler cancelHandler = (_, e) =>
        {
            e.Cancel = true;
            Interlocked.Exchange(ref cancelledByUser, 1);
            userCancelCts.Cancel();
        };

        nint? previousAffinity = null;
        var results = new List<LoadRunResult>(options.Repeat);
        var currentRunIndex = 1;
        var currentRunStart = Stopwatch.GetTimestamp();
        var cancelled = false;

        await using var context = new LoadRunContext
        {
            OutputDirectory = outDir,
        };
        Console.CancelKeyPress += cancelHandler;
        try
        {
            if (affinityResolution.Applied && affinityResolution.Mask is { } affinityMask)
            {
                if (OperatingSystem.IsWindows() || OperatingSystem.IsLinux())
                {
                    try
                    {
                        using var currentProcess = Process.GetCurrentProcess();
                        previousAffinity = currentProcess.ProcessorAffinity;
                    }
                    catch
                    {
                        previousAffinity = null;
                    }
                }

                if (!CpuTopologyDetector.TryApplyCurrentProcessAffinity(affinityMask, out var affinityErr))
                {
                    await error.WriteLineAsync($"Warning: failed to set process affinity {affinityResolution.HexMask}: {affinityErr}").ConfigureAwait(false);
                    previousAffinity = null;
                }
            }

            var scenario = (ILoadScenario)Activator.CreateInstance(scenarioType)!;
            LoadReporter.InitializeJsonLinesFile(outDir, options.Scenario);

            for (var run = 1; run <= options.Repeat; run++)
            {
                currentRunIndex = run;
                currentRunStart = Stopwatch.GetTimestamp();
                context.ClearActiveTracker();
                linkedCts.Token.ThrowIfCancellationRequested();

                var result = await scenario.RunAsync(options with { Repeat = 1 }, context, linkedCts.Token).ConfigureAwait(false);
                var runResult = result with { RunIndex = run };
                results.Add(runResult);
                await LoadReporter.AppendJsonLineAsync(outDir, sha, options, runResult).ConfigureAwait(false);
            }
        }
        catch (NotImplementedException ex)
        {
            await error.WriteLineAsync($"Unimplemented mode or scenario: {ex.Message}").ConfigureAwait(false);
            return 3;
        }
        catch (OperationCanceledException) when (linkedCts.Token.IsCancellationRequested)
        {
            cancelled = true;
            var isUserCancel = Volatile.Read(ref cancelledByUser) != 0;
            var cancelStatus = isUserCancel ? "CANCELLED" : "TIMEOUT";
            var elapsed = Math.Max(Stopwatch.GetElapsedTime(currentRunStart).TotalSeconds, 0.0);
            var progress = context.GetCancellationProgress(options.Messages);
            var cancelledRun = new LoadRunResult
            {
                Scenario = options.Scenario,
                RunIndex = currentRunIndex,
                Passed = false,
                Status = cancelStatus,
                FailureReason = isUserCancel
                    ? "Load run cancelled by Ctrl+C."
                    : $"Load run cancelled after --max-duration ({options.MaxDuration}).",
                ExpectedMessages = progress.ExpectedMessages,
                UniqueReceivedMessages = progress.UniqueReceivedMessages,
                DuplicateMessages = progress.DuplicateMessages,
                ElapsedSeconds = elapsed,
                MessagesPerSecond = 0.0,
                ContainerImage = progress.ContainerImage,
            };
            results.Add(cancelledRun);
            await LoadReporter.AppendJsonLineAsync(outDir, sha, options, cancelledRun).ConfigureAwait(false);
            await error.WriteLineAsync(
                $"Load run {currentRunIndex} {cancelStatus.ToLowerInvariant()} after {elapsed:F2}s (received {progress.UniqueReceivedMessages}/{progress.ExpectedMessages}).")
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            var elapsed = Math.Max(Stopwatch.GetElapsedTime(currentRunStart).TotalSeconds, 0.0);
            var progress = context.GetCancellationProgress(options.Messages);
            var failureReason = FormatFailureReason(ex);
            var failedRun = new LoadRunResult
            {
                Scenario = options.Scenario,
                RunIndex = currentRunIndex,
                Passed = false,
                Status = "FAILED",
                FailureReason = failureReason,
                ExpectedMessages = progress.ExpectedMessages,
                UniqueReceivedMessages = progress.UniqueReceivedMessages,
                DuplicateMessages = progress.DuplicateMessages,
                ElapsedSeconds = elapsed,
                MessagesPerSecond = 0.0,
                ContainerImage = progress.ContainerImage,
            };
            results.Add(failedRun);
            await LoadReporter.AppendJsonLineAsync(outDir, sha, options, failedRun).ConfigureAwait(false);
            await error.WriteLineAsync(
                $"Load run {currentRunIndex} failed ({ex.GetType().Name}) after {elapsed:F2}s: {FormatFailureDetail(ex)}")
                .ConfigureAwait(false);
        }
        finally
        {
            Console.CancelKeyPress -= cancelHandler;
            if (previousAffinity is { } restoreAffinity && (OperatingSystem.IsWindows() || OperatingSystem.IsLinux()))
            {
                try
                {
                    using var currentProcess = Process.GetCurrentProcess();
                    currentProcess.ProcessorAffinity = restoreAffinity;
                }
                catch
                {
                    // Best-effort restore.
                }
            }
            await context.DisposeAsync().ConfigureAwait(false);
        }

        if (results.Count > 0)
        {
            await LoadReporter.WriteSummaryMarkdownAsync(outDir, sha, options, results, reproduce).ConfigureAwait(false);
        }

        if (cancelled)
        {
            return 1;
        }

        var allPassed = results.Count > 0 && results.All(r => r.Passed && r.MissingMessages == 0);
        return allPassed ? 0 : 1;
    }

    internal static Dictionary<string, Type> DiscoverScenarios()
    {
        var map = new Dictionary<string, Type>(StringComparer.Ordinal);
        foreach (var type in typeof(Program).Assembly.GetTypes())
        {
            if (type.IsAbstract || !typeof(ILoadScenario).IsAssignableFrom(type))
            {
                continue;
            }

            var attr = type.GetCustomAttribute<LoadScenarioAttribute>();
            if (attr is null)
            {
                continue;
            }

            if (!map.TryAdd(attr.Id, type))
            {
                throw new InvalidOperationException($"Duplicate [LoadScenario(\"{attr.Id}\")] registration.");
            }
        }

        return map;
    }

    private static void PrintHelp(TextWriter output)
    {
        output.WriteLine("ASTER Load Harness (tech-design-p10 §3, ADR-025)");
        output.WriteLine("Usage:");
        output.WriteLine("  dotnet run -c Release --project tests/Load/Aster.LoadHarness -- --scenario <id>");
        output.WriteLine("    [--messages 100000] [--warmup 5000] [--payload-bytes 512] [--producers 16]");
        output.WriteLine("    [--consumer-concurrency 16] [--prefetch <1..65535|auto>] [--repeat 3] [--max-duration 600s]");
        output.WriteLine("    [--publish-mode single|batch] [--batch-size 100] [--outbox-concurrency 1] [--outbox-batch 50]");
        output.WriteLine("    [--kafka-linger-ms <n>] [--kafka-batch-bytes <n>] [--kafka-compression none|lz4|zstd|gzip|snappy]");
        output.WriteLine("    [--inbox-duplicates 0.0] [--inbox-check insert-first|check-first] [--affinity auto|none|<hexmask>]");
        output.WriteLine("    [--rabbit-separate-connections true|false] [--rabbit-publisher-channels <1..128>]");
        output.WriteLine("    [--rabbit-prefetch-budget-bytes <n|none>] [--rabbit-max-message-bytes <n>] [--out artifacts/load/<sha>]");
        output.WriteLine("    [--soak-duration <1s..24h>] [--soak-warmup <0s..24h>] [--sample-interval <1s..1h>]");
        output.WriteLine("    [--target-rate <msg/s>] [--max-rss-growth-pct <10>] [--soak-in-flight <1..256>]");
        output.WriteLine("    [--sql-memory-mb <256..65536>] [--container-memory-mb <512..65536>]");
        output.WriteLine("    [--chaos-faults all|kill-connection,pause,restart] [--chaos-pause-seconds <30>] [--chaos-rounds <1>]");
        output.WriteLine("    [--chaos-interval <10s>] [--chaos-recovery-timeout <120s>] [--chaos-target auto|broker|db|both] [--chaos-max-dup-ratio <0.5>]");
        output.WriteLine();
        var discovered = DiscoverScenarios().Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray();
        output.WriteLine($"Implemented scenarios ({discovered.Length}): {(discovered.Length == 0 ? "(none)" : string.Join(", ", discovered))}");
        output.WriteLine($"Catalog scenario IDs: {string.Join(", ", ParseResult.KnownScenarioIds.OrderBy(k => k, StringComparer.Ordinal))}");
    }

    private static string ResolveCommitShortSha()
    {
        try
        {
            var psi = new ProcessStartInfo("git", "rev-parse --short=7 HEAD")
            {
                WorkingDirectory = FindRepoRoot(),
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            using var p = Process.Start(psi);
            if (p is not null)
            {
                var sha = p.StandardOutput.ReadToEnd().Trim();
                p.WaitForExit(3000);
                if (p.ExitCode == 0 && !string.IsNullOrWhiteSpace(sha))
                {
                    return sha;
                }
            }
        }
        catch
        {
            // Fallback when git is unavailable.
        }

        return "unknown";
    }

    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Aster.slnx")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName ?? Directory.GetCurrentDirectory();
    }

    internal static string FormatFailureReason(Exception ex)
        => $"{ex.GetType().Name}: {FormatFailureDetail(ex)}";

    internal static string FormatFailureDetail(Exception ex)
    {
        var outerMsg = SanitizeErrorMessage(ex.Message);
        if (ex.InnerException is not { } inner)
        {
            return outerMsg;
        }

        var innerMsg = SanitizeErrorMessage(inner.Message);
        return $"{outerMsg} ---> {inner.GetType().Name}: {innerMsg}";
    }

    private static string SanitizeErrorMessage(string? message)
    {
        if (string.IsNullOrEmpty(message))
        {
            return string.Empty;
        }

        var sanitized = Regex.Replace(
            message,
            @"(?i)(Password|Pwd|Secret|Token|SharedAccessKey|AccountKey)\s*=\s*[^;""'\r\n]+",
            "$1=***",
            RegexOptions.CultureInvariant);
        sanitized = Regex.Replace(
            sanitized,
            @"([a-zA-Z][a-zA-Z0-9+\-.]*://)([^/@\s]+):([^/@\s]+)@",
            "$1***:***@",
            RegexOptions.CultureInvariant);
        return sanitized;
    }
}
