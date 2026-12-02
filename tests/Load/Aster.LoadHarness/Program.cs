using System.Diagnostics;
using System.Reflection;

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

        var sha = ResolveCommitShortSha();
        var outDir = options.OutDirectory ?? Path.Combine(FindRepoRoot(), "artifacts", "load", sha);

        using var cts = new CancellationTokenSource(options.MaxDuration);
        ConsoleCancelEventHandler cancelHandler = (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };
        Console.CancelKeyPress += cancelHandler;

        var results = new List<LoadRunResult>(options.Repeat);
        await using var context = new LoadRunContext();
        try
        {
            var scenario = (ILoadScenario)Activator.CreateInstance(scenarioType)!;
            for (var run = 1; run <= options.Repeat; run++)
            {
                cts.Token.ThrowIfCancellationRequested();
                var result = await scenario.RunAsync(options with { Repeat = 1 }, context, cts.Token).ConfigureAwait(false);
                results.Add(result with { RunIndex = run });
            }
        }
        catch (NotImplementedException ex)
        {
            await error.WriteLineAsync($"Unimplemented mode or scenario: {ex.Message}").ConfigureAwait(false);
            return 3;
        }
        catch (OperationCanceledException)
        {
            await error.WriteLineAsync("Load run cancelled due to --max-duration or Ctrl+C.").ConfigureAwait(false);
            return 1;
        }
        finally
        {
            Console.CancelKeyPress -= cancelHandler;
            await context.DisposeAsync().ConfigureAwait(false);
        }

        var reproduce = "dotnet run -c Release --project tests/Load/Aster.LoadHarness -- " + string.Join(' ', args);
        await LoadReporter.WriteReportsAsync(outDir, sha, options, results, reproduce).ConfigureAwait(false);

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
        output.WriteLine("    [--consumer-concurrency 16] [--prefetch 64] [--repeat 3] [--max-duration 600s]");
        output.WriteLine("    [--publish-mode single|batch] [--batch-size 100] [--outbox-concurrency 1] [--outbox-batch 50]");
        output.WriteLine("    [--kafka-linger-ms <n>] [--kafka-batch-bytes <n>] [--kafka-compression none|lz4|zstd|gzip|snappy]");
        output.WriteLine("    [--inbox-duplicates 0.0] [--inbox-check insert-first|check-first] [--out artifacts/load/<sha>]");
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
}
