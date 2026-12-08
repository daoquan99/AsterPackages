using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace Aster.Benchmarks.ColdStart;

internal static class Program
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    private static async Task<int> Main(string[] args)
    {
        var startTimestamp = Stopwatch.GetTimestamp();

        if (args.Length >= 2 && string.Equals(args[0], "--child", StringComparison.Ordinal))
        {
            if (args.Length != 2 || string.IsNullOrWhiteSpace(args[1]))
            {
                await Console.Error.WriteLineAsync("Usage: --child <case-id>").ConfigureAwait(false);
                return 2;
            }

            return await RunChildAsync(args[1], startTimestamp).ConfigureAwait(false);
        }

        return await RunParentAsync(args).ConfigureAwait(false);
    }

    private static async Task<int> RunChildAsync(string caseId, long startTimestamp)
    {
        var cases = DiscoverCases();
        if (!cases.TryGetValue(caseId, out var method))
        {
            await Console.Error.WriteLineAsync($"Unknown cold-start case '{caseId}'.").ConfigureAwait(false);
            return 2;
        }

        var allocBefore = GC.GetTotalAllocatedBytes(precise: true);
        await InvokeCaseAsync(method).ConfigureAwait(false);
        var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
        var allocAfter = GC.GetTotalAllocatedBytes(precise: true);

        double sinceProcessStartMs;
        using (var proc = Process.GetCurrentProcess())
        {
            sinceProcessStartMs = Math.Max(elapsedMs, (DateTime.UtcNow - proc.StartTime.ToUniversalTime()).TotalMilliseconds);
        }

        var result = new ColdStartSample(
            Case: caseId,
            TFirstResultMs: Math.Round(elapsedMs, 3),
            TSinceProcessStartMs: Math.Round(sinceProcessStartMs, 3),
            AllocBytes: Math.Max(0L, allocAfter - allocBefore));

        Console.WriteLine(JsonSerializer.Serialize(result, JsonOptions));
        return 0;
    }

    private static async Task<int> RunParentAsync(string[] args)
    {
        var runs = 20;
        string? casePattern = null;
        var noPublish = false;

        for (var i = 0; i < args.Length; i++)
        {
            var arg = args[i];
            switch (arg)
            {
                case "--help":
                case "-h":
                    PrintHelp();
                    return 0;
                case "--runs":
                    if (i + 1 >= args.Length || !int.TryParse(args[++i], NumberStyles.Integer, CultureInfo.InvariantCulture, out runs) || runs < 1)
                    {
                        await Console.Error.WriteLineAsync("--runs requires a positive integer >= 1.").ConfigureAwait(false);
                        return 2;
                    }
                    break;
                case "--case":
                    if (i + 1 >= args.Length || string.IsNullOrWhiteSpace(args[i + 1]))
                    {
                        await Console.Error.WriteLineAsync("--case requires a case id or glob pattern.").ConfigureAwait(false);
                        return 2;
                    }
                    casePattern = args[++i];
                    break;
                case "--no-publish":
                    noPublish = true;
                    break;
                default:
                    await Console.Error.WriteLineAsync($"Unknown argument '{arg}'.").ConfigureAwait(false);
                    return 2;
            }
        }

        var allCases = DiscoverCases();
        var selected = SelectCases(allCases, casePattern);

        if (casePattern is not null && selected.Count == 0)
        {
            await Console.Error.WriteLineAsync($"No cold-start cases matched pattern '{casePattern}'.").ConfigureAwait(false);
            return 2;
        }

        if (selected.Count == 0)
        {
            Console.WriteLine("No [ColdStartCase] entries registered in this assembly.");
            return 0;
        }

        var repoRoot = FindRepoRoot();
        var publishDir = Path.Combine(repoRoot, "artifacts", "coldstart", "bin");
        var publishedDll = Path.Combine(publishDir, $"{typeof(Program).Assembly.GetName().Name}.dll");

        if (!noPublish)
        {
            var projPath = Path.Combine(repoRoot, "tests", "Benchmarks", "Aster.Benchmarks.ColdStart", "Aster.Benchmarks.ColdStart.csproj");
            var pubExit = await PublishColdStartAsync(projPath, publishDir).ConfigureAwait(false);
            if (pubExit != 0)
            {
                await Console.Error.WriteLineAsync($"dotnet publish failed with exit code {pubExit}.").ConfigureAwait(false);
                return 1;
            }
        }

        if (!File.Exists(publishedDll))
        {
            await Console.Error.WriteLineAsync($"Published cold-start assembly not found at '{publishedDll}'.").ConfigureAwait(false);
            return 1;
        }

        var summaries = new List<CaseSummary>(selected.Count);
        var anyFailed = false;

        foreach (var (id, _) in selected)
        {
            var samples = new List<ColdStartSample>(runs);
            var failed = false;

            for (var run = 0; run < runs; run++)
            {
                var sample = await RunChildProcessAsync(publishedDll, id).ConfigureAwait(false);
                if (sample is null)
                {
                    failed = true;
                    break;
                }

                samples.Add(sample);
            }

            if (failed || samples.Count == 0)
            {
                anyFailed = true;
                summaries.Add(new CaseSummary(id, Failed: true, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0));
                continue;
            }

            var firstResults = samples.Select(s => s.TFirstResultMs).ToArray();
            var sinceStarts = samples.Select(s => s.TSinceProcessStartMs).ToArray();
            var allocs = samples.Select(s => (double)s.AllocBytes).ToArray();

            summaries.Add(new CaseSummary(
                id,
                Failed: false,
                samples.Count,
                Median(firstResults),
                Percentile(firstResults, 0.90),
                firstResults.Min(),
                Median(sinceStarts),
                Percentile(sinceStarts, 0.90),
                sinceStarts.Min(),
                Median(allocs),
                Percentile(allocs, 0.90),
                allocs.Min()));
        }

        PrintSummary(summaries);
        return anyFailed ? 1 : 0;
    }

    private static async Task<int> PublishColdStartAsync(string projectPath, string publishDir)
    {
        if (Directory.Exists(publishDir))
        {
            Directory.Delete(publishDir, recursive: true);
        }

        Directory.CreateDirectory(publishDir);

        var psi = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        psi.ArgumentList.Add("publish");
        psi.ArgumentList.Add(projectPath);
        psi.ArgumentList.Add("-c");
        psi.ArgumentList.Add("Release");
        psi.ArgumentList.Add("-o");
        psi.ArgumentList.Add(publishDir);
        psi.ArgumentList.Add("-p:PublishReadyToRun=false");

        using var proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start dotnet publish.");
        proc.StandardInput.Close();
        var stdoutTask = proc.StandardOutput.ReadToEndAsync();
        var stderrTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync().ConfigureAwait(false);
        var stdout = await stdoutTask.ConfigureAwait(false);
        var stderr = await stderrTask.ConfigureAwait(false);

        if (proc.ExitCode != 0)
        {
            await Console.Error.WriteLineAsync(stdout).ConfigureAwait(false);
            await Console.Error.WriteLineAsync(stderr).ConfigureAwait(false);
        }

        return proc.ExitCode;
    }

    private static async Task<ColdStartSample?> RunChildProcessAsync(string dllPath, string caseId)
    {
        var psi = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        psi.ArgumentList.Add(dllPath);
        psi.ArgumentList.Add("--child");
        psi.ArgumentList.Add(caseId);
        psi.Environment.Remove("DOTNET_ReadyToRun");
        psi.Environment.Remove("DOTNET_TieredPGO");

        using var proc = Process.Start(psi);
        if (proc is null)
        {
            return null;
        }

        proc.StandardInput.Close();

        var stdoutTask = proc.StandardOutput.ReadToEndAsync();
        var stderrTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync().ConfigureAwait(false);
        var stdout = await stdoutTask.ConfigureAwait(false);
        var stderr = await stderrTask.ConfigureAwait(false);

        if (proc.ExitCode != 0)
        {
            await Console.Error.WriteLineAsync($"Child '{caseId}' exited {proc.ExitCode}: {stderr.Trim()}").ConfigureAwait(false);
            return null;
        }

        var line = stdout
            .Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .LastOrDefault(l => l.StartsWith('{'));

        if (string.IsNullOrWhiteSpace(line))
        {
            await Console.Error.WriteLineAsync($"Child '{caseId}' emitted no JSON line.").ConfigureAwait(false);
            return null;
        }

        try
        {
            return JsonSerializer.Deserialize<ColdStartSample>(line, JsonOptions);
        }
        catch (JsonException ex)
        {
            await Console.Error.WriteLineAsync($"Child '{caseId}' emitted invalid JSON ({ex.GetType().Name}).").ConfigureAwait(false);
            return null;
        }
    }

    private static async Task InvokeCaseAsync(MethodInfo method)
    {
        var result = method.Invoke(null, null);
        switch (result)
        {
            case null:
                return;
            case Task task:
                await task.ConfigureAwait(false);
                return;
            case ValueTask valueTask:
                await valueTask.ConfigureAwait(false);
                return;
            default:
                var type = result.GetType();
                if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ValueTask<>))
                {
                    var asTask = type.GetMethod(nameof(ValueTask<int>.AsTask))!;
                    await ((Task)asTask.Invoke(result, null)!).ConfigureAwait(false);
                }

                return;
        }
    }

    private static Dictionary<string, MethodInfo> DiscoverCases()
    {
        var map = new Dictionary<string, MethodInfo>(StringComparer.Ordinal);
        foreach (var type in typeof(Program).Assembly.GetTypes())
        {
            foreach (var method in type.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static))
            {
                var attr = method.GetCustomAttribute<ColdStartCaseAttribute>();
                if (attr is null)
                {
                    continue;
                }

                if (method.GetParameters().Length != 0)
                {
                    throw new InvalidOperationException($"[ColdStartCase(\"{attr.Id}\")] method '{type.FullName}.{method.Name}' must be parameterless.");
                }

                if (!map.TryAdd(attr.Id, method))
                {
                    throw new InvalidOperationException($"Duplicate [ColdStartCase(\"{attr.Id}\")] registration.");
                }
            }
        }

        return map;
    }

    private static List<(string Id, MethodInfo Method)> SelectCases(Dictionary<string, MethodInfo> allCases, string? pattern)
    {
        var ordered = allCases
            .OrderBy(kv => kv.Key, StringComparer.Ordinal)
            .Select(kv => (kv.Key, kv.Value))
            .ToList();

        if (string.IsNullOrWhiteSpace(pattern))
        {
            return ordered;
        }

        var regexPattern = "^" + Regex.Escape(pattern).Replace("\\*", ".*", StringComparison.Ordinal) + "$";
        var regex = new Regex(regexPattern, RegexOptions.CultureInvariant);
        return ordered.Where(c => regex.IsMatch(c.Key)).ToList();
    }

    private static double Median(double[] values) => Percentile(values, 0.50);

    private static double Percentile(double[] values, double p)
    {
        var sorted = values.OrderBy(v => v).ToArray();
        if (sorted.Length == 1)
        {
            return sorted[0];
        }

        var index = p * (sorted.Length - 1);
        var lo = (int)Math.Floor(index);
        var hi = (int)Math.Ceiling(index);
        if (lo == hi)
        {
            return sorted[lo];
        }

        var weight = index - lo;
        return sorted[lo] + (sorted[hi] - sorted[lo]) * weight;
    }

    private static void PrintSummary(IReadOnlyList<CaseSummary> summaries)
    {
        Console.WriteLine("| Case | Status | Runs | FirstResult Median (ms) | FirstResult P90 (ms) | FirstResult Min (ms) | ProcessStart Median (ms) | Alloc Median (B) |");
        Console.WriteLine("|---|---|---:|---:|---:|---:|---:|---:|");
        foreach (var s in summaries)
        {
            if (s.Failed)
            {
                Console.WriteLine($"| `{s.Id}` | FAILED | 0 | - | - | - | - | - |");
            }
            else
            {
                Console.WriteLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| `{s.Id}` | OK | {s.Runs} | {s.FirstMedianMs:F3} | {s.FirstP90Ms:F3} | {s.FirstMinMs:F3} | {s.ProcessMedianMs:F3} | {s.AllocMedianBytes:F0} |"));
            }
        }
    }

    private static void PrintHelp()
    {
        Console.WriteLine("ASTER Cold-Start Benchmark Runner (process-per-measurement, ADR-024 §5)");
        Console.WriteLine("Usage:");
        Console.WriteLine("  dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.ColdStart -- [--runs 20] [--case <pattern>]");
        Console.WriteLine("  dotnet <Aster.Benchmarks.ColdStart.dll> --child <case-id>");
        var cases = DiscoverCases().Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray();
        Console.WriteLine($"Registered cases ({cases.Length}): {(cases.Length == 0 ? "(none)" : string.Join(", ", cases))}");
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

    private sealed record ColdStartSample(
        string Case,
        [property: JsonPropertyName("tFirstResultMs")] double TFirstResultMs,
        [property: JsonPropertyName("tSinceProcessStartMs")] double TSinceProcessStartMs,
        long AllocBytes);

    private sealed record CaseSummary(
        string Id,
        bool Failed,
        int Runs,
        double FirstMedianMs,
        double FirstP90Ms,
        double FirstMinMs,
        double ProcessMedianMs,
        double ProcessP90Ms,
        double ProcessMinMs,
        double AllocMedianBytes,
        double AllocP90Bytes,
        double AllocMinBytes);
}
