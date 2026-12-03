using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Aster.BenchTools;

public sealed record BenchmarkScheduledRun(int RunIndex, string ClassName);

public sealed record BenchmarkRunPoint(
    int RunIndex,
    string ClassName,
    double MeanNs,
    double ErrorNs,
    double MedianNs,
    double AllocatedBytes);

public sealed record BenchmarkAggregateRow
{
    public required string FullName { get; init; }
    public required string ClassName { get; init; }
    public required string MethodName { get; init; }
    public required int RunCount { get; init; }
    public required double MedianMeanNs { get; init; }
    public required double MinMeanNs { get; init; }
    public required double MaxMeanNs { get; init; }
    public required double SpreadPercent { get; init; }
    public required double MedianErrorNs { get; init; }
    public required double MedianAllocatedBytes { get; init; }
    public required IReadOnlyList<BenchmarkRunPoint> Runs { get; init; }
}

public sealed record BenchmarkSummaryReport
{
    public required double DriftThresholdPercent { get; init; }
    public required IReadOnlyList<BenchmarkAggregateRow> Rows { get; init; }
    public required IReadOnlyList<string> Warnings { get; init; }
}

public static class BenchmarkRepeatCoordinator
{
    public static IReadOnlyList<BenchmarkScheduledRun> BuildShuffledSchedule(
        IReadOnlyList<string> classNames,
        int repeat,
        int seed)
    {
        ArgumentNullException.ThrowIfNull(classNames);
        if (repeat < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(repeat), "Repeat must be >= 1.");
        }

        var schedule = new List<BenchmarkScheduledRun>(classNames.Count * repeat);
        for (var run = 1; run <= repeat; run++)
        {
            foreach (var cls in classNames)
            {
                if (!string.IsNullOrWhiteSpace(cls))
                {
                    schedule.Add(new BenchmarkScheduledRun(run, cls.Trim()));
                }
            }
        }

        if (schedule.Count <= 1)
        {
            return schedule;
        }

        var state = unchecked((ulong)(long)seed);
        for (var i = schedule.Count - 1; i > 0; i--)
        {
            var j = NextBounded(ref state, i + 1);
            (schedule[i], schedule[j]) = (schedule[j], schedule[i]);
        }

        return schedule;
    }

    private static int NextBounded(ref ulong state, int upperExclusive)
    {
        var bound = (ulong)upperExclusive;
        var threshold = (0UL - bound) % bound;
        while (true)
        {
            var r = NextSplitMix64(ref state);
            if (r >= threshold)
            {
                return (int)(r % bound);
            }
        }
    }

    private static ulong NextSplitMix64(ref ulong state)
    {
        state += 0x9E3779B97F4A7C15UL;
        var z = state;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        return z ^ (z >> 31);
    }

    public static double ComputeMedian(IReadOnlyList<double> values)
    {
        ArgumentNullException.ThrowIfNull(values);
        if (values.Count == 0)
        {
            return 0.0;
        }

        var sorted = values.OrderBy(static v => v).ToArray();
        var mid = sorted.Length / 2;
        return sorted.Length % 2 == 0
            ? (sorted[mid - 1] + sorted[mid]) / 2.0
            : sorted[mid];
    }

    public static BenchmarkSummaryReport AggregateReports(
        IEnumerable<string> fullJsonPaths,
        double driftThresholdRatio = 0.20,
        string driftBenchmarkName = "Baseline_StjDirect")
    {
        ArgumentNullException.ThrowIfNull(fullJsonPaths);

        var points = new List<(string FullName, string ClassName, string MethodName, BenchmarkRunPoint Point)>();
        var runCounterByMethod = new Dictionary<string, int>(StringComparer.Ordinal);

        foreach (var path in fullJsonPaths.OrderBy(static p => p, StringComparer.OrdinalIgnoreCase))
        {
            if (!File.Exists(path))
            {
                continue;
            }

            using var stream = File.OpenRead(path);
            using var doc = JsonDocument.Parse(stream);
            if (!doc.RootElement.TryGetProperty("Benchmarks", out var benchmarks) || benchmarks.ValueKind != JsonValueKind.Array)
            {
                continue;
            }

            var inferredRun = InferRunIndexFromPath(path);

            foreach (var b in benchmarks.EnumerateArray())
            {
                var fullName = b.TryGetProperty("FullName", out var fn) ? fn.GetString() ?? string.Empty : string.Empty;
                var typeName = b.TryGetProperty("Type", out var tn) ? tn.GetString() ?? string.Empty : string.Empty;
                var ns = b.TryGetProperty("Namespace", out var nsp) ? nsp.GetString() ?? string.Empty : string.Empty;
                var method = b.TryGetProperty("Method", out var m) ? m.GetString() ?? string.Empty : string.Empty;
                var parameters = b.TryGetProperty("Parameters", out var pr) ? pr.GetString() ?? string.Empty : string.Empty;

                if (string.IsNullOrWhiteSpace(fullName))
                {
                    fullName = string.IsNullOrWhiteSpace(ns) ? $"{typeName}.{method}" : $"{ns}.{typeName}.{method}";
                }

                var key = string.IsNullOrWhiteSpace(parameters) ? fullName : $"{fullName}({parameters})";
                var methodDisplay = string.IsNullOrWhiteSpace(parameters) ? method : $"{method} [{parameters}]";
                var className = string.IsNullOrWhiteSpace(ns) ? typeName : $"{ns}.{typeName}";

                if (!b.TryGetProperty("Statistics", out var stats) || stats.ValueKind != JsonValueKind.Object)
                {
                    continue;
                }

                var mean = TryReadDouble(stats, "Mean", out var meanVal) ? meanVal : 0.0;
                var median = TryReadDouble(stats, "Median", out var medVal) ? medVal : mean;
                var margin = stats.TryGetProperty("ConfidenceInterval", out var ci)
                    && TryReadDouble(ci, "Margin", out var marginVal)
                    ? marginVal
                    : 0.0;

                var alloc = b.TryGetProperty("Memory", out var mem)
                    && TryReadDouble(mem, "BytesAllocatedPerOperation", out var allocVal)
                    ? allocVal
                    : 0.0;

                var nextCount = runCounterByMethod.GetValueOrDefault(key, 0) + 1;
                runCounterByMethod[key] = nextCount;
                var runIndex = inferredRun ?? nextCount;

                points.Add((key, className, methodDisplay, new BenchmarkRunPoint(runIndex, className, mean, margin, median, alloc)));
            }
        }

        return AggregatePoints(points, driftThresholdRatio, driftBenchmarkName);
    }

    public static BenchmarkSummaryReport AggregatePoints(
        IEnumerable<(string FullName, string ClassName, string MethodName, BenchmarkRunPoint Point)> points,
        double driftThresholdRatio = 0.20,
        string driftBenchmarkName = "Baseline_StjDirect")
    {
        ArgumentNullException.ThrowIfNull(points);

        var thresholdPct = driftThresholdRatio * 100.0;
        var rows = new List<BenchmarkAggregateRow>();
        var warnings = new List<string>();

        foreach (var group in points.GroupBy(static p => p.FullName, StringComparer.Ordinal))
        {
            var orderedRuns = group.Select(static g => g.Point).OrderBy(static r => r.RunIndex).ToArray();
            var first = group.First();
            var means = orderedRuns.Select(static r => r.MeanNs).ToArray();
            var errors = orderedRuns.Select(static r => r.ErrorNs).ToArray();
            var allocs = orderedRuns.Select(static r => r.AllocatedBytes).ToArray();

            var minMean = means.Min();
            var maxMean = means.Max();
            var medianMean = ComputeMedian(means);
            var spreadPct = minMean > 0.0 ? ((maxMean - minMean) / minMean) * 100.0 : 0.0;

            var row = new BenchmarkAggregateRow
            {
                FullName = group.Key,
                ClassName = first.ClassName,
                MethodName = first.MethodName,
                RunCount = orderedRuns.Length,
                MedianMeanNs = medianMean,
                MinMeanNs = minMean,
                MaxMeanNs = maxMean,
                SpreadPercent = spreadPct,
                MedianErrorNs = ComputeMedian(errors),
                MedianAllocatedBytes = ComputeMedian(allocs),
                Runs = orderedRuns,
            };

            rows.Add(row);

            if (row.RunCount >= 2
                && string.Equals(GetBaseMethodName(row.MethodName), driftBenchmarkName, StringComparison.Ordinal)
                && row.SpreadPercent > thresholdPct)
            {
                warnings.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"{row.MethodName} spread {row.SpreadPercent:F1}% ({FormatDuration(row.MinMeanNs)} - {FormatDuration(row.MaxMeanNs)}) exceeds {thresholdPct:F1}% threshold across {row.RunCount} runs."));
            }
        }

        return new BenchmarkSummaryReport
        {
            DriftThresholdPercent = thresholdPct,
            Rows = rows,
            Warnings = warnings,
        };
    }

    public static string FormatSummaryMarkdown(
        BenchmarkSummaryReport report,
        string title,
        int repeat,
        int seed,
        string affinitySummary,
        string powerSummary)
    {
        ArgumentNullException.ThrowIfNull(report);

        var sb = new StringBuilder();
        sb.AppendLine(CultureInfo.InvariantCulture, $"# {title}");
        sb.AppendLine();
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Repeat:** {repeat} process run(s) per class (fixed seed: `{seed}`)");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Affinity:** {affinitySummary}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Power:** {powerSummary}");

        if (report.Warnings.Count > 0)
        {
            sb.AppendLine();
            foreach (var warning in report.Warnings)
            {
                sb.AppendLine(CultureInfo.InvariantCulture, $"> **WARNING:** {warning}");
            }
        }

        sb.AppendLine();
        sb.AppendLine("| Class | Method | Runs | Median Mean | Min-Max Mean | Spread | Median Error | Median Alloc |");
        sb.AppendLine("|---|---|---:|---:|---:|---:|---:|---:|");

        foreach (var r in report.Rows)
        {
            var shortClass = r.ClassName.Contains('.', StringComparison.Ordinal)
                ? r.ClassName[(r.ClassName.LastIndexOf('.') + 1)..]
                : r.ClassName;
            sb.AppendLine(string.Create(
                CultureInfo.InvariantCulture,
                $"| `{shortClass}` | `{r.MethodName}` | {r.RunCount} | {FormatDuration(r.MedianMeanNs)} | {FormatDuration(r.MinMeanNs)} - {FormatDuration(r.MaxMeanNs)} | {r.SpreadPercent:F1}% | {FormatDuration(r.MedianErrorNs)} | {r.MedianAllocatedBytes:F0} B |"));
        }

        sb.AppendLine();
        sb.AppendLine("## Per-Run Mean");
        sb.AppendLine();
        sb.AppendLine("| Class | Method | Run | Mean | Error | Median | Alloc |");
        sb.AppendLine("|---|---|---:|---:|---:|---:|---:|");

        foreach (var r in report.Rows)
        {
            var shortClass = r.ClassName.Contains('.', StringComparison.Ordinal)
                ? r.ClassName[(r.ClassName.LastIndexOf('.') + 1)..]
                : r.ClassName;
            foreach (var pt in r.Runs)
            {
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| `{shortClass}` | `{r.MethodName}` | {pt.RunIndex} | {FormatDuration(pt.MeanNs)} | {FormatDuration(pt.ErrorNs)} | {FormatDuration(pt.MedianNs)} | {pt.AllocatedBytes:F0} B |"));
            }
        }

        return sb.ToString();
    }

    public static string FormatDuration(double ns)
    {
        return ns switch
        {
            >= 1_000_000_000.0 => string.Create(CultureInfo.InvariantCulture, $"{ns / 1_000_000_000.0:F3} s"),
            >= 1_000_000.0 => string.Create(CultureInfo.InvariantCulture, $"{ns / 1_000_000.0:F3} ms"),
            >= 1_000.0 => string.Create(CultureInfo.InvariantCulture, $"{ns / 1_000.0:F2} us"),
            _ => string.Create(CultureInfo.InvariantCulture, $"{ns:F2} ns"),
        };
    }

    public static int? InferRunIndexFromPath(string path)
    {
        ArgumentNullException.ThrowIfNull(path);

        var normalized = path.Replace('\\', '/');
        var segments = normalized.Split('/', StringSplitOptions.RemoveEmptyEntries);

        var lastRunsIndex = -1;
        for (var i = segments.Length - 2; i >= 0; i--)
        {
            if (string.Equals(segments[i], "runs", StringComparison.OrdinalIgnoreCase))
            {
                lastRunsIndex = i;
                break;
            }
        }

        if (lastRunsIndex < 0)
        {
            return null;
        }

        for (var i = lastRunsIndex + 1; i < segments.Length; i++)
        {
            var segment = segments[i];
            if (segment.StartsWith("run-", StringComparison.OrdinalIgnoreCase))
            {
                var rest = segment[4..];
                var dashIdx = rest.IndexOf('-', StringComparison.Ordinal);
                var numPart = dashIdx > 0 ? rest[..dashIdx] : rest;
                if (int.TryParse(numPart, NumberStyles.None, CultureInfo.InvariantCulture, out var run) && run > 0)
                {
                    return run;
                }
            }
        }

        return null;
    }

    private static bool TryReadDouble(JsonElement element, string propertyName, out double value)
    {
        if (element.ValueKind == JsonValueKind.Object
            && element.TryGetProperty(propertyName, out var prop)
            && prop.ValueKind == JsonValueKind.Number
            && prop.TryGetDouble(out value))
        {
            return true;
        }

        value = 0.0;
        return false;
    }

    private static string GetBaseMethodName(string methodName)
    {
        var bracketIdx = methodName.IndexOf('[', StringComparison.Ordinal);
        return bracketIdx >= 0 ? methodName[..bracketIdx].TrimEnd() : methodName;
    }
}
