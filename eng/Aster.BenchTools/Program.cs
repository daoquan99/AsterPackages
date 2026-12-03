using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Aster.BenchTools;

internal static class Program
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    private static readonly UTF8Encoding Utf8NoBom = new(encoderShouldEmitUTF8Identifier: false);

    private static int Main(string[] args)
    {
        if (args.Length == 0 || string.Equals(args[0], "affinity", StringComparison.OrdinalIgnoreCase))
        {
            var subArgs = args.Length > 0 ? args[1..] : [];
            return RunAffinity(subArgs);
        }

        if (string.Equals(args[0], "order", StringComparison.OrdinalIgnoreCase))
        {
            return RunOrder(args[1..]);
        }

        if (string.Equals(args[0], "summarize", StringComparison.OrdinalIgnoreCase))
        {
            return RunSummarize(args[1..]);
        }

        if (args[0] is "--help" or "-h")
        {
            PrintHelp();
            return 0;
        }

        return RunAffinity(args);
    }

    private static int RunAffinity(string[] args)
    {
        var spec = "auto";
        var json = false;

        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--help":
                case "-h":
                    PrintHelp();
                    return 0;
                case "--json":
                    json = true;
                    break;
                case "--resolve" when i + 1 < args.Length:
                    spec = args[++i];
                    break;
                default:
                    Console.Error.WriteLine($"Unknown or incomplete option '{args[i]}'.");
                    return 2;
            }
        }

        var topology = CpuTopologyDetector.Detect();
        AffinityResolution resolution;
        try
        {
            resolution = CpuTopologyDetector.ResolveAffinity(spec, topology);
        }
        catch (ArgumentException ex)
        {
            Console.Error.WriteLine(ex.Message);
            return 2;
        }

        var power = CpuTopologyDetector.GetPowerSource();

        if (json)
        {
            var payload = new
            {
                topology.IsHybrid,
                topology.PCoreMask,
                topology.PCoreHexMask,
                pCoreDecimalMask = topology.PCoreMask.ToString(CultureInfo.InvariantCulture),
                topology.ECoreMask,
                topology.ECoreHexMask,
                topology.AllMask,
                topology.AllHexMask,
                topology.PCorePhysicalCount,
                topology.ECorePhysicalCount,
                topology.PCoreLogicalCount,
                topology.ECoreLogicalCount,
                topology.TotalLogicalCount,
                topology.GroupCount,
                topology.SystemLogicalCount,
                topology.IsGroup0Only,
                topology.MaxEfficiencyClass,
                topology.MinEfficiencyClass,
                powerSource = power.DisplayText,
                powerStatus = power.Status,
                batteryPercent = power.BatteryPercent,
                resolution.RequestedSpec,
                resolution.Mode,
                resolution.Applied,
                resolution.Mask,
                resolution.HexMask,
                resolution.BdnAffinityArg,
                resolution.Reason,
            };
            Console.WriteLine(JsonSerializer.Serialize(payload, JsonOptions));
            return 0;
        }

        Console.WriteLine($"Hybrid CPU: {(topology.IsHybrid ? "yes" : "no")} (P-cores: {topology.PCorePhysicalCount} physical / {topology.PCoreLogicalCount} logical [Eff={topology.MaxEfficiencyClass}], E-cores: {topology.ECorePhysicalCount} physical / {topology.ECoreLogicalCount} logical [Eff={topology.MinEfficiencyClass}])");
        Console.WriteLine($"P-Core Affinity Mask: {topology.PCoreHexMask} ({topology.PCoreMask})");
        Console.WriteLine($"E-Core Affinity Mask: {topology.ECoreHexMask} ({topology.ECoreMask})");
        Console.WriteLine($"All Logical Mask: {topology.AllHexMask} ({topology.TotalLogicalCount} logical{(topology.IsGroup0Only ? $"; group 0 only out of {topology.SystemLogicalCount} across {topology.GroupCount} groups" : string.Empty)})");
        Console.WriteLine($"Power Source: {power.DisplayText}");
        Console.WriteLine($"Resolved ({resolution.RequestedSpec}): applied={resolution.Applied}, mask={resolution.HexMask ?? "none"}, bdn={resolution.BdnAffinityArg?.ToString(CultureInfo.InvariantCulture) ?? "none"} ({resolution.Reason})");
        return 0;
    }

    private static int RunOrder(string[] args)
    {
        var classesRaw = string.Empty;
        var repeat = 1;
        var seed = 20261203;

        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--classes" when i + 1 < args.Length:
                    classesRaw = args[++i];
                    break;
                case "--repeat" when i + 1 < args.Length:
                    if (!int.TryParse(args[++i], NumberStyles.Integer, CultureInfo.InvariantCulture, out repeat) || repeat < 1)
                    {
                        Console.Error.WriteLine("Invalid --repeat value.");
                        return 2;
                    }
                    break;
                case "--seed" when i + 1 < args.Length:
                    if (!int.TryParse(args[++i], NumberStyles.Integer, CultureInfo.InvariantCulture, out seed))
                    {
                        Console.Error.WriteLine("Invalid --seed value.");
                        return 2;
                    }
                    break;
                default:
                    Console.Error.WriteLine($"Unknown or incomplete option '{args[i]}'.");
                    return 2;
            }
        }

        var classes = classesRaw
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Distinct(StringComparer.Ordinal)
            .ToArray();

        var schedule = BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat, seed);
        Console.WriteLine(JsonSerializer.Serialize(schedule, JsonOptions));
        return 0;
    }

    private static int RunSummarize(string[] args)
    {
        string? dir = null;
        var title = "Benchmark Repeat Summary";
        var repeat = 1;
        var seed = 20261203;
        var affinitySummary = "auto";
        var powerSummary = "n/a";
        var threshold = 0.20;

        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--dir" when i + 1 < args.Length:
                    dir = args[++i];
                    break;
                case "--title" when i + 1 < args.Length:
                    title = args[++i];
                    break;
                case "--repeat" when i + 1 < args.Length:
                    _ = int.TryParse(args[++i], NumberStyles.Integer, CultureInfo.InvariantCulture, out repeat);
                    break;
                case "--seed" when i + 1 < args.Length:
                    _ = int.TryParse(args[++i], NumberStyles.Integer, CultureInfo.InvariantCulture, out seed);
                    break;
                case "--affinity-summary" when i + 1 < args.Length:
                    affinitySummary = args[++i];
                    break;
                case "--power-summary" when i + 1 < args.Length:
                    powerSummary = args[++i];
                    break;
                case "--threshold" when i + 1 < args.Length:
                    _ = double.TryParse(args[++i], NumberStyles.Float, CultureInfo.InvariantCulture, out threshold);
                    break;
                default:
                    Console.Error.WriteLine($"Unknown or incomplete option '{args[i]}'.");
                    return 2;
            }
        }

        if (string.IsNullOrWhiteSpace(dir) || !Directory.Exists(dir))
        {
            Console.Error.WriteLine("Missing or invalid --dir directory.");
            return 2;
        }

        var reportFiles = Directory.GetFiles(dir, "*-report-full.json", SearchOption.AllDirectories);
        var report = BenchmarkRepeatCoordinator.AggregateReports(reportFiles, threshold);
        var md = BenchmarkRepeatCoordinator.FormatSummaryMarkdown(report, title, repeat, seed, affinitySummary, powerSummary);

        File.WriteAllText(Path.Combine(dir, "summary.md"), md, Utf8NoBom);
        File.WriteAllText(Path.Combine(dir, "summary.json"), JsonSerializer.Serialize(report, JsonOptions), Utf8NoBom);

        Console.WriteLine(JsonSerializer.Serialize(report, JsonOptions));
        return 0;
    }

    private static void PrintHelp()
    {
        Console.WriteLine("Aster.BenchTools — CPU topology, affinity resolution, and BDN repeat aggregation");
        Console.WriteLine("Commands:");
        Console.WriteLine("  affinity [--resolve auto|none|<hexmask>] [--json]");
        Console.WriteLine("  order --classes <c1,c2,...> --repeat <N> [--seed <int>]");
        Console.WriteLine("  summarize --dir <outDir> [--title <text>] [--repeat <N>] [--seed <int>] [--threshold 0.20]");
    }
}
