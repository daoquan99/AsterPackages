using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;

namespace Aster.BenchTools;

public readonly record struct CpuCoreInfo(int Group, ulong Mask, byte EfficiencyClass, bool IsSmt);

public sealed record CpuTopologyInfo
{
    public bool IsHybrid { get; init; }
    public ulong PCoreMask { get; init; }
    public ulong ECoreMask { get; init; }
    public ulong AllMask { get; init; }
    public int PCorePhysicalCount { get; init; }
    public int ECorePhysicalCount { get; init; }
    public int PCoreLogicalCount { get; init; }
    public int ECoreLogicalCount { get; init; }
    public int TotalLogicalCount { get; init; }
    public int GroupCount { get; init; } = 1;
    public int SystemLogicalCount { get; init; }
    public bool IsGroup0Only => GroupCount > 1 || SystemLogicalCount > 64;
    public byte MaxEfficiencyClass { get; init; }
    public byte MinEfficiencyClass { get; init; }
    public string PCoreHexMask => $"0x{PCoreMask:X}";
    public string ECoreHexMask => $"0x{ECoreMask:X}";
    public string AllHexMask => $"0x{AllMask:X}";
}

public sealed record AffinityResolution
{
    public required string RequestedSpec { get; init; }
    public required string Mode { get; init; }
    public required bool Applied { get; init; }
    public ulong? Mask { get; init; }
    public string? HexMask => Mask.HasValue ? $"0x{Mask.Value:X}" : null;
    public int? BdnAffinityArg => Mask.HasValue && Mask.Value <= int.MaxValue ? (int)Mask.Value : null;
    public required string Reason { get; init; }
}

public sealed record PowerSourceInfo(string Status, int? BatteryPercent, string DisplayText);

public static partial class CpuTopologyDetector
{
    private const int RelationProcessorCore = 0;
    private const int CpuSetInformationType = 0;
    private const byte FlagSmt = 1;

    public static CpuTopologyInfo Detect()
    {
        if (OperatingSystem.IsWindows())
        {
            var cores = QueryWindowsLogicalProcessorCores();
            var topology = ComputeTopology(cores);
            if (!topology.IsHybrid)
            {
                var cpuSetCores = QueryWindowsCpuSetCores();
                var cpuSetTopology = ComputeTopology(cpuSetCores);
                if (cpuSetTopology.IsHybrid)
                {
                    return ReconcileSystemProcessorCount(cpuSetTopology);
                }
            }

            if (topology.TotalLogicalCount > 0)
            {
                return ReconcileSystemProcessorCount(topology);
            }
        }

        return BuildCpuInfoFallback(Environment.ProcessorCount);
    }

    public static CpuTopologyInfo BuildCpuInfoFallback(int systemProcessorCount)
    {
        var systemCount = Math.Max(systemProcessorCount, 1);
        var count = Math.Clamp(systemCount, 1, 64);
        var fallbackMask = count == 64 ? ulong.MaxValue : (1UL << count) - 1UL;
        var groupCount = ((systemCount - 1) / 64) + 1;
        return new CpuTopologyInfo
        {
            IsHybrid = false,
            PCoreMask = fallbackMask,
            ECoreMask = 0UL,
            AllMask = fallbackMask,
            PCorePhysicalCount = count,
            ECorePhysicalCount = 0,
            PCoreLogicalCount = count,
            ECoreLogicalCount = 0,
            TotalLogicalCount = count,
            GroupCount = groupCount,
            SystemLogicalCount = systemCount,
            MaxEfficiencyClass = 0,
            MinEfficiencyClass = 0,
        };
    }

    private static CpuTopologyInfo ReconcileSystemProcessorCount(CpuTopologyInfo topology)
    {
        var systemCount = Environment.ProcessorCount;
        if (systemCount <= 64 || topology.SystemLogicalCount >= systemCount)
        {
            return topology;
        }

        return topology with
        {
            SystemLogicalCount = systemCount,
            GroupCount = Math.Max(topology.GroupCount, ((systemCount - 1) / 64) + 1),
        };
    }

    public static CpuTopologyInfo ComputeTopology(IReadOnlyList<CpuCoreInfo> cores)
    {
        ArgumentNullException.ThrowIfNull(cores);

        var activeCores = cores.Where(static c => c.Mask != 0UL).ToArray();
        if (activeCores.Length == 0)
        {
            return new CpuTopologyInfo();
        }

        var groupMasks = new Dictionary<int, ulong>();
        foreach (var core in activeCores)
        {
            groupMasks[core.Group] = groupMasks.GetValueOrDefault(core.Group) | core.Mask;
        }

        var maxGroupIndex = groupMasks.Keys.Where(static g => g >= 0).DefaultIfEmpty(0).Max();
        var groupCount = Math.Max(groupMasks.Count, maxGroupIndex + 1);
        var systemLogicalCount = groupMasks.Values.Sum(static m => BitOperations.PopCount(m));

        var maxEff = activeCores.Max(static c => c.EfficiencyClass);
        var minEff = activeCores.Min(static c => c.EfficiencyClass);
        var isHybrid = maxEff > minEff;

        var group0 = activeCores.Where(static c => c.Group == 0).ToArray();
        if (group0.Length == 0)
        {
            return new CpuTopologyInfo
            {
                IsHybrid = isHybrid,
                GroupCount = groupCount,
                SystemLogicalCount = systemLogicalCount,
                MaxEfficiencyClass = maxEff,
                MinEfficiencyClass = minEff,
            };
        }

        ulong allMask = 0;
        ulong pCoreMask = 0;
        ulong eCoreMask = 0;
        var pPhysical = 0;
        var ePhysical = 0;

        foreach (var core in group0)
        {
            allMask |= core.Mask;
            if (!isHybrid || core.EfficiencyClass == maxEff)
            {
                pCoreMask |= core.Mask;
                pPhysical++;
            }
            else
            {
                eCoreMask |= core.Mask;
                ePhysical++;
            }
        }

        return new CpuTopologyInfo
        {
            IsHybrid = isHybrid,
            PCoreMask = pCoreMask,
            ECoreMask = eCoreMask,
            AllMask = allMask,
            PCorePhysicalCount = pPhysical,
            ECorePhysicalCount = ePhysical,
            PCoreLogicalCount = BitOperations.PopCount(pCoreMask),
            ECoreLogicalCount = BitOperations.PopCount(eCoreMask),
            TotalLogicalCount = BitOperations.PopCount(allMask),
            GroupCount = groupCount,
            SystemLogicalCount = systemLogicalCount,
            MaxEfficiencyClass = maxEff,
            MinEfficiencyClass = minEff,
        };
    }

    public static IReadOnlyList<CpuCoreInfo> ParseCpuSetRecords(
        IReadOnlyList<(ushort Group, byte LogicalProcessorIndex, byte CoreIndex, byte EfficiencyClass)> cpuSets)
    {
        ArgumentNullException.ThrowIfNull(cpuSets);

        var grouped = new Dictionary<(ushort Group, byte CoreIndex), (ulong Mask, byte Eff)>();
        foreach (var item in cpuSets)
        {
            if (item.LogicalProcessorIndex >= 64)
            {
                continue;
            }

            var bit = 1UL << item.LogicalProcessorIndex;
            var key = (item.Group, item.CoreIndex);
            if (grouped.TryGetValue(key, out var existing))
            {
                grouped[key] = (
                    existing.Mask | bit,
                    Math.Max(existing.Eff, item.EfficiencyClass));
            }
            else
            {
                grouped[key] = (bit, item.EfficiencyClass);
            }
        }

        return grouped
            .OrderBy(static kv => kv.Key.Group)
            .ThenBy(static kv => kv.Key.CoreIndex)
            .Select(static kv => new CpuCoreInfo(
                Group: kv.Key.Group,
                Mask: kv.Value.Mask,
                EfficiencyClass: kv.Value.Eff,
                IsSmt: BitOperations.PopCount(kv.Value.Mask) > 1))
            .ToArray();
    }

    private static string FormatGroup0Context(CpuTopologyInfo topology)
    {
        var systemCount = Math.Max(topology.SystemLogicalCount, topology.TotalLogicalCount);
        var groupCount = Math.Max(topology.GroupCount, ((Math.Max(systemCount, 1) - 1) / 64) + 1);
        return $"group 0 only: {topology.TotalLogicalCount}/{systemCount} logical CPUs across {groupCount} groups";
    }

    public static AffinityResolution ResolveAffinity(string? spec, CpuTopologyInfo topology)
    {
        ArgumentNullException.ThrowIfNull(topology);

        var normalized = string.IsNullOrWhiteSpace(spec) ? "auto" : spec.Trim();
        if (string.Equals(normalized, "auto", StringComparison.OrdinalIgnoreCase))
        {
            if (topology.IsHybrid && topology.PCoreMask != 0UL)
            {
                var reason = topology.IsGroup0Only
                    ? $"hybrid CPU detected ({topology.PCoreLogicalCount} P-core / {topology.ECoreLogicalCount} E-core logical CPUs in group 0); pinned to group 0 P-cores ({FormatGroup0Context(topology)})"
                    : $"hybrid CPU detected ({topology.PCoreLogicalCount} P-core / {topology.ECoreLogicalCount} E-core logical CPUs); pinned to P-cores";
                return new AffinityResolution
                {
                    RequestedSpec = "auto",
                    Mode = "auto",
                    Applied = true,
                    Mask = topology.PCoreMask,
                    Reason = reason,
                };
            }

            var baseReason = topology.IsHybrid
                ? (topology.IsGroup0Only
                    ? "hybrid CPU detected but group 0 P-core mask is empty; affinity not applied"
                    : "hybrid CPU detected but P-core mask is empty; affinity not applied")
                : "non-hybrid CPU; affinity not applied";

            return new AffinityResolution
            {
                RequestedSpec = "auto",
                Mode = "auto",
                Applied = false,
                Mask = null,
                Reason = topology.IsGroup0Only
                    ? $"{baseReason} ({FormatGroup0Context(topology)})"
                    : baseReason,
            };
        }

        if (string.Equals(normalized, "none", StringComparison.OrdinalIgnoreCase))
        {
            return new AffinityResolution
            {
                RequestedSpec = "none",
                Mode = "none",
                Applied = false,
                Mask = null,
                Reason = "disabled by option (none)",
            };
        }

        var hexDigits = normalized.StartsWith("0x", StringComparison.OrdinalIgnoreCase)
            ? normalized[2..]
            : normalized;

        if (string.IsNullOrWhiteSpace(hexDigits)
            || !ulong.TryParse(hexDigits, NumberStyles.HexNumber, CultureInfo.InvariantCulture, out var mask)
            || mask == 0UL)
        {
            throw new ArgumentException($"Invalid affinity mask '{spec}'. Expected 'auto', 'none', or a non-zero hex mask (e.g. 0xFFF).", nameof(spec));
        }

        if (topology.AllMask != 0UL && (mask & topology.AllMask) != mask)
        {
            var scopeLabel = topology.IsGroup0Only ? "active group 0 mask" : "active system mask";
            throw new ArgumentException(
                $"Affinity mask 0x{mask:X} includes logical processors outside {scopeLabel} {topology.AllHexMask}.",
                nameof(spec));
        }

        var explicitReason = topology.IsGroup0Only
            ? $"explicit mask 0x{mask:X} ({BitOperations.PopCount(mask)} logical CPUs; {FormatGroup0Context(topology)})"
            : $"explicit mask 0x{mask:X} ({BitOperations.PopCount(mask)} logical CPUs)";

        return new AffinityResolution
        {
            RequestedSpec = normalized,
            Mode = "explicit",
            Applied = true,
            Mask = mask,
            Reason = explicitReason,
        };
    }

    public static PowerSourceInfo GetPowerSource()
    {
        if (!OperatingSystem.IsWindows())
        {
            return new PowerSourceInfo("n/a", null, "n/a (non-Windows)");
        }

        if (!NativeMethods.GetSystemPowerStatus(out var status))
        {
            return new PowerSourceInfo("unknown", null, "unknown");
        }

        int? pct = status.BatteryLifePercent <= 100 ? status.BatteryLifePercent : null;
        return status.ACLineStatus switch
        {
            1 => new PowerSourceInfo("AC", pct, pct.HasValue ? $"AC ({pct.Value}%)" : "AC"),
            0 => new PowerSourceInfo("Battery", pct, pct.HasValue ? $"Battery ({pct.Value}%)" : "Battery"),
            _ => new PowerSourceInfo("Unknown", pct, "Unknown"),
        };
    }

    public static bool TryApplyCurrentProcessAffinity(ulong mask, out string? error)
    {
        if (mask == 0UL)
        {
            error = "Affinity mask cannot be zero.";
            return false;
        }

        if (!OperatingSystem.IsWindows() && !OperatingSystem.IsLinux())
        {
            error = "Process affinity is not supported on this OS.";
            return false;
        }

        try
        {
            if (mask > nuint.MaxValue)
            {
                error = $"Affinity mask 0x{mask:X} exceeds platform pointer size.";
                return false;
            }

            using var currentProcess = Process.GetCurrentProcess();
            currentProcess.ProcessorAffinity = unchecked((nint)(nuint)mask);
            error = null;
            return true;
        }
        catch (Exception ex) when (ex is Win32Exception or PlatformNotSupportedException or NotSupportedException or InvalidOperationException)
        {
            error = ex.Message;
            return false;
        }
    }

    [SupportedOSPlatform("windows")]
    private static List<CpuCoreInfo> QueryWindowsLogicalProcessorCores()
    {
        const int ErrorInsufficientBuffer = 122;
        const int MaxAttempts = 4;

        var result = new List<CpuCoreInfo>();
        uint len = 0;
        if (!NativeMethods.GetLogicalProcessorInformationEx(RelationProcessorCore, IntPtr.Zero, ref len))
        {
            if (Marshal.GetLastPInvokeError() != ErrorInsufficientBuffer || len == 0)
            {
                return result;
            }
        }

        for (var attempt = 0; attempt < MaxAttempts; attempt++)
        {
            if (len == 0 || len > int.MaxValue)
            {
                return result;
            }

            var buffer = Marshal.AllocHGlobal((int)len);
            try
            {
                if (!NativeMethods.GetLogicalProcessorInformationEx(RelationProcessorCore, buffer, ref len))
                {
                    if (Marshal.GetLastPInvokeError() == ErrorInsufficientBuffer)
                    {
                        continue;
                    }

                    return result;
                }

                var offset = 0;
                var groupAffinitySize = Marshal.SizeOf<GROUP_AFFINITY>();
                while (offset < (int)len)
                {
                    var relationship = Marshal.ReadInt32(buffer, offset);
                    var size = Marshal.ReadInt32(buffer, offset + 4);
                    if (size <= 0)
                    {
                        break;
                    }

                    if (relationship == RelationProcessorCore && offset + 32 <= (int)len)
                    {
                        var flags = Marshal.ReadByte(buffer, offset + 8);
                        var efficiencyClass = Marshal.ReadByte(buffer, offset + 9);
                        var groupCount = (ushort)Marshal.ReadInt16(buffer, offset + 30);
                        var isSmt = (flags & FlagSmt) != 0;
                        var recordEnd = Math.Min(offset + size, (int)len);

                        for (var g = 0; g < groupCount; g++)
                        {
                            var gaOffset = offset + 32 + (g * groupAffinitySize);
                            if (gaOffset + groupAffinitySize > recordEnd)
                            {
                                break;
                            }

                            var gaPtr = IntPtr.Add(buffer, gaOffset);
                            var ga = Marshal.PtrToStructure<GROUP_AFFINITY>(gaPtr);
                            result.Add(new CpuCoreInfo(
                                Group: ga.Group,
                                Mask: ga.Mask.ToUInt64(),
                                EfficiencyClass: efficiencyClass,
                                IsSmt: isSmt));
                        }
                    }

                    offset += size;
                }

                return result;
            }
            finally
            {
                Marshal.FreeHGlobal(buffer);
            }
        }

        return result;
    }

    [SupportedOSPlatform("windows")]
    private static IReadOnlyList<CpuCoreInfo> QueryWindowsCpuSetCores()
    {
        const int ErrorInsufficientBuffer = 122;
        const int MaxAttempts = 4;

        uint len = 0;
        if (!NativeMethods.GetSystemCpuSetInformation(IntPtr.Zero, 0, out len, IntPtr.Zero, 0))
        {
            if (Marshal.GetLastPInvokeError() != ErrorInsufficientBuffer || len == 0)
            {
                return [];
            }
        }

        for (var attempt = 0; attempt < MaxAttempts; attempt++)
        {
            if (len == 0 || len > int.MaxValue)
            {
                return [];
            }

            var records = new List<(ushort Group, byte LogicalProcessorIndex, byte CoreIndex, byte EfficiencyClass)>();
            var buffer = Marshal.AllocHGlobal((int)len);
            try
            {
                if (!NativeMethods.GetSystemCpuSetInformation(buffer, len, out len, IntPtr.Zero, 0))
                {
                    if (Marshal.GetLastPInvokeError() == ErrorInsufficientBuffer)
                    {
                        continue;
                    }

                    return [];
                }

                var offset = 0;
                while (offset < (int)len)
                {
                    var size = Marshal.ReadInt32(buffer, offset);
                    var type = Marshal.ReadInt32(buffer, offset + 4);
                    if (size <= 0)
                    {
                        break;
                    }

                    if (type == CpuSetInformationType)
                    {
                        var group = (ushort)Marshal.ReadInt16(buffer, offset + 12);
                        var lpIndex = Marshal.ReadByte(buffer, offset + 14);
                        var coreIndex = Marshal.ReadByte(buffer, offset + 15);
                        var efficiencyClass = Marshal.ReadByte(buffer, offset + 18);
                        records.Add((group, lpIndex, coreIndex, efficiencyClass));
                    }

                    offset += size;
                }

                return ParseCpuSetRecords(records);
            }
            finally
            {
                Marshal.FreeHGlobal(buffer);
            }
        }

        return [];
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct GROUP_AFFINITY
    {
        public UIntPtr Mask;
        public ushort Group;
        public ushort Reserved0;
        public ushort Reserved1;
        public ushort Reserved2;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SYSTEM_POWER_STATUS
    {
        public byte ACLineStatus;
        public byte BatteryFlag;
        public byte BatteryLifePercent;
        public byte SystemStatusFlag;
        public uint BatteryLifeTime;
        public uint BatteryFullLifeTime;
    }

    private static partial class NativeMethods
    {
        [LibraryImport("kernel32.dll", SetLastError = true)]
        [SupportedOSPlatform("windows")]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static partial bool GetLogicalProcessorInformationEx(
            int relationshipType,
            IntPtr buffer,
            ref uint returnedLength);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [SupportedOSPlatform("windows")]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static partial bool GetSystemCpuSetInformation(
            IntPtr information,
            uint bufferLength,
            out uint returnedLength,
            IntPtr process,
            uint flags);

        [LibraryImport("kernel32.dll", SetLastError = true)]
        [SupportedOSPlatform("windows")]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static partial bool GetSystemPowerStatus(out SYSTEM_POWER_STATUS systemPowerStatus);
    }
}
