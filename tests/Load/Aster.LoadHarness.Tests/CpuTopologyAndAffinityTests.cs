using System.Text.Json;
using Aster.BenchTools;
using Aster.LoadHarness.Reporting;

namespace Aster.LoadHarness.Tests;

public sealed class CpuTopologyAndAffinityTests
{
    [Fact]
    public void ComputeTopology_Hybrid13700H_IdentifiesPCoresAndECores()
    {
        var cores = new List<CpuCoreInfo>();
        // 6 P-cores with HT (2 logical processors each, EfficiencyClass = 1)
        for (var i = 0; i < 6; i++)
        {
            var bit0 = 1UL << (i * 2);
            var bit1 = 1UL << (i * 2 + 1);
            cores.Add(new CpuCoreInfo(Group: 0, Mask: bit0 | bit1, EfficiencyClass: 1, IsSmt: true));
        }

        // 8 E-cores without HT (1 logical processor each, EfficiencyClass = 0)
        for (var i = 0; i < 8; i++)
        {
            var bit = 1UL << (12 + i);
            cores.Add(new CpuCoreInfo(Group: 0, Mask: bit, EfficiencyClass: 0, IsSmt: false));
        }

        var topo = CpuTopologyDetector.ComputeTopology(cores);

        Assert.True(topo.IsHybrid);
        Assert.Equal(0xFFFUL, topo.PCoreMask);
        Assert.Equal(0xFF000UL, topo.ECoreMask);
        Assert.Equal(0xFFFFFUL, topo.AllMask);
        Assert.Equal("0xFFF", topo.PCoreHexMask);
        Assert.Equal("0xFF000", topo.ECoreHexMask);
        Assert.Equal(6, topo.PCorePhysicalCount);
        Assert.Equal(8, topo.ECorePhysicalCount);
        Assert.Equal(12, topo.PCoreLogicalCount);
        Assert.Equal(8, topo.ECoreLogicalCount);
        Assert.Equal(20, topo.TotalLogicalCount);
        Assert.Equal(1, topo.MaxEfficiencyClass);
        Assert.Equal(0, topo.MinEfficiencyClass);
    }

    [Fact]
    public void ComputeTopology_HomogeneousCpu_IsNotHybrid()
    {
        var cores = new[]
        {
            new CpuCoreInfo(Group: 0, Mask: 0b0011UL, EfficiencyClass: 0, IsSmt: true),
            new CpuCoreInfo(Group: 0, Mask: 0b1100UL, EfficiencyClass: 0, IsSmt: true),
        };

        var topo = CpuTopologyDetector.ComputeTopology(cores);

        Assert.False(topo.IsHybrid);
        Assert.Equal(0b1111UL, topo.PCoreMask);
        Assert.Equal(0UL, topo.ECoreMask);
        Assert.Equal(0b1111UL, topo.AllMask);
        Assert.Equal(2, topo.PCorePhysicalCount);
        Assert.Equal(0, topo.ECorePhysicalCount);
        Assert.Equal(4, topo.PCoreLogicalCount);
        Assert.Equal(0, topo.ECoreLogicalCount);
    }

    [Fact]
    public void ComputeTopology_IgnoresSecondaryProcessorGroups()
    {
        var cores = new[]
        {
            new CpuCoreInfo(Group: 0, Mask: 0x3UL, EfficiencyClass: 1, IsSmt: true),
            new CpuCoreInfo(Group: 0, Mask: 0x4UL, EfficiencyClass: 0, IsSmt: false),
            new CpuCoreInfo(Group: 1, Mask: 0xFFUL, EfficiencyClass: 1, IsSmt: true),
        };

        var topo = CpuTopologyDetector.ComputeTopology(cores);

        Assert.True(topo.IsHybrid);
        Assert.Equal(0x3UL, topo.PCoreMask);
        Assert.Equal(0x4UL, topo.ECoreMask);
        Assert.Equal(0x7UL, topo.AllMask);
        Assert.Equal(2, topo.GroupCount);
        Assert.Equal(11, topo.SystemLogicalCount);
        Assert.True(topo.IsGroup0Only);
    }

    [Fact]
    public void ComputeTopology_MoreThan64LogicalProcessorsAcrossGroups_MarksGroup0Only()
    {
        var cores = new List<CpuCoreInfo>();
        for (var i = 0; i < 32; i++)
        {
            cores.Add(new CpuCoreInfo(Group: 0, Mask: 0b11UL << (i * 2), EfficiencyClass: 0, IsSmt: true));
        }

        for (var i = 0; i < 16; i++)
        {
            cores.Add(new CpuCoreInfo(Group: 1, Mask: 0b11UL << (i * 2), EfficiencyClass: 0, IsSmt: true));
        }

        var topo = CpuTopologyDetector.ComputeTopology(cores);

        Assert.Equal(2, topo.GroupCount);
        Assert.Equal(64, topo.TotalLogicalCount);
        Assert.Equal(96, topo.SystemLogicalCount);
        Assert.True(topo.IsGroup0Only);
        Assert.Equal(ulong.MaxValue, topo.AllMask);
    }

    [Fact]
    public void ParseCpuSetRecords_MultiGroupOver64LogicalProcessors_SeparatesGroupsAndTracksSmt()
    {
        var records = new List<(ushort Group, byte LogicalProcessorIndex, byte CoreIndex, byte EfficiencyClass)>();
        // Group 0: 32 SMT cores = 64 LPs (overlapping CoreIndex 0..31)
        for (byte core = 0; core < 32; core++)
        {
            records.Add((0, (byte)(core * 2), core, 0));
            records.Add((0, (byte)(core * 2 + 1), core, 0));
        }

        // Group 1: 16 SMT cores = 32 LPs (overlapping CoreIndex 0..15 with Group 0)
        for (byte core = 0; core < 16; core++)
        {
            records.Add((1, (byte)(core * 2), core, 0));
            records.Add((1, (byte)(core * 2 + 1), core, 0));
        }

        // Duplicate LP entry on single-threaded Group 1 core 16 + invalid LP >= 64 should be ignored/deduplicated
        records.Add((1, 32, 16, 0));
        records.Add((1, 32, 16, 0));
        records.Add((1, 64, 17, 0));

        var cores = CpuTopologyDetector.ParseCpuSetRecords(records);

        Assert.Equal(49, cores.Count);
        var singleLpCore = Assert.Single(cores, c => c.Group == 1 && c.Mask == (1UL << 32));
        Assert.False(singleLpCore.IsSmt);

        var topo = CpuTopologyDetector.ComputeTopology(cores);
        Assert.Equal(2, topo.GroupCount);
        Assert.Equal(64, topo.TotalLogicalCount);
        Assert.Equal(97, topo.SystemLogicalCount);
        Assert.True(topo.IsGroup0Only);
        Assert.Equal(ulong.MaxValue, topo.AllMask);
    }

    [Fact]
    public void ComputeTopology_SecondaryGroupOnly_ReportsGroup0OnlyAndSystemLogicalCount()
    {
        var cores = new[]
        {
            new CpuCoreInfo(Group: 1, Mask: 0xFFUL, EfficiencyClass: 0, IsSmt: false),
        };

        var topo = CpuTopologyDetector.ComputeTopology(cores);

        Assert.Equal(0UL, topo.AllMask);
        Assert.Equal(0, topo.TotalLogicalCount);
        Assert.Equal(8, topo.SystemLogicalCount);
        Assert.True(topo.GroupCount >= 2);
        Assert.True(topo.IsGroup0Only);
    }

    [Fact]
    public void ComputeTopology_MultiGroupHybridSplitAcrossGroups_DetectsHybrid()
    {
        var cores = new List<CpuCoreInfo>();
        for (var i = 0; i < 32; i++)
        {
            cores.Add(new CpuCoreInfo(Group: 0, Mask: 0b11UL << (i * 2), EfficiencyClass: 1, IsSmt: true));
        }

        for (var i = 0; i < 32; i++)
        {
            cores.Add(new CpuCoreInfo(Group: 1, Mask: 1UL << i, EfficiencyClass: 0, IsSmt: false));
        }

        var topo = CpuTopologyDetector.ComputeTopology(cores);

        Assert.True(topo.IsHybrid);
        Assert.Equal(ulong.MaxValue, topo.PCoreMask);
        Assert.Equal(0UL, topo.ECoreMask);
        Assert.Equal(64, topo.PCoreLogicalCount);
        Assert.Equal(0, topo.ECoreLogicalCount);
        Assert.Equal(64, topo.TotalLogicalCount);
        Assert.Equal(96, topo.SystemLogicalCount);
        Assert.Equal(2, topo.GroupCount);
        Assert.True(topo.IsGroup0Only);
    }

    [Fact]
    public void ParseCpuSetRecords_GroupsByCoreIndexAndEfficiencyClass()
    {
        var records = new List<(ushort Group, byte LogicalProcessorIndex, byte CoreIndex, byte EfficiencyClass)>
        {
            (0, 0, 0, 1),
            (0, 1, 0, 1),
            (0, 2, 2, 1),
            (0, 3, 2, 1),
            (0, 4, 4, 0),
            (0, 5, 5, 0),
        };

        var cores = CpuTopologyDetector.ParseCpuSetRecords(records);
        var topo = CpuTopologyDetector.ComputeTopology(cores);

        Assert.True(topo.IsHybrid);
        Assert.Equal(0b001111UL, topo.PCoreMask);
        Assert.Equal(0b110000UL, topo.ECoreMask);
        Assert.Equal(2, topo.PCorePhysicalCount);
        Assert.Equal(2, topo.ECorePhysicalCount);
    }

    [Fact]
    public void ResolveAffinity_HandlesAutoNoneAndHexMasks()
    {
        var hybrid = new CpuTopologyInfo
        {
            IsHybrid = true,
            PCoreMask = 0xFFFUL,
            ECoreMask = 0xFF000UL,
            AllMask = 0xFFFFFUL,
            PCorePhysicalCount = 6,
            ECorePhysicalCount = 8,
            PCoreLogicalCount = 12,
            ECoreLogicalCount = 8,
            TotalLogicalCount = 20,
            MaxEfficiencyClass = 1,
            MinEfficiencyClass = 0,
        };

        var nonHybrid = new CpuTopologyInfo
        {
            IsHybrid = false,
            PCoreMask = 0xFFUL,
            ECoreMask = 0UL,
            AllMask = 0xFFUL,
            PCorePhysicalCount = 4,
            ECorePhysicalCount = 0,
            PCoreLogicalCount = 8,
            ECoreLogicalCount = 0,
            TotalLogicalCount = 8,
            MaxEfficiencyClass = 0,
            MinEfficiencyClass = 0,
        };

        var autoHybrid = CpuTopologyDetector.ResolveAffinity("auto", hybrid);
        Assert.True(autoHybrid.Applied);
        Assert.Equal("auto", autoHybrid.Mode);
        Assert.Equal(0xFFFUL, autoHybrid.Mask);
        Assert.Equal("0xFFF", autoHybrid.HexMask);
        Assert.Equal(4095, autoHybrid.BdnAffinityArg);

        var autoNonHybrid = CpuTopologyDetector.ResolveAffinity("auto", nonHybrid);
        Assert.False(autoNonHybrid.Applied);
        Assert.Equal("auto", autoNonHybrid.Mode);
        Assert.Null(autoNonHybrid.Mask);
        Assert.Null(autoNonHybrid.BdnAffinityArg);

        var noneRes = CpuTopologyDetector.ResolveAffinity("none", hybrid);
        Assert.False(noneRes.Applied);
        Assert.Equal("none", noneRes.Mode);
        Assert.Null(noneRes.Mask);

        var explicitPrefixed = CpuTopologyDetector.ResolveAffinity("0x00ff", hybrid);
        Assert.True(explicitPrefixed.Applied);
        Assert.Equal("explicit", explicitPrefixed.Mode);
        Assert.Equal(0xFFUL, explicitPrefixed.Mask);
        Assert.Equal(255, explicitPrefixed.BdnAffinityArg);

        var explicitPlain = CpuTopologyDetector.ResolveAffinity("fff", hybrid);
        Assert.True(explicitPlain.Applied);
        Assert.Equal(0xFFFUL, explicitPlain.Mask);

        Assert.Throws<ArgumentException>(() => CpuTopologyDetector.ResolveAffinity("0", hybrid));
        Assert.Throws<ArgumentException>(() => CpuTopologyDetector.ResolveAffinity("xyz", hybrid));
        Assert.Throws<ArgumentException>(() => CpuTopologyDetector.ResolveAffinity("0x1000000", hybrid));
    }

    [Fact]
    public void ResolveAffinity_BdnAffinityArgIsNullAboveInt32Max()
    {
        var largeHybrid = new CpuTopologyInfo
        {
            IsHybrid = true,
            PCoreMask = 0x1_0000_0000UL,
            ECoreMask = 0x1UL,
            AllMask = 0x1_0000_0001UL,
            PCorePhysicalCount = 1,
            ECorePhysicalCount = 1,
            PCoreLogicalCount = 1,
            ECoreLogicalCount = 1,
            TotalLogicalCount = 2,
            MaxEfficiencyClass = 1,
            MinEfficiencyClass = 0,
        };

        var res = CpuTopologyDetector.ResolveAffinity("auto", largeHybrid);
        Assert.True(res.Applied);
        Assert.Equal(0x1_0000_0000UL, res.Mask);
        Assert.Null(res.BdnAffinityArg);
    }

    [Fact]
    public void ResolveAffinity_IsGroup0Only_IncludesGroup0OnlyContextInReason()
    {
        var nonHybrid96 = new CpuTopologyInfo
        {
            IsHybrid = false,
            PCoreMask = ulong.MaxValue,
            ECoreMask = 0UL,
            AllMask = ulong.MaxValue,
            PCorePhysicalCount = 32,
            ECorePhysicalCount = 0,
            PCoreLogicalCount = 64,
            ECoreLogicalCount = 0,
            TotalLogicalCount = 64,
            GroupCount = 2,
            SystemLogicalCount = 96,
        };

        var autoNonHybrid = CpuTopologyDetector.ResolveAffinity("auto", nonHybrid96);
        Assert.False(autoNonHybrid.Applied);
        Assert.Null(autoNonHybrid.Mask);
        Assert.Contains("group 0 only", autoNonHybrid.Reason, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("64/96", autoNonHybrid.Reason, StringComparison.Ordinal);
        Assert.Contains("2 groups", autoNonHybrid.Reason, StringComparison.Ordinal);

        var hybrid96 = new CpuTopologyInfo
        {
            IsHybrid = true,
            PCoreMask = 0xFFFF_FFFFUL,
            ECoreMask = 0xFFFF_FFFF_0000_0000UL,
            AllMask = ulong.MaxValue,
            PCorePhysicalCount = 16,
            ECorePhysicalCount = 32,
            PCoreLogicalCount = 32,
            ECoreLogicalCount = 32,
            TotalLogicalCount = 64,
            GroupCount = 2,
            SystemLogicalCount = 96,
            MaxEfficiencyClass = 1,
            MinEfficiencyClass = 0,
        };

        var autoHybrid = CpuTopologyDetector.ResolveAffinity("auto", hybrid96);
        Assert.True(autoHybrid.Applied);
        Assert.Equal(0xFFFF_FFFFUL, autoHybrid.Mask);
        Assert.Contains("group 0 only", autoHybrid.Reason, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("64/96", autoHybrid.Reason, StringComparison.Ordinal);
        Assert.Contains("2 groups", autoHybrid.Reason, StringComparison.Ordinal);

        var hybridEmptyGroup0PCores = hybrid96 with
        {
            PCoreMask = 0UL,
            ECoreMask = ulong.MaxValue,
            PCorePhysicalCount = 0,
            ECorePhysicalCount = 64,
            PCoreLogicalCount = 0,
            ECoreLogicalCount = 64,
        };

        var autoEmptyPCores = CpuTopologyDetector.ResolveAffinity("auto", hybridEmptyGroup0PCores);
        Assert.False(autoEmptyPCores.Applied);
        Assert.Null(autoEmptyPCores.Mask);
        Assert.Contains("group 0 only", autoEmptyPCores.Reason, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("64/96", autoEmptyPCores.Reason, StringComparison.Ordinal);

        var explicitFullGroup0 = CpuTopologyDetector.ResolveAffinity("0xFFFFFFFFFFFFFFFF", nonHybrid96);
        Assert.True(explicitFullGroup0.Applied);
        Assert.Equal("explicit", explicitFullGroup0.Mode);
        Assert.Equal(ulong.MaxValue, explicitFullGroup0.Mask);
        Assert.Null(explicitFullGroup0.BdnAffinityArg);
        Assert.Contains("group 0 only", explicitFullGroup0.Reason, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("64/96", explicitFullGroup0.Reason, StringComparison.Ordinal);

        var multiGroup48Plus48 = new CpuTopologyInfo
        {
            IsHybrid = false,
            PCoreMask = 0xFFFF_FFFF_FFFFUL,
            ECoreMask = 0UL,
            AllMask = 0xFFFF_FFFF_FFFFUL,
            PCorePhysicalCount = 24,
            PCoreLogicalCount = 48,
            TotalLogicalCount = 48,
            GroupCount = 2,
            SystemLogicalCount = 96,
        };
        var ex = Assert.Throws<ArgumentException>(() => CpuTopologyDetector.ResolveAffinity("0x1000000000000", multiGroup48Plus48));
        Assert.Contains("group 0", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void TryApplyCurrentProcessAffinity_Full64BitMask_DoesNotRejectBit63AsExceedingPointerSize()
    {
        if (!Environment.Is64BitProcess || (!OperatingSystem.IsWindows() && !OperatingSystem.IsLinux()))
        {
            return;
        }

        _ = CpuTopologyDetector.TryApplyCurrentProcessAffinity(ulong.MaxValue, out var error);
        if (error is not null)
        {
            Assert.DoesNotContain("exceeds platform pointer size", error, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void BuildCpuInfoFallback_MoreThan64LogicalProcessors_CapsMaskAtGroup0AndMarksGroup0Only()
    {
        var single = CpuTopologyDetector.BuildCpuInfoFallback(0);
        Assert.Equal(1, single.TotalLogicalCount);
        Assert.Equal(1, single.SystemLogicalCount);
        Assert.Equal(1, single.GroupCount);
        Assert.Equal(1UL, single.AllMask);
        Assert.False(single.IsGroup0Only);

        var exact64 = CpuTopologyDetector.BuildCpuInfoFallback(64);
        Assert.Equal(64, exact64.TotalLogicalCount);
        Assert.Equal(64, exact64.SystemLogicalCount);
        Assert.Equal(1, exact64.GroupCount);
        Assert.Equal(ulong.MaxValue, exact64.AllMask);
        Assert.False(exact64.IsGroup0Only);

        var lps96 = CpuTopologyDetector.BuildCpuInfoFallback(96);
        Assert.Equal(64, lps96.TotalLogicalCount);
        Assert.Equal(96, lps96.SystemLogicalCount);
        Assert.Equal(2, lps96.GroupCount);
        Assert.Equal(ulong.MaxValue, lps96.AllMask);
        Assert.Equal(ulong.MaxValue, lps96.PCoreMask);
        Assert.False(lps96.IsHybrid);
        Assert.True(lps96.IsGroup0Only);

        var lps129 = CpuTopologyDetector.BuildCpuInfoFallback(129);
        Assert.Equal(64, lps129.TotalLogicalCount);
        Assert.Equal(129, lps129.SystemLogicalCount);
        Assert.Equal(3, lps129.GroupCount);
        Assert.True(lps129.IsGroup0Only);

        var maxVal = CpuTopologyDetector.BuildCpuInfoFallback(int.MaxValue);
        Assert.True(maxVal.GroupCount > 1);
        Assert.True(maxVal.IsGroup0Only);
    }

    [Fact]
    public void BuildShuffledSchedule_IsDeterministicPerSeed_AndCoversAllRunPairs()
    {
        var classes = new[] { "ClassA", "ClassB", "ClassC" };
        var s1 = BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat: 3, seed: 20261203);
        var s2 = BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat: 3, seed: 20261203);
        var otherSeed = BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat: 3, seed: 20261204);
        var zeroSeed = BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat: 3, seed: 0);
        var negativeSeed = BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat: 3, seed: -42);

        Assert.Equal(9, s1.Count);
        Assert.Equal(s1, s2);
        Assert.NotEqual(s1, otherSeed);
        Assert.Equal(zeroSeed, BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat: 3, seed: 0));
        Assert.Equal(negativeSeed, BenchmarkRepeatCoordinator.BuildShuffledSchedule(classes, repeat: 3, seed: -42));

        // Golden SplitMix64 Fisher-Yates order for seed 20261203 (ensures PRNG is runtime-independent).
        BenchmarkScheduledRun[] expected =
        [
            new(1, "ClassC"),
            new(1, "ClassA"),
            new(1, "ClassB"),
            new(3, "ClassA"),
            new(2, "ClassB"),
            new(3, "ClassB"),
            new(3, "ClassC"),
            new(2, "ClassC"),
            new(2, "ClassA"),
        ];
        Assert.Equal(expected, s1);

        foreach (var cls in classes)
        {
            var indices = s1.Where(r => r.ClassName == cls).Select(r => r.RunIndex).OrderBy(x => x).ToArray();
            Assert.Equal([1, 2, 3], indices);
        }
    }

    [Fact]
    public void AggregatePoints_ComputesMedianMinMax_AndWarnsOnlyWhenBaselineStjDirectExceedsThreshold()
    {
        var points = new List<(string FullName, string ClassName, string MethodName, BenchmarkRunPoint Point)>
        {
            ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", new(1, "A4", 237.0, 2.0, 236.0, 192.0)),
            ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", new(2, "A4", 250.0, 3.0, 249.0, 192.0)),
            ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", new(3, "A4", 373.0, 5.0, 370.0, 192.0)),
            ("A4.Serialize_Small_Reflection", "A4", "Serialize_Small_Reflection", new(1, "A4", 400.0, 4.0, 399.0, 240.0)),
            ("A4.Serialize_Small_Reflection", "A4", "Serialize_Small_Reflection", new(2, "A4", 600.0, 4.0, 599.0, 240.0)),
            ("A4.Serialize_Small_Reflection", "A4", "Serialize_Small_Reflection", new(3, "A4", 420.0, 4.0, 419.0, 240.0)),
        };

        var summary = BenchmarkRepeatCoordinator.AggregatePoints(points, driftThresholdRatio: 0.20);

        var stj = Assert.Single(summary.Rows, r => r.MethodName == "Baseline_StjDirect");
        Assert.Equal(3, stj.RunCount);
        Assert.Equal(250.0, stj.MedianMeanNs, precision: 3);
        Assert.Equal(237.0, stj.MinMeanNs, precision: 3);
        Assert.Equal(373.0, stj.MaxMeanNs, precision: 3);
        Assert.True(stj.SpreadPercent > 50.0);

        var refl = Assert.Single(summary.Rows, r => r.MethodName == "Serialize_Small_Reflection");
        Assert.Equal(420.0, refl.MedianMeanNs, precision: 3);

        var warning = Assert.Single(summary.Warnings);
        Assert.Contains("Baseline_StjDirect", warning, StringComparison.Ordinal);
        Assert.Contains("20.0%", warning, StringComparison.Ordinal);
    }

    [Fact]
    public void AggregatePoints_DoesNotWarn_WhenBaselineStjDirectWithin20Percent()
    {
        var points = new List<(string FullName, string ClassName, string MethodName, BenchmarkRunPoint Point)>
        {
            ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", new(1, "A4", 240.0, 2.0, 240.0, 192.0)),
            ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", new(2, "A4", 252.0, 2.0, 252.0, 192.0)),
            ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", new(3, "A4", 264.0, 2.0, 264.0, 192.0)),
        };

        var summary = BenchmarkRepeatCoordinator.AggregatePoints(points, driftThresholdRatio: 0.20);

        Assert.Empty(summary.Warnings);
        var row = Assert.Single(summary.Rows);
        Assert.Equal(10.0, row.SpreadPercent, precision: 2);
    }

    [Fact]
    public void AggregatePoints_MatchesParameterizedBaselineStjDirect_ByBaseMethodName()
    {
        var points = new List<(string FullName, string ClassName, string MethodName, BenchmarkRunPoint Point)>
        {
            ("A4.Baseline_StjDirect(Size: Small)", "A4", "Baseline_StjDirect [Size: Small]", new(1, "A4", 200.0, 2.0, 200.0, 192.0)),
            ("A4.Baseline_StjDirect(Size: Small)", "A4", "Baseline_StjDirect [Size: Small]", new(2, "A4", 260.0, 2.0, 260.0, 192.0)),
            ("A4.Baseline_StjDirect_Variant", "A4", "Baseline_StjDirect_Variant [Size: Small]", new(1, "A4", 100.0, 1.0, 100.0, 64.0)),
            ("A4.Baseline_StjDirect_Variant", "A4", "Baseline_StjDirect_Variant [Size: Small]", new(2, "A4", 200.0, 1.0, 200.0, 64.0)),
        };

        var summary = BenchmarkRepeatCoordinator.AggregatePoints(points, driftThresholdRatio: 0.20);

        var warning = Assert.Single(summary.Warnings);
        Assert.Contains("Baseline_StjDirect", warning, StringComparison.Ordinal);
        Assert.DoesNotContain("Baseline_StjDirect_Variant", warning, StringComparison.Ordinal);
    }

    [Fact]
    public void InferRunIndexFromPath_OnlyInspectsSegmentsUnderRunsDirectory_WithNumericSha()
    {
        Assert.Null(BenchmarkRepeatCoordinator.InferRunIndexFromPath(@"D:\repo\artifacts\bench\run-1234567\A4-report-full.json"));
        Assert.Null(BenchmarkRepeatCoordinator.InferRunIndexFromPath(@"D:\repo\artifacts\bench\run-1234567\run-999-foo\A4-report-full.json"));
        Assert.Equal(2, BenchmarkRepeatCoordinator.InferRunIndexFromPath(@"D:\repo\artifacts\bench\run-1234567\runs\run-02-A4AsterSerializerBenchmarks\A4-report-full.json"));
        Assert.Equal(3, BenchmarkRepeatCoordinator.InferRunIndexFromPath(@"/runs/bench/run-9876543/runs/run-03-A4/results/A4-report-full.json"));
    }

    [Fact]
    public void AggregateReports_IgnoresNumericShaInParentDirectory_AndReadsRunsSubdirectory()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-bdn-numsha-{Guid.NewGuid():N}");
        var numericLabelDir = Path.Combine(tempDir, "run-1234567");
        var run1Dir = Path.Combine(numericLabelDir, "runs", "run-01-A4");
        var run2Dir = Path.Combine(numericLabelDir, "runs", "run-02-A4");
        Directory.CreateDirectory(run1Dir);
        Directory.CreateDirectory(run2Dir);
        try
        {
            var run1 = Path.Combine(run1Dir, "A4-report-full.json");
            var run2 = Path.Combine(run2Dir, "A4-report-full.json");
            File.WriteAllText(run1, CreateSampleBdnJson("Baseline_StjDirect", mean: 200.0, margin: 2.0, median: 199.0, alloc: 192.0));
            File.WriteAllText(run2, CreateSampleBdnJson("Baseline_StjDirect", mean: 260.0, margin: 4.0, median: 259.0, alloc: 192.0));

            var summary = BenchmarkRepeatCoordinator.AggregateReports([run1, run2], driftThresholdRatio: 0.20);

            var row = Assert.Single(summary.Rows);
            Assert.Equal([1, 2], row.Runs.Select(r => r.RunIndex).ToArray());
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public void AggregateReports_HandlesDryJobEmptyStringMargin()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-bdn-dry-{Guid.NewGuid():N}");
        var run1Dir = Path.Combine(tempDir, "runs", "run-01-A4");
        var run2Dir = Path.Combine(tempDir, "runs", "run-02-A4");
        Directory.CreateDirectory(run1Dir);
        Directory.CreateDirectory(run2Dir);
        try
        {
            var dryJson1 = CreateSampleBdnJson("Baseline_StjDirect", mean: 489700.0, margin: 0.0, median: 489700.0, alloc: 8832.0)
                .Replace("\"Margin\": 0", "\"Margin\": \"\"", StringComparison.Ordinal);
            var dryJson2 = CreateSampleBdnJson("Baseline_StjDirect", mean: 500000.0, margin: 0.0, median: 500000.0, alloc: 8832.0)
                .Replace("\"Margin\": 0", "\"Margin\": \"\"", StringComparison.Ordinal);
            var run1 = Path.Combine(run1Dir, "A4-report-full.json");
            var run2 = Path.Combine(run2Dir, "A4-report-full.json");
            File.WriteAllText(run1, dryJson1);
            File.WriteAllText(run2, dryJson2);

            var summary = BenchmarkRepeatCoordinator.AggregateReports([run1, run2], driftThresholdRatio: 0.20);

            var row = Assert.Single(summary.Rows);
            Assert.Equal(2, row.RunCount);
            Assert.Equal(0.0, row.MedianErrorNs, precision: 3);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public void AggregateReports_ParsesBdnFullJsonFiles()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-bdn-agg-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var run1 = Path.Combine(tempDir, "run-1-A4-report-full.json");
            var run2 = Path.Combine(tempDir, "run-2-A4-report-full.json");
            File.WriteAllText(run1, CreateSampleBdnJson("Baseline_StjDirect", mean: 200.0, margin: 2.0, median: 199.0, alloc: 192.0));
            File.WriteAllText(run2, CreateSampleBdnJson("Baseline_StjDirect", mean: 260.0, margin: 4.0, median: 259.0, alloc: 192.0));

            var summary = BenchmarkRepeatCoordinator.AggregateReports([run1, run2], driftThresholdRatio: 0.20);

            var row = Assert.Single(summary.Rows);
            Assert.Equal(2, row.RunCount);
            Assert.Equal(230.0, row.MedianMeanNs, precision: 3);
            Assert.Equal(200.0, row.MinMeanNs, precision: 3);
            Assert.Equal(260.0, row.MaxMeanNs, precision: 3);
            Assert.Equal(30.0, row.SpreadPercent, precision: 2);
            Assert.Single(summary.Warnings);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task LoadHarness_AffinityCliParsing_ValidatesAndDefaultsToAuto()
    {
        var validDefault = ParseResult.Parse(["--scenario", "rabbitmq.publish"]);
        Assert.Equal(ParseOutcome.Ok, validDefault.Outcome);
        Assert.Equal("auto", validDefault.Options!.Affinity);

        var validHex = ParseResult.Parse(["--scenario", "rabbitmq.publish", "--affinity", "0xFFF"]);
        Assert.Equal(ParseOutcome.Ok, validHex.Outcome);
        Assert.Equal("0xFFF", validHex.Options!.Affinity);

        var validNone = ParseResult.Parse(["--scenario", "rabbitmq.publish", "--affinity", "none"]);
        Assert.Equal(ParseOutcome.Ok, validNone.Outcome);
        Assert.Equal("none", validNone.Options!.Affinity);

        foreach (var bad in new[] { "invalid", "0", "0x0" })
        {
            using var output = new StringWriter();
            using var error = new StringWriter();
            var exitCode = await Program.RunAsync(["--scenario", "rabbitmq.publish", "--affinity", bad], output, error);
            Assert.Equal(2, exitCode);
        }
    }

    [Fact]
    public void LoadReport_IncludesAffinityHybridAndPowerMetadata()
    {
        var env = new LoadEnvironmentSnapshot
        {
            CommitSha = "99abc65",
            OsDescription = "Microsoft Windows 11",
            Architecture = "X64",
            RuntimeDescription = ".NET 10.0.0",
            LogicalCpuCount = 20,
            CpuModel = "13th Gen Intel Core i7-13700H",
            TotalRam = "32.0 GiB",
            DockerVersion = "28.0.1",
            Wsl2Kernel = "5.15.167.4",
            IsHybridCpu = true,
            Affinity = "auto -> 0xFFF (12 P-core logical CPUs)",
            PowerSource = "AC (100%)",
            PowerPlan = "High performance",
        };

        var options = new LoadOptions
        {
            Scenario = "rabbitmq.publish",
            Messages = 100,
            Warmup = 10,
            Repeat = 1,
            Affinity = "auto",
        };

        var run = new LoadRunResult
        {
            Scenario = "rabbitmq.publish",
            RunIndex = 1,
            Passed = true,
            ExpectedMessages = 100,
            UniqueReceivedMessages = 100,
            ElapsedSeconds = 1.0,
            MessagesPerSecond = 100.0,
        };

        var summary = LoadReportSummary.AggregateScenario("rabbitmq.publish", [run]);
        var md = LoadReportSummary.FormatConsolidatedMarkdown(env, options, [summary], [run], "repro");

        Assert.Contains("Hybrid CPU:", md, StringComparison.Ordinal);
        Assert.Contains("auto -> 0xFFF", md, StringComparison.Ordinal);
        Assert.Contains("AC (100%)", md, StringComparison.Ordinal);
        Assert.Contains("High performance", md, StringComparison.Ordinal);
        Assert.Contains("affinity=auto", md, StringComparison.Ordinal);
        Assert.Contains("ThreadPool", md, StringComparison.Ordinal);

        var singleMd = LoadReporter.BuildSummaryMarkdown("99abc65", options, [run], "repro");
        Assert.Contains("ThreadPool", singleMd, StringComparison.Ordinal);
        Assert.Contains("Environment.ProcessorCount", singleMd, StringComparison.Ordinal);

        var json = LoadReportSummary.FormatJsonReport(env, options, [summary], [run]);
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.GetProperty("environment").GetProperty("isHybridCpu").GetBoolean());
        Assert.Equal("auto -> 0xFFF (12 P-core logical CPUs)", doc.RootElement.GetProperty("environment").GetProperty("affinity").GetString());
        Assert.Equal("AC (100%)", doc.RootElement.GetProperty("environment").GetProperty("powerSource").GetString());
    }

    private static string CreateSampleBdnJson(string method, double mean, double margin, double median, double alloc)
    {
        return $$"""
        {
          "Title": "Aster.Benchmarks.Messaging.A4AsterSerializerBenchmarks",
          "Benchmarks": [
            {
              "DisplayInfo": "A4AsterSerializerBenchmarks.{{method}}: ShortRun",
              "Namespace": "Aster.Benchmarks.Messaging",
              "Type": "A4AsterSerializerBenchmarks",
              "Method": "{{method}}",
              "MethodTitle": "{{method}}",
              "Parameters": "",
              "FullName": "Aster.Benchmarks.Messaging.A4AsterSerializerBenchmarks.{{method}}",
              "Statistics": {
                "Mean": {{mean.ToString(System.Globalization.CultureInfo.InvariantCulture)}},
                "Median": {{median.ToString(System.Globalization.CultureInfo.InvariantCulture)}},
                "ConfidenceInterval": {
                  "Margin": {{margin.ToString(System.Globalization.CultureInfo.InvariantCulture)}}
                }
              },
              "Memory": {
                "BytesAllocatedPerOperation": {{alloc.ToString(System.Globalization.CultureInfo.InvariantCulture)}}
              }
            }
          ]
        }
        """;
    }
}
