using System.Reflection;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison.Foundatio;

/// <summary>
/// Parity and fairness verifier for <c>Aster.Benchmarks.Comparison.Foundatio</c> (tech-design-p10 §2.1, §11; ADR-024).
/// </summary>
public static class FoundatioParity
{
    public static void VerifyAll()
    {
        AssertNoIterationSetup(typeof(FoundatioResolveOnceBenchmarks));
        AssertNoIterationSetup(typeof(FoundatioScopePerRequestBenchmarks));
        AssertRequiredMethodNames(typeof(FoundatioResolveOnceBenchmarks));
        AssertRequiredMethodNames(typeof(FoundatioScopePerRequestBenchmarks));

        var resolveOnce = new FoundatioResolveOnceBenchmarks();
        resolveOnce.Setup();
        try
        {
            VerifyResolveOnceAsync(resolveOnce).GetAwaiter().GetResult();
        }
        finally
        {
            resolveOnce.Cleanup();
        }

        var scopePerRequest = new FoundatioScopePerRequestBenchmarks();
        scopePerRequest.Setup();
        try
        {
            VerifyScopePerRequestAsync(scopePerRequest).GetAwaiter().GetResult();
        }
        finally
        {
            scopePerRequest.Cleanup();
        }
    }

    private static async Task VerifyResolveOnceAsync(FoundatioResolveOnceBenchmarks bench)
    {
        bench.ResetCountersForVerification();

        Require(await bench.Send_NoBehavior_AsterGenerated().ConfigureAwait(false) == 43, "FoundatioResolveOnce Send_NoBehavior_AsterGenerated != 43");
        Require(await bench.Send_NoBehavior_Foundatio().ConfigureAwait(false) == 43, "FoundatioResolveOnce Send_NoBehavior_Foundatio != 43");
        Require(await bench.Send_TwoBehaviors_AsterGenerated().ConfigureAwait(false) == 43, "FoundatioResolveOnce Send_TwoBehaviors_AsterGenerated != 43");
        Require(await bench.Send_TwoBehaviors_Foundatio().ConfigureAwait(false) == 43, "FoundatioResolveOnce Send_TwoBehaviors_Foundatio != 43");
        await bench.Publish_TwoHandlers_AsterGenerated().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_Foundatio().ConfigureAwait(false);

        bench.AssertCountersAfterSinglePass("FoundatioResolveOnceBenchmarks");
    }

    private static async Task VerifyScopePerRequestAsync(FoundatioScopePerRequestBenchmarks bench)
    {
        bench.ResetCountersForVerification();

        Require(await bench.Send_NoBehavior_AsterGenerated().ConfigureAwait(false) == 43, "FoundatioScopePerRequest Send_NoBehavior_AsterGenerated != 43");
        Require(await bench.Send_NoBehavior_Foundatio().ConfigureAwait(false) == 43, "FoundatioScopePerRequest Send_NoBehavior_Foundatio != 43");
        Require(await bench.Send_TwoBehaviors_AsterGenerated().ConfigureAwait(false) == 43, "FoundatioScopePerRequest Send_TwoBehaviors_AsterGenerated != 43");
        Require(await bench.Send_TwoBehaviors_Foundatio().ConfigureAwait(false) == 43, "FoundatioScopePerRequest Send_TwoBehaviors_Foundatio != 43");
        await bench.Publish_TwoHandlers_AsterGenerated().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_Foundatio().ConfigureAwait(false);

        bench.AssertCountersAfterSinglePass("FoundatioScopePerRequestBenchmarks");
    }

    internal static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException($"Foundatio benchmark parity/fairness check failed: {message}");
        }
    }

    private static void AssertNoIterationSetup(Type benchmarkType)
    {
        foreach (var method in benchmarkType.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static))
        {
            Require(
                method.GetCustomAttribute<IterationSetupAttribute>() is null
                && method.GetCustomAttribute<IterationCleanupAttribute>() is null,
                $"{benchmarkType.Name}.{method.Name} must not use [IterationSetup] or [IterationCleanup].");
        }
    }

    private static void AssertRequiredMethodNames(Type benchmarkType)
    {
        var benchmarkMethods = benchmarkType
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetCustomAttribute<BenchmarkAttribute>() is not null)
            .Select(m => m.Name)
            .ToHashSet(StringComparer.Ordinal);

        HashSet<string> expected =
        [
            "Send_NoBehavior_AsterGenerated",
            "Send_NoBehavior_Foundatio",
            "Send_TwoBehaviors_AsterGenerated",
            "Send_TwoBehaviors_Foundatio",
            "Publish_TwoHandlers_AsterGenerated",
            "Publish_TwoHandlers_Foundatio",
        ];

        Require(
            benchmarkMethods.SetEquals(expected),
            $"{benchmarkType.Name} benchmark methods mismatch. Expected: [{string.Join(", ", expected.OrderBy(x => x, StringComparer.Ordinal))}], Actual: [{string.Join(", ", benchmarkMethods.OrderBy(x => x, StringComparer.Ordinal))}]");
    }
}
