using System.Reflection;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Frameworks;

/// <summary>
/// Parity and fairness verifier for <c>Aster.Benchmarks.Frameworks</c> (tech-design-p10 §2.1, §11; ADR-024).
/// </summary>
internal static class FrameworkParity
{
    public static void VerifyAll()
    {
        AssertNoIterationSetup(typeof(FrameworkReferenceBenchmarks));
        AssertRequiredMethodNames(typeof(FrameworkReferenceBenchmarks));

        var bench = new FrameworkReferenceBenchmarks();
        bench.Setup();
        try
        {
            VerifyAsync(bench).GetAwaiter().GetResult();
        }
        finally
        {
            bench.Cleanup();
        }
    }

    private static async Task VerifyAsync(FrameworkReferenceBenchmarks bench)
    {
        bench.ResetCountersForVerification();

        Require(await bench.ResolveOnce_Send_NoBehavior_AsterGenerated().ConfigureAwait(false) == 43, "ResolveOnce_Send_NoBehavior_AsterGenerated != 43");
        Require(await bench.ResolveOnce_Send_NoBehavior_Wolverine().ConfigureAwait(false) == 43, "ResolveOnce_Send_NoBehavior_Wolverine != 43");
        Require(await bench.ResolveOnce_Send_TwoBehaviors_AsterGenerated().ConfigureAwait(false) == 43, "ResolveOnce_Send_TwoBehaviors_AsterGenerated != 43");
        Require(await bench.ResolveOnce_Send_TwoBehaviors_Wolverine().ConfigureAwait(false) == 43, "ResolveOnce_Send_TwoBehaviors_Wolverine != 43");
        await bench.ResolveOnce_Publish_TwoHandlers_AsterGenerated().ConfigureAwait(false);
        await bench.ResolveOnce_Publish_TwoHandlers_Wolverine().ConfigureAwait(false);

        Require(await bench.ScopePerRequest_Send_NoBehavior_AsterGenerated().ConfigureAwait(false) == 43, "ScopePerRequest_Send_NoBehavior_AsterGenerated != 43");
        Require(await bench.ScopePerRequest_Send_NoBehavior_Wolverine().ConfigureAwait(false) == 43, "ScopePerRequest_Send_NoBehavior_Wolverine != 43");
        Require(await bench.ScopePerRequest_Send_TwoBehaviors_AsterGenerated().ConfigureAwait(false) == 43, "ScopePerRequest_Send_TwoBehaviors_AsterGenerated != 43");
        Require(await bench.ScopePerRequest_Send_TwoBehaviors_Wolverine().ConfigureAwait(false) == 43, "ScopePerRequest_Send_TwoBehaviors_Wolverine != 43");
        await bench.ScopePerRequest_Publish_TwoHandlers_AsterGenerated().ConfigureAwait(false);
        await bench.ScopePerRequest_Publish_TwoHandlers_Wolverine().ConfigureAwait(false);

        bench.AssertCountersAfterVerificationPasses();
    }

    internal static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException($"Framework benchmark parity/fairness check failed: {message}");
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
            "ResolveOnce_Send_NoBehavior_AsterGenerated",
            "ResolveOnce_Send_NoBehavior_Wolverine",
            "ResolveOnce_Send_TwoBehaviors_AsterGenerated",
            "ResolveOnce_Send_TwoBehaviors_Wolverine",
            "ResolveOnce_Publish_TwoHandlers_AsterGenerated",
            "ResolveOnce_Publish_TwoHandlers_Wolverine",
            "ScopePerRequest_Send_NoBehavior_AsterGenerated",
            "ScopePerRequest_Send_NoBehavior_Wolverine",
            "ScopePerRequest_Send_TwoBehaviors_AsterGenerated",
            "ScopePerRequest_Send_TwoBehaviors_Wolverine",
            "ScopePerRequest_Publish_TwoHandlers_AsterGenerated",
            "ScopePerRequest_Publish_TwoHandlers_Wolverine",
        ];

        Require(
            benchmarkMethods.SetEquals(expected),
            $"{benchmarkType.Name} benchmark methods mismatch. Expected: [{string.Join(", ", expected.OrderBy(x => x, StringComparer.Ordinal))}], Actual: [{string.Join(", ", benchmarkMethods.OrderBy(x => x, StringComparer.Ordinal))}]");
    }
}
