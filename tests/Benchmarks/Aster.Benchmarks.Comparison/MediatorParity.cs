using System.Reflection;
using Aster.Benchmarks.Comparison.Foundatio;
using BenchmarkDotNet.Attributes;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Parity and fairness verifier for Mediator comparison benchmarks (tech-design-p10 §2.1, §11; ADR-024).
/// </summary>
internal static class MediatorParity
{
    public static void VerifyAll()
    {
        AssertNoIterationSetup(typeof(MediatorResolveOnceBenchmarks));
        AssertNoIterationSetup(typeof(MediatorScopePerRequestBenchmarks));
        AssertRequiredMethodNames(
            typeof(MediatorResolveOnceBenchmarks),
            ["AsterRuntime", "AsterGenerated", "MediatR", "Mediator", "MassTransit"]);
        AssertRequiredMethodNames(
            typeof(MediatorScopePerRequestBenchmarks),
            ["AsterRuntime", "AsterGenerated", "MediatR", "Mediator", "MassTransit"]);

        var resolveOnce = new MediatorResolveOnceBenchmarks();
        resolveOnce.Setup();
        try
        {
            VerifyResolveOnceAsync(resolveOnce).GetAwaiter().GetResult();
        }
        finally
        {
            resolveOnce.Cleanup();
        }

        var scopePerRequest = new MediatorScopePerRequestBenchmarks();
        scopePerRequest.Setup();
        try
        {
            VerifyScopePerRequestAsync(scopePerRequest).GetAwaiter().GetResult();
        }
        finally
        {
            scopePerRequest.Cleanup();
        }

        FoundatioParity.VerifyAll();
    }

    private static async Task VerifyResolveOnceAsync(MediatorResolveOnceBenchmarks bench)
    {
        bench.ResetCountersForVerification();

        ParityAssertions.Require(await bench.Send_NoBehavior_AsterRuntime().ConfigureAwait(false) == 43, "ResolveOnce Send_NoBehavior_AsterRuntime != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_AsterGenerated().ConfigureAwait(false) == 43, "ResolveOnce Send_NoBehavior_AsterGenerated != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_MediatR().ConfigureAwait(false) == 43, "ResolveOnce Send_NoBehavior_MediatR != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_Mediator().ConfigureAwait(false) == 43, "ResolveOnce Send_NoBehavior_Mediator != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_MassTransit().ConfigureAwait(false) == 43, "ResolveOnce Send_NoBehavior_MassTransit != 43");

        ParityAssertions.Require(await bench.Send_TwoBehaviors_AsterRuntime().ConfigureAwait(false) == 43, "ResolveOnce Send_TwoBehaviors_AsterRuntime != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_AsterGenerated().ConfigureAwait(false) == 43, "ResolveOnce Send_TwoBehaviors_AsterGenerated != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_MediatR().ConfigureAwait(false) == 43, "ResolveOnce Send_TwoBehaviors_MediatR != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_Mediator().ConfigureAwait(false) == 43, "ResolveOnce Send_TwoBehaviors_Mediator != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_MassTransit().ConfigureAwait(false) == 43, "ResolveOnce Send_TwoBehaviors_MassTransit != 43");

        await bench.Publish_TwoHandlers_AsterRuntime().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_AsterGenerated().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_MediatR().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_Mediator().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_MassTransit().ConfigureAwait(false);

        bench.AssertCountersAfterSinglePass("MediatorResolveOnceBenchmarks");
    }

    private static async Task VerifyScopePerRequestAsync(MediatorScopePerRequestBenchmarks bench)
    {
        bench.ResetCountersForVerification();

        ParityAssertions.Require(await bench.Send_NoBehavior_AsterRuntime().ConfigureAwait(false) == 43, "ScopePerRequest Send_NoBehavior_AsterRuntime != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_AsterGenerated().ConfigureAwait(false) == 43, "ScopePerRequest Send_NoBehavior_AsterGenerated != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_MediatR().ConfigureAwait(false) == 43, "ScopePerRequest Send_NoBehavior_MediatR != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_Mediator().ConfigureAwait(false) == 43, "ScopePerRequest Send_NoBehavior_Mediator != 43");
        ParityAssertions.Require(await bench.Send_NoBehavior_MassTransit().ConfigureAwait(false) == 43, "ScopePerRequest Send_NoBehavior_MassTransit != 43");

        ParityAssertions.Require(await bench.Send_TwoBehaviors_AsterRuntime().ConfigureAwait(false) == 43, "ScopePerRequest Send_TwoBehaviors_AsterRuntime != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_AsterGenerated().ConfigureAwait(false) == 43, "ScopePerRequest Send_TwoBehaviors_AsterGenerated != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_MediatR().ConfigureAwait(false) == 43, "ScopePerRequest Send_TwoBehaviors_MediatR != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_Mediator().ConfigureAwait(false) == 43, "ScopePerRequest Send_TwoBehaviors_Mediator != 43");
        ParityAssertions.Require(await bench.Send_TwoBehaviors_MassTransit().ConfigureAwait(false) == 43, "ScopePerRequest Send_TwoBehaviors_MassTransit != 43");

        await bench.Publish_TwoHandlers_AsterRuntime().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_AsterGenerated().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_MediatR().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_Mediator().ConfigureAwait(false);
        await bench.Publish_TwoHandlers_MassTransit().ConfigureAwait(false);

        bench.AssertCountersAfterSinglePass("MediatorScopePerRequestBenchmarks");
    }

    private static void AssertNoIterationSetup(Type benchmarkType)
    {
        foreach (var method in benchmarkType.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static))
        {
            ParityAssertions.Require(
                method.GetCustomAttribute<IterationSetupAttribute>() is null
                && method.GetCustomAttribute<IterationCleanupAttribute>() is null,
                $"{benchmarkType.Name}.{method.Name} must not use [IterationSetup] or [IterationCleanup].");
        }
    }

    private static void AssertRequiredMethodNames(Type benchmarkType, string[] libs)
    {
        var benchmarkMethods = benchmarkType
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetCustomAttribute<BenchmarkAttribute>() is not null)
            .Select(m => m.Name)
            .ToHashSet(StringComparer.Ordinal);

        string[] prefixes = ["Send_NoBehavior_", "Send_TwoBehaviors_", "Publish_TwoHandlers_"];
        var expected = new HashSet<string>(StringComparer.Ordinal);
        foreach (var prefix in prefixes)
        {
            foreach (var lib in libs)
            {
                expected.Add(prefix + lib);
            }
        }

        ParityAssertions.Require(
            benchmarkMethods.SetEquals(expected),
            $"{benchmarkType.Name} benchmark methods mismatch. Expected: [{string.Join(", ", expected.OrderBy(x => x, StringComparer.Ordinal))}], Actual: [{string.Join(", ", benchmarkMethods.OrderBy(x => x, StringComparer.Ordinal))}]");
    }
}
