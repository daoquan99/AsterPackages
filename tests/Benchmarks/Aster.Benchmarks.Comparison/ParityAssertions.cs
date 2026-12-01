using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Runtime parity and fairness assertions executed in every comparison benchmark's <c>[GlobalSetup]</c>
/// (tech-design-p6-p9 §5.5, §R1.12; test-plan-p6-p9 §5.4, §R1 Q4).
/// </summary>
internal static class ParityAssertions
{
    public static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException($"Benchmark parity/fairness check failed: {message}");
        }
    }

    public static void AssertEqualJson<T>(T expected, T actual, string scenario, string implementation)
    {
        var expectedJson = JsonSerializer.Serialize(expected);
        var actualJson = JsonSerializer.Serialize(actual);
        if (!string.Equals(expectedJson, actualJson, StringComparison.Ordinal))
        {
            throw new InvalidOperationException(
                $"Benchmark result parity mismatch for '{scenario}' ({implementation}). Expected: {expectedJson} Actual: {actualJson}");
        }
    }

    public static void AssertIntoExistingEqualJson<T>(T expected, T seed, T returned, string scenario, string implementation)
        where T : class
    {
        Require(
            ReferenceEquals(seed, returned),
            $"{scenario} ({implementation}): map-into-existing must return the same destination instance.");
        AssertEqualJson(expected, returned, scenario, implementation);
    }

    public static void AssertTransientRegistrations(
        IServiceCollection services,
        Type handlerServiceType,
        string implementation,
        int expectedHandlerCount = 1)
    {
        var descriptors = services.Where(d => d.ServiceType == handlerServiceType).ToArray();
        Require(
            descriptors.Length == expectedHandlerCount,
            $"{implementation}: expected {expectedHandlerCount} descriptor(s) for {handlerServiceType.Name}, found {descriptors.Length}.");

        foreach (var descriptor in descriptors)
        {
            Require(
                descriptor.Lifetime == ServiceLifetime.Transient,
                $"{implementation}: descriptor for {handlerServiceType.Name} has lifetime {descriptor.Lifetime}, expected Transient.");
        }
    }
}
