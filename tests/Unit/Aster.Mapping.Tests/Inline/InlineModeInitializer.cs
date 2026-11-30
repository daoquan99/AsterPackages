using System.Runtime.CompilerServices;

namespace Aster.Mapping.Tests.Inline;

/// <summary>
/// Lets the whole Phase 2 suite be re-run with nested-map inlining disabled (test-plan-p6-p9 §5.2) by setting
/// <c>ASTER_MAPPING_INLINE_NESTED_MAPS=false</c> for the test process. Library code never reads the environment.
/// </summary>
internal static class InlineModeInitializer
{
    public const string EnvironmentVariable = "ASTER_MAPPING_INLINE_NESTED_MAPS";

#pragma warning disable CA2255 // Module initializer is intentional: it configures the test process before any test runs.
    [ModuleInitializer]
#pragma warning restore CA2255
    internal static void Initialize()
    {
        var value = Environment.GetEnvironmentVariable(EnvironmentVariable);
        if (string.Equals(value, "false", StringComparison.OrdinalIgnoreCase) || string.Equals(value, "0", StringComparison.Ordinal))
        {
            MappingConfiguration.DefaultInlineNestedMaps = false;
        }
    }
}

/// <summary>Proves which mode the current suite run uses (both runs are reported in the handoff).</summary>
public sealed class InlineModeInitializerTests
{
    [Fact]
    public void DefaultInlineMode_FollowsTestEnvironment()
    {
        var value = Environment.GetEnvironmentVariable(InlineModeInitializer.EnvironmentVariable);
        var expected = !(string.Equals(value, "false", StringComparison.OrdinalIgnoreCase) || string.Equals(value, "0", StringComparison.Ordinal));
        Assert.Equal(expected, new MappingConfiguration().InlineNestedMaps);
    }
}
