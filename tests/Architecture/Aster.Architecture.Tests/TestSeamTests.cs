namespace Aster.Architecture.Tests;

/// <summary>Test seams must stay inert in production code (tech-design-p4-p5 §6.5).</summary>
public sealed class TestSeamTests
{
    [Fact]
    public void SimulatedCrashException_IsNeverConstructedOrWrappedInSrc()
    {
        var src = Path.Combine(ProjectDependencyTests.RepoRoot(), "src");
        var offenders = Directory.GetFiles(src, "*.cs", SearchOption.AllDirectories)
            .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase))
            .Where(f => !f.EndsWith("SimulatedCrashException.cs", StringComparison.Ordinal))
            .Where(f =>
            {
                var text = File.ReadAllText(f);
                return text.Contains("new SimulatedCrashException", StringComparison.Ordinal)
                    || text.Contains("throw new SimulatedCrash", StringComparison.Ordinal)
                    || text.Contains("InnerException is SimulatedCrashException", StringComparison.Ordinal);
            })
            .ToArray();
        Assert.True(offenders.Length == 0, "Production code must only *recognise* SimulatedCrashException (ex is ...), never create or unwrap it: " + string.Join(", ", offenders));
    }

    [Fact]
    public void SimulatedCrashException_IsInternal()
    {
        var type = typeof(Aster.Messaging.Transport.ITransportCapabilities).Assembly.GetType("Aster.Messaging.Transport.SimulatedCrashException", throwOnError: true)!;
        Assert.False(type.IsPublic);
    }
}
