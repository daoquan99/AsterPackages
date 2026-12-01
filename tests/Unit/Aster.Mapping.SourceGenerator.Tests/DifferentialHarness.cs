using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>Runs generated code and the runtime mapper side by side on the same (dynamically compiled) types.</summary>
internal static class DifferentialHarness
{
    /// <summary>Runs the generator, asserts it produced no diagnostics and no compile problems, and loads the assembly.</summary>
    public static Assembly CompileClean(string source)
    {
        var result = GeneratorHarness.Run(source);
        Assert.Empty(result.GeneratorDiagnostics);
        Assert.Empty(result.CompilationProblems());
        return result.Emit();
    }

    /// <summary>Builds a runtime mapper with <c>CreateMap&lt;S, D&gt;</c> for each pair; returns the exception if any.</summary>
    public static (IMapper? Mapper, Exception? Error) BuildRuntime(IEnumerable<(Type Source, Type Destination)> pairs)
    {
        var config = new MappingConfiguration();
        var createMap = typeof(MappingConfiguration).GetMethod(nameof(MappingConfiguration.CreateMap))!;
        foreach (var (source, destination) in pairs)
        {
            createMap.MakeGenericMethod(source, destination).Invoke(config, null);
        }

        try
        {
            return (config.BuildMapper(), null);
        }
        catch (MappingConfigurationException ex)
        {
            return (null, ex);
        }
    }

    /// <summary>Builds a runtime mapper from the generated <c>RegisterAsterMappings</c> of <paramref name="mappingsClass"/>.</summary>
    public static IMapper BuildGenerated(Type mappingsClass, int maxDepth = 64)
    {
        var config = new MappingConfiguration { MaxDepth = maxDepth };
        Invoke(mappingsClass.GetMethod("RegisterAsterMappings")!, null, [config]);
        return config.BuildMapper();
    }

    public static Outcome RuntimeMap(IMapper mapper, Type source, Type destination, object value) =>
        Capture(() => Invoke(
            typeof(IMapper).GetMethods().Single(m => m.Name == nameof(IMapper.Map) && m.GetGenericArguments().Length == 2 && m.GetParameters().Length == 1)
                .MakeGenericMethod(source, destination),
            mapper,
            [value]));

    public static Outcome Call(MethodInfo method, params object?[] args) => Capture(() => Invoke(method, null, args));

    public static object? Invoke(MethodInfo method, object? target, object?[] args)
    {
        try
        {
            return method.Invoke(target, args);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
            throw;
        }
    }

    public static Outcome Capture(Func<object?> action)
    {
        try
        {
            return new Outcome(action(), null);
        }
        catch (Exception ex)
        {
            return new Outcome(null, ex);
        }
    }

    public static string? MethodNameAt(string source, Diagnostic diagnostic)
    {
        if (diagnostic.Location == Location.None)
        {
            return null;
        }

        var span = diagnostic.Location.SourceSpan;
        return source.Substring(span.Start, span.Length);
    }

    internal sealed record Outcome(object? Value, Exception? Error)
    {
        public void AssertSameAs(Outcome other, string context)
        {
            Assert.True(Error?.GetType() == other.Error?.GetType(), $"{context}: exception type {Error?.GetType()} vs {other.Error?.GetType()} ({Error?.Message} / {other.Error?.Message})");
            Assert.True(Error?.Message == other.Error?.Message, $"{context}: message '{Error?.Message}' vs '{other.Error?.Message}'");
        }
    }
}
