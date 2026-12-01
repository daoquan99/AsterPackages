using System.Reflection;
using Aster.Mediator.SourceGenerator.Model;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Aster.Mediator.SourceGenerator.Tests;

/// <summary>Incrementality, tracking names and symbol-free models (tech-design-p6-p9 §R1.8, test-plan NIT16 / Q3).</summary>
public sealed class IncrementalPipelineTests
{
    private static readonly string[] AllSteps =
    [
        AsterMediatorGenerator.CompilationInfoStep,
        AsterMediatorGenerator.HandlerCandidatesStep,
        AsterMediatorGenerator.HandlersStep,
        AsterMediatorGenerator.HandlerCollectionStep,
        AsterMediatorGenerator.GenerationInputStep,
        AsterMediatorGenerator.GenerationModelStep,
    ];

    [Fact]
    public void EveryStep_HasAsterTrackingName()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.Comprehensive]));
        var steps = result.Results.Single().TrackedSteps;

        foreach (var step in AllSteps)
        {
            Assert.StartsWith("Aster.", step, StringComparison.Ordinal);
            Assert.True(steps.ContainsKey(step), $"Tracked step '{step}' missing.");
        }
    }

    [Fact]
    public void Incremental_UnrelatedEdit_CachedOrUnchanged()
    {
        var compilation = GeneratorHarness.CreateCompilation([Fixtures.Comprehensive, Fixtures.Unrelated]);
        var (_, _, driver) = GeneratorHarness.Run(compilation);

        var oldTree = compilation.SyntaxTrees.Single(static t => t.FilePath == "Fixture1.cs");
        var newTree = CSharpSyntaxTree.ParseText(Fixtures.UnrelatedEdited, (CSharpParseOptions)oldTree.Options, path: oldTree.FilePath);
        var edited = compilation.ReplaceSyntaxTree(oldTree, newTree);
        var (result, _, _) = GeneratorHarness.Run(edited, driver);

        var run = result.Results.Single();
        var actual = string.Join("; ", AllSteps.Select(step => step + "=" + string.Join(",", Reasons(run, step))));

        // Per-step expectations for an edit to a file without handler candidates (observed with Roslyn 4.14):
        // - CompilationInfo: Select over CompilationProvider re-runs (new compilation), equal model => Unchanged;
        // - HandlerCandidates: semantic transforms re-run for every candidate on any compilation change, and the
        //   symbol-free models compare equal => Unchanged (this is what value equality of the models buys);
        // - everything downstream sees only Unchanged/Cached inputs => Cached (no re-execution, no new source).
        AssertReasons(run, AsterMediatorGenerator.CompilationInfoStep, actual, IncrementalStepRunReason.Unchanged);
        AssertReasons(run, AsterMediatorGenerator.HandlerCandidatesStep, actual, IncrementalStepRunReason.Unchanged);
        AssertReasons(run, AsterMediatorGenerator.HandlersStep, actual, IncrementalStepRunReason.Cached);
        AssertReasons(run, AsterMediatorGenerator.HandlerCollectionStep, actual, IncrementalStepRunReason.Cached);
        AssertReasons(run, AsterMediatorGenerator.GenerationInputStep, actual, IncrementalStepRunReason.Cached);
        AssertReasons(run, AsterMediatorGenerator.GenerationModelStep, actual, IncrementalStepRunReason.Cached);
        Assert.All(
            run.TrackedOutputSteps.SelectMany(static s => s.Value).SelectMany(static s => s.Outputs),
            static o => Assert.True(o.Reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged, o.Reason.ToString()));
    }

    [Fact]
    public void Incremental_RelevantEdit_Modified()
    {
        var compilation = GeneratorHarness.CreateCompilation([Fixtures.Comprehensive]);
        var (first, _, driver) = GeneratorHarness.Run(compilation);
        var before = GeneratorHarness.GeneratedSource(first)!;

        var edited = compilation.AddSyntaxTrees(
            CSharpSyntaxTree.ParseText(Fixtures.ExtraHandler, (CSharpParseOptions)compilation.SyntaxTrees.First().Options, path: "Fixture9.cs"));
        var (result, _, _) = GeneratorHarness.Run(edited, driver);

        AssertAllOutputs(result.Results.Single(), AsterMediatorGenerator.GenerationModelStep, IncrementalStepRunReason.Modified);
        var after = GeneratorHarness.GeneratedSource(result)!;
        Assert.NotEqual(before, after);
        Assert.Contains("global::Fixture.Extra.ExtraHandler", after, StringComparison.Ordinal);
    }

    [Fact]
    public void IncrementalModels_ContainNoSymbolsOrCompilation()
    {
        Type[] forbidden =
        [
            typeof(ISymbol), typeof(Compilation), typeof(SyntaxNode), typeof(SyntaxTree), typeof(SemanticModel),
            typeof(Location), typeof(SyntaxToken), typeof(SyntaxReference),
        ];

        var modelTypes = typeof(AsterMediatorGenerator).Assembly.GetTypes()
            .Where(static t => t.Namespace == typeof(HandlerModel).Namespace && !t.IsDefined(typeof(System.Runtime.CompilerServices.CompilerGeneratedAttribute)))
            .ToArray();
        Assert.Contains(typeof(HandlerModel), modelTypes);
        Assert.Contains(typeof(GenerationModel), modelTypes);

        var visited = new HashSet<Type>();
        foreach (var type in modelTypes)
        {
            AssertNoForbiddenFields(type, forbidden, visited, type.Name);
        }
    }

    private static void AssertNoForbiddenFields(Type type, Type[] forbidden, HashSet<Type> visited, string path)
    {
        if (!visited.Add(type) || type.IsPrimitive || type.IsEnum || type == typeof(string))
        {
            return;
        }

        foreach (var candidate in Expand(type))
        {
            Assert.False(
                forbidden.Any(f => f.IsAssignableFrom(candidate)),
                $"Model path '{path}' references forbidden type '{candidate.FullName}'.");
        }

        if (type.IsGenericTypeDefinition)
        {
            return;
        }

        foreach (var field in type.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic))
        {
            foreach (var fieldType in Expand(field.FieldType))
            {
                if (fieldType.Assembly == typeof(AsterMediatorGenerator).Assembly || fieldType.Namespace?.StartsWith("Microsoft.CodeAnalysis", StringComparison.Ordinal) == true)
                {
                    AssertNoForbiddenFields(fieldType, forbidden, visited, path + "." + field.Name);
                }
                else
                {
                    Assert.False(
                        forbidden.Any(f => f.IsAssignableFrom(fieldType)),
                        $"Model path '{path}.{field.Name}' references forbidden type '{fieldType.FullName}'.");
                }
            }
        }
    }

    private static IEnumerable<Type> Expand(Type type)
    {
        yield return type;
        if (type.IsArray)
        {
            foreach (var inner in Expand(type.GetElementType()!))
            {
                yield return inner;
            }
        }

        if (type.IsGenericType)
        {
            foreach (var argument in type.GetGenericArguments())
            {
                foreach (var inner in Expand(argument))
                {
                    yield return inner;
                }
            }
        }
    }

    private static IEnumerable<IncrementalStepRunReason> Reasons(GeneratorRunResult run, string step) =>
        run.TrackedSteps.TryGetValue(step, out var steps)
            ? steps.SelectMany(static s => s.Outputs).Select(static o => o.Reason)
            : [];

    private static void AssertReasons(GeneratorRunResult run, string step, string actual, IncrementalStepRunReason expected)
    {
        var reasons = Reasons(run, step).ToArray();
        Assert.True(reasons.Length > 0 && reasons.All(r => r == expected), $"Step '{step}' expected all {expected}; actual: {actual}");
    }

    private static void AssertAllOutputs(GeneratorRunResult run, string step, params IncrementalStepRunReason[] allowed)
    {
        Assert.True(run.TrackedSteps.TryGetValue(step, out var steps), $"Tracked step '{step}' missing.");
        var outputs = steps.SelectMany(static s => s.Outputs).ToArray();
        Assert.NotEmpty(outputs);
        Assert.All(outputs, o => Assert.Contains(o.Reason, allowed));
    }
}
