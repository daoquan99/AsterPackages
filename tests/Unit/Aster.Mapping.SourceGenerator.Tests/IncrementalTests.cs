using System.Reflection;
using Aster.Mapping.SourceGenerator.Model;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>Incremental behaviour and model purity (tech-design-p6-p9 §R1.8 NIT16, test-plan-p6-p9 §R1 Q3).</summary>
public sealed class IncrementalTests
{
    private static readonly string[] TrackedSteps =
    [
        AsterMappingGenerator.ClassesStep,
        AsterMappingGenerator.SourcesStep,
        AsterMappingGenerator.FilesStep,
    ];

    [Fact]
    public void Incremental_UnrelatedEdit_CachedOrUnchanged()
    {
        var compilation = GeneratorHarness.CreateCompilation(Fixtures.AllRules);
        var driver = GeneratorHarness.CreateDriver().RunGenerators(compilation);

        var unrelated = compilation.AddSyntaxTrees(CSharpSyntaxTree.ParseText(
            "namespace Other { public sealed class Unrelated { public int X { get; set; } } }",
            new CSharpParseOptions(LanguageVersion.Latest),
            path: "Unrelated.cs"));
        var result = driver.RunGenerators(unrelated).GetRunResult().Results.Single();

        foreach (var step in TrackedSteps)
        {
            var outputs = result.TrackedSteps[step].SelectMany(s => s.Outputs).ToList();
            Assert.NotEmpty(outputs);
            Assert.All(outputs, o => Assert.Contains(o.Reason, new[] { IncrementalStepRunReason.Cached, IncrementalStepRunReason.Unchanged }));
        }

        Assert.All(
            result.TrackedOutputSteps.SelectMany(s => s.Value).SelectMany(s => s.Outputs),
            o => Assert.Contains(o.Reason, new[] { IncrementalStepRunReason.Cached, IncrementalStepRunReason.Unchanged }));
    }

    [Fact]
    public void Incremental_RelevantEdit_Modified()
    {
        var compilation = GeneratorHarness.CreateCompilation(Fixtures.AllRules);
        var driver = GeneratorHarness.CreateDriver().RunGenerators(compilation);

        var oldTree = compilation.SyntaxTrees.Single();
        var newTree = oldTree.WithChangedText(Microsoft.CodeAnalysis.Text.SourceText.From(
            Fixtures.AllRules.Replace("[IgnoreMember(nameof(OrderSummary.Count))]", string.Empty, StringComparison.Ordinal)));
        var result = driver.RunGenerators(compilation.ReplaceSyntaxTree(oldTree, newTree)).GetRunResult().Results.Single();

        var outputs = result.TrackedSteps[AsterMappingGenerator.FilesStep].SelectMany(s => s.Outputs).ToList();
        Assert.Contains(outputs, o => o.Reason == IncrementalStepRunReason.Modified);
    }

    [Fact]
    public void AllSteps_HaveAsterTrackingNames()
    {
        // MaxDepth = 0 yields an ASTER2010 warning so the diagnostics step produces output as well.
        var source = Fixtures.AllRules.Replace("MaxDepth = 16", "MaxDepth = 0", StringComparison.Ordinal);
        var result = GeneratorHarness.Run(source).DriverResult.Results.Single();
        Assert.Contains(AsterMappingGenerator.ClassesStep, result.TrackedSteps.Keys);
        Assert.Contains(AsterMappingGenerator.FilesStep, result.TrackedSteps.Keys);
        Assert.Contains(AsterMappingGenerator.SourcesStep, result.TrackedSteps.Keys);
        Assert.Contains(AsterMappingGenerator.DiagnosticsStep, result.TrackedSteps.Keys);
        Assert.All(new[] { AsterMappingGenerator.ClassesStep, AsterMappingGenerator.SourcesStep, AsterMappingGenerator.FilesStep, AsterMappingGenerator.DiagnosticsStep },
            name => Assert.StartsWith("Aster.", name, StringComparison.Ordinal));
    }

    [Fact]
    public void IncrementalModels_ContainNoSymbolsOrCompilation()
    {
        var modelTypes = typeof(AsterMappingGenerator).Assembly.GetTypes()
            .Where(t => t.Namespace == typeof(MappingClassModel).Namespace && !t.IsDefined(typeof(System.Runtime.CompilerServices.CompilerGeneratedAttribute)))
            .ToList();
        Assert.Contains(typeof(MappingClassModel), modelTypes);
        Assert.Contains(typeof(DiagnosticInfo), modelTypes);

        var forbidden = new[] { typeof(ISymbol), typeof(Compilation), typeof(SyntaxNode), typeof(Location), typeof(SemanticModel), typeof(SyntaxTree) };
        var visited = new HashSet<Type>();

        void Check(Type type, string path)
        {
            if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(EquatableArray<>))
            {
                Check(type.GetGenericArguments()[0], path + "<T>");
                return;
            }

            if (type.IsArray)
            {
                Check(type.GetElementType()!, path + "[]");
                return;
            }

            Assert.DoesNotContain(forbidden, f => f.IsAssignableFrom(type));
            if (type.IsPrimitive || type.IsEnum || type == typeof(string) || !visited.Add(type))
            {
                return;
            }

            Assert.True(
                type.Namespace == typeof(MappingClassModel).Namespace,
                $"{path} has non-model type {type.FullName}");
            foreach (var field in type.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic))
            {
                Check(field.FieldType, path + "." + field.Name);
            }
        }

        foreach (var type in modelTypes)
        {
            Check(type, type.Name);
        }
    }
}
