using System.Reflection;

namespace Aster.Architecture.Tests;

/// <summary>
/// Enforces the package dependency graph from docs/specs/aster/tech-design.md §1 (ADR-001, ADR-015).
/// </summary>
public sealed class PackageBoundaryTests
{
    private static readonly string[] ForbiddenEverywhere = ["RabbitMQ", "Microsoft.EntityFrameworkCore", "Autofac"];

    /// <summary>Allowed Aster.* references per Aster assembly (anything else Aster.* is a violation).</summary>
    private static readonly Dictionary<string, string[]> AllowedAsterReferences = new(StringComparer.Ordinal)
    {
        ["Aster.Mediator"] = [],
        ["Aster.Mapping"] = [],
        ["Aster.Messaging.Abstractions"] = [],
        ["Aster.Messaging.Transport.Abstractions"] = ["Aster.Messaging.Abstractions"],
        ["Aster.Messaging"] = ["Aster.Messaging.Abstractions", "Aster.Messaging.Transport.Abstractions"],
        ["Aster.Messaging.Transport.InMemory"] = ["Aster.Messaging.Abstractions", "Aster.Messaging.Transport.Abstractions"],
    };

    public static TheoryData<string> AsterAssemblies()
    {
        var data = new TheoryData<string>();
        foreach (var name in AllowedAsterReferences.Keys)
        {
            data.Add(name);
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(AsterAssemblies))]
    public void Assembly_References_OnlyAllowedAsterPackages(string assemblyName)
    {
        var assembly = Assembly.Load(assemblyName);
        var asterRefs = assembly.GetReferencedAssemblies()
            .Select(r => r.Name!)
            .Where(n => n.StartsWith("Aster", StringComparison.Ordinal))
            .ToArray();

        var unexpected = asterRefs.Except(AllowedAsterReferences[assemblyName], StringComparer.Ordinal).ToArray();
        Assert.True(unexpected.Length == 0, $"{assemblyName} references forbidden ASTER packages: {string.Join(", ", unexpected)}");
    }

    [Theory]
    [MemberData(nameof(AsterAssemblies))]
    public void Assembly_DoesNotReference_ConcreteBrokerOrOrmOrThirdPartyContainer(string assemblyName)
    {
        var assembly = Assembly.Load(assemblyName);
        var bad = assembly.GetReferencedAssemblies()
            .Select(r => r.Name!)
            .Where(n => ForbiddenEverywhere.Any(f => n.StartsWith(f, StringComparison.Ordinal)))
            .ToArray();

        Assert.True(bad.Length == 0, $"{assemblyName} references: {string.Join(", ", bad)}");
    }

    [Theory]
    [MemberData(nameof(AsterAssemblies))]
    public void PublicSurface_DoesNotExpose_RabbitMqOrEfCoreTypes(string assemblyName)
    {
        var assembly = Assembly.Load(assemblyName);
        var leaks = new List<string>();
        foreach (var type in assembly.GetExportedTypes())
        {
            foreach (var used in PublicSignatureTypes(type))
            {
                var ns = used.Namespace ?? string.Empty;
                if (ForbiddenEverywhere.Any(f => ns.StartsWith(f, StringComparison.Ordinal)))
                {
                    leaks.Add($"{type.FullName} -> {used.FullName}");
                }
            }
        }

        Assert.True(leaks.Count == 0, string.Join(Environment.NewLine, leaks));
    }

    [Fact]
    public void Mediator_And_Mapping_AreIndependentProducts()
    {
        foreach (var name in new[] { "Aster.Mediator", "Aster.Mapping" })
        {
            var refs = Assembly.Load(name).GetReferencedAssemblies().Select(r => r.Name!).ToArray();
            Assert.DoesNotContain(refs, r => r.StartsWith("Aster.Messaging", StringComparison.Ordinal));
            Assert.DoesNotContain(refs, r => r is "Aster.Mediator" or "Aster.Mapping");
        }
    }

    private static IEnumerable<Type> PublicSignatureTypes(Type type)
    {
        const BindingFlags flags = BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
        if (type.BaseType is not null)
        {
            yield return type.BaseType;
        }

        foreach (var i in type.GetInterfaces())
        {
            yield return i;
        }

        foreach (var m in type.GetMethods(flags))
        {
            yield return m.ReturnType;
            foreach (var p in m.GetParameters())
            {
                yield return p.ParameterType;
            }
        }

        foreach (var p in type.GetProperties(flags))
        {
            yield return p.PropertyType;
        }

        foreach (var c in type.GetConstructors(flags))
        {
            foreach (var p in c.GetParameters())
            {
                yield return p.ParameterType;
            }
        }
    }
}
