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
        foreach (var name in ProjectDependencyTests.Allowed.Keys)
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

    [Fact]
    public void AssemblyAllowList_MatchesProjectAllowList()
    {
        Assert.Equal(
            ProjectDependencyTests.Allowed.Keys.OrderBy(k => k, StringComparer.Ordinal),
            AllowedAsterReferences.Keys.OrderBy(k => k, StringComparer.Ordinal));
    }

    /// <summary>
    /// Every type reachable from the externally visible surface (public + protected members, fields, events,
    /// generic arguments/constraints, array/by-ref element types), recursively.
    /// </summary>
    private static IEnumerable<Type> PublicSignatureTypes(Type type)
    {
        var roots = new List<Type>();
        if (type.BaseType is not null)
        {
            roots.Add(type.BaseType);
        }

        roots.AddRange(type.GetInterfaces());
        if (type.IsGenericTypeDefinition)
        {
            roots.AddRange(type.GetGenericArguments().SelectMany(a => a.GetGenericParameterConstraints()));
        }

        const BindingFlags flags = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
        foreach (var m in type.GetMethods(flags).Where(m => IsVisible(m)))
        {
            roots.Add(m.ReturnType);
            roots.AddRange(m.GetParameters().Select(p => p.ParameterType));
            if (m.IsGenericMethodDefinition)
            {
                roots.AddRange(m.GetGenericArguments().SelectMany(a => a.GetGenericParameterConstraints()));
            }
        }

        foreach (var c in type.GetConstructors(flags).Where(c => IsVisible(c)))
        {
            roots.AddRange(c.GetParameters().Select(p => p.ParameterType));
        }

        roots.AddRange(type.GetProperties(flags).Where(p => p.GetAccessors(true).Any(IsVisible)).Select(p => p.PropertyType));
        roots.AddRange(type.GetFields(flags).Where(f => f.IsPublic || f.IsFamily || f.IsFamilyOrAssembly).Select(f => f.FieldType));
        roots.AddRange(type.GetEvents(flags).Where(e => e.AddMethod is not null && IsVisible(e.AddMethod)).Select(e => e.EventHandlerType!));

        var seen = new HashSet<Type>();
        var stack = new Stack<Type>(roots);
        while (stack.Count > 0)
        {
            var t = stack.Pop();
            if (!seen.Add(t))
            {
                continue;
            }

            yield return t;
            if (t.HasElementType)
            {
                stack.Push(t.GetElementType()!);
            }

            if (t.IsGenericType)
            {
                foreach (var a in t.GetGenericArguments())
                {
                    stack.Push(a);
                }
            }
        }
    }

    private static bool IsVisible(MethodBase m) => m.IsPublic || m.IsFamily || m.IsFamilyOrAssembly;
}
