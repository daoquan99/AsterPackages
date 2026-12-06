using System.Reflection;
using System.Xml.Linq;

namespace Aster.Architecture.Tests;

/// <summary>
/// Enforces the package dependency graph from docs/specs/aster/tech-design.md §1 (ADR-001, ADR-015).
/// </summary>
public sealed class PackageBoundaryTests
{
    private static readonly string[] ForbiddenEverywhere =
    [
        "RabbitMQ", "Microsoft.EntityFrameworkCore", "Microsoft.Data.SqlClient", "Autofac",
        "Confluent", "OpenTelemetry", "Microsoft.Extensions.Diagnostics.HealthChecks", "Microsoft.CodeAnalysis",
        "Npgsql", "MongoDB", "StackExchange.Redis", "Newtonsoft.Json", "Dapper",
    ];

    /// <summary>Allowed Aster.* references per assembly: derived from the single source of truth in <see cref="ProjectDependencyTests.Allowed"/>.</summary>
    private static readonly Dictionary<string, string[]> AllowedAsterReferences =
        ProjectDependencyTests.Allowed.ToDictionary(kv => kv.Key, kv => kv.Value.Projects, StringComparer.Ordinal);

    /// <summary>Technologies an adapter may reference (and, for EF Core packages, expose) because it wraps them.</summary>
    private static readonly Dictionary<string, (string[] Reference, string[] Expose)> AdapterAllowances = new(StringComparer.Ordinal)
    {
        // The RabbitMQ adapter may reference RabbitMQ.Client but must not expose it (blueprint §5.2).
        ["Aster.Messaging.Transport.RabbitMQ"] = (["RabbitMQ"], []),
        ["Aster.Messaging.Persistence.EFCore"] = (["Microsoft.EntityFrameworkCore"], ["Microsoft.EntityFrameworkCore"]),
        ["Aster.Messaging.Persistence.SqlServer"] = (["Microsoft.EntityFrameworkCore", "Microsoft.Data.SqlClient"], ["Microsoft.EntityFrameworkCore"]),

        // Phases 6-9 (tech-design-p6-p9 §0.5 rule 3): Kafka must not expose Confluent types; OTel and HealthChecks expose
        // only the builder types checked precisely by the dedicated tests below.
        ["Aster.Messaging.Transport.Kafka"] = (["Confluent"], []),
        ["Aster.Messaging.OpenTelemetry"] = (["OpenTelemetry"], ["OpenTelemetry"]),
        ["Aster.Messaging.HealthChecks"] = (["Microsoft.Extensions.Diagnostics.HealthChecks"], ["Microsoft.Extensions.Diagnostics.HealthChecks"]),

        // Phase 10 (tech-design-p10 §0.4): PostgreSql exposes EF Core only (no Npgsql); MongoDb exposes only IClientSessionHandle; Redis exposes nothing.
        ["Aster.Messaging.Persistence.PostgreSql"] = (["Microsoft.EntityFrameworkCore", "Npgsql"], ["Microsoft.EntityFrameworkCore"]),
        ["Aster.Messaging.Persistence.MongoDb"] = (["MongoDB"], ["MongoDB"]),
        ["Aster.Messaging.Transport.Redis"] = (["StackExchange.Redis"], []),

        // Optional Newtonsoft.Json serializer adapter (ADR-031): exposes JsonSerializerSettings and ISerializationBinder for legacy interop.
        ["Aster.Messaging.Serialization.NewtonsoftJson"] = (["Newtonsoft.Json"], ["Newtonsoft.Json"]),

        // Phase 12 Wave B2 (ADR-039): Dapper adapters reference Dapper and the DB driver internally but must never expose them on public APIs.
        ["Aster.Messaging.Persistence.Dapper"] = (["Dapper"], []),
        ["Aster.Messaging.Persistence.Dapper.SqlServer"] = (["Dapper", "Microsoft.Data.SqlClient"], []),
        ["Aster.Messaging.Persistence.Dapper.PostgreSql"] = (["Dapper", "Npgsql"], []),
    };

    private static string[] ForbiddenReferencesFor(string assembly) =>
        ForbiddenEverywhere.Except(AdapterAllowances.TryGetValue(assembly, out var a) ? a.Reference : [], StringComparer.Ordinal).ToArray();

    private static string[] ForbiddenExposureFor(string assembly) =>
        ForbiddenEverywhere.Except(AdapterAllowances.TryGetValue(assembly, out var a) ? a.Expose : [], StringComparer.Ordinal).ToArray();

    public static TheoryData<string> AsterAssemblies()
    {
        var data = new TheoryData<string>();
        foreach (var name in ProjectDependencyTests.RuntimeLibraries())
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
            .Where(n => ForbiddenReferencesFor(assemblyName).Any(f => n.StartsWith(f, StringComparison.Ordinal)))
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
                if (ForbiddenExposureFor(assemblyName).Any(f => ns.StartsWith(f, StringComparison.Ordinal)))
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
    public void MessagingPersistence_DoesNotReferenceEfCore()
    {
        const string packageName = "Aster.Messaging.Persistence";

        var csprojPath = ProjectDependencyTests.SrcProjects()
            .Single(p => Path.GetFileNameWithoutExtension(p) == packageName);
        var doc = XDocument.Load(csprojPath);
        var projectRefs = doc.Descendants("ProjectReference")
            .Select(e => Path.GetFileNameWithoutExtension(e.Attribute("Include")!.Value.Replace('\\', '/')))
            .ToArray();
        var packageRefs = doc.Descendants("PackageReference")
            .Select(e => e.Attribute("Include")?.Value)
            .OfType<string>()
            .ToArray();

        Assert.DoesNotContain("Aster.Messaging.Persistence.EFCore", projectRefs, StringComparer.Ordinal);
        Assert.DoesNotContain(packageRefs, p => p.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(
            "Aster.Messaging.Persistence.EFCore",
            ProjectDependencyTests.AllowedProjectClosure(packageName),
            StringComparer.Ordinal);

        var assembly = Assembly.Load(packageName);
        var assemblyRefs = assembly.GetReferencedAssemblies().Select(r => r.Name!).ToArray();
        Assert.DoesNotContain(assemblyRefs, r => r.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.Ordinal));
        Assert.DoesNotContain(assemblyRefs, r => string.Equals(r, "Aster.Messaging.Persistence.EFCore", StringComparison.Ordinal));
    }

    [Fact]
    public void MongoDb_DoesNotReferenceEfCore()
    {
        const string packageName = "Aster.Messaging.Persistence.MongoDb";

        var csprojPath = ProjectDependencyTests.SrcProjects()
            .Single(p => Path.GetFileNameWithoutExtension(p) == packageName);
        var doc = XDocument.Load(csprojPath);
        var projectRefs = doc.Descendants("ProjectReference")
            .Select(e => Path.GetFileNameWithoutExtension(e.Attribute("Include")!.Value.Replace('\\', '/')))
            .ToArray();
        var packageRefs = doc.Descendants("PackageReference")
            .Select(e => e.Attribute("Include")?.Value)
            .OfType<string>()
            .ToArray();

        Assert.DoesNotContain("Aster.Messaging.Persistence.EFCore", projectRefs, StringComparer.Ordinal);
        Assert.DoesNotContain(packageRefs, p => p.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(
            "Aster.Messaging.Persistence.EFCore",
            ProjectDependencyTests.AllowedProjectClosure(packageName),
            StringComparer.Ordinal);

        var assembly = Assembly.Load(packageName);
        var assemblyRefs = assembly.GetReferencedAssemblies().Select(r => r.Name!).ToArray();
        Assert.DoesNotContain(assemblyRefs, r => r.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.Ordinal));
        Assert.DoesNotContain(assemblyRefs, r => string.Equals(r, "Aster.Messaging.Persistence.EFCore", StringComparison.Ordinal));
    }

    [Fact]
    public void OutboxDispatcherOptions_ForwardedFromEfCore()
    {
        var persistenceAssembly = Assembly.Load("Aster.Messaging.Persistence");
        var efCoreAssembly = Assembly.Load("Aster.Messaging.Persistence.EFCore");
        var optionsType = typeof(Aster.Messaging.Persistence.EntityFrameworkCore.OutboxDispatcherOptions);

        Assert.Equal(persistenceAssembly, optionsType.Assembly);
        Assert.DoesNotContain(efCoreAssembly.GetExportedTypes(), t => t.FullName == optionsType.FullName);
        Assert.Contains(efCoreAssembly.GetForwardedTypes(), t => t == optionsType);
        Assert.Equal(optionsType, efCoreAssembly.GetType(optionsType.FullName!, throwOnError: true));

        Assert.Null(typeof(Microsoft.Extensions.DependencyInjection.AsterOutboxServiceCollectionExtensions).GetMethod("AddAsterOutboxDispatcher"));
        var newExtension = typeof(Microsoft.Extensions.DependencyInjection.AsterOutboxDispatcherServiceCollectionExtensions).GetMethod("AddAsterOutboxDispatcher");
        Assert.NotNull(newExtension);
        Assert.Equal(persistenceAssembly, newExtension!.DeclaringType!.Assembly);
    }

    [Fact]
    public void NewtonsoftJsonAdapter_DoesNotReferenceEfCoreOrConcreteTransports()
    {
        const string packageName = "Aster.Messaging.Serialization.NewtonsoftJson";

        var csprojPath = ProjectDependencyTests.SrcProjects()
            .Single(p => Path.GetFileNameWithoutExtension(p) == packageName);
        var doc = XDocument.Load(csprojPath);
        var projectRefs = doc.Descendants("ProjectReference")
            .Select(e => Path.GetFileNameWithoutExtension(e.Attribute("Include")!.Value.Replace('\\', '/')))
            .ToArray();
        var packageRefs = doc.Descendants("PackageReference")
            .Select(e => e.Attribute("Include")?.Value)
            .OfType<string>()
            .ToArray();

        Assert.DoesNotContain(projectRefs, p => p.StartsWith("Aster.Messaging.Persistence", StringComparison.Ordinal));
        Assert.DoesNotContain(projectRefs, p => p.StartsWith("Aster.Messaging.Transport.", StringComparison.Ordinal));
        Assert.DoesNotContain(packageRefs, p => p.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.OrdinalIgnoreCase));

        var closure = ProjectDependencyTests.AllowedProjectClosure(packageName);
        Assert.DoesNotContain(closure, p => p.StartsWith("Aster.Messaging.Persistence", StringComparison.Ordinal));
        Assert.DoesNotContain(
            closure,
            p => p.StartsWith("Aster.Messaging.Transport.", StringComparison.Ordinal)
                 && !string.Equals(p, "Aster.Messaging.Transport.Abstractions", StringComparison.Ordinal));

        var assembly = Assembly.Load(packageName);
        var assemblyRefs = assembly.GetReferencedAssemblies().Select(r => r.Name!).ToArray();
        Assert.DoesNotContain(assemblyRefs, r => r.StartsWith("Microsoft.EntityFrameworkCore", StringComparison.Ordinal));
        Assert.DoesNotContain(assemblyRefs, r => r.StartsWith("Aster.Messaging.Persistence", StringComparison.Ordinal));
        Assert.DoesNotContain(
            assemblyRefs,
            r => r.StartsWith("Aster.Messaging.Transport.", StringComparison.Ordinal)
                 && !string.Equals(r, "Aster.Messaging.Transport.Abstractions", StringComparison.Ordinal));
    }

    /// <summary>
    /// Every type reachable from the externally visible surface (public + protected members, fields, events,
    /// generic arguments/constraints, array/by-ref element types), recursively.
    /// </summary>
    internal static IEnumerable<Type> PublicSignatureTypes(Type type)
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
