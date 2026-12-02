using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Text.Json;
using System.Xml.Linq;

namespace Aster.Architecture.Tests;

/// <summary>
/// Boundary, package-hygiene, and benchmark-fairness rules added for Phase 10 (tech-design-p10 §0.4, §11, ADR-024..029).
/// </summary>
public sealed class Phase10BoundaryTests
{
    private static readonly string[] BenchmarkOnlyPackagePrefixes =
    [
        "MediatR",
        "AutoMapper",
        "Mediator.",
        "Riok.Mapperly",
        "Mapster",
        "MassTransit",
        "Foundatio.Mediator",
        "WolverineFx",
    ];

    [Fact]
    public void PublicSurface_PostgreSql_NoNpgsqlTypes()
    {
        var assembly = Assembly.Load("Aster.Messaging.Persistence.PostgreSql");
        var leaks = ThirdPartySurface(
                assembly,
                t => (t.Namespace ?? string.Empty).StartsWith("Npgsql", StringComparison.Ordinal)
                     || (t.Assembly.GetName().Name ?? string.Empty).StartsWith("Npgsql", StringComparison.Ordinal))
            .ToArray();

        Assert.True(leaks.Length == 0, "PostgreSql package must not expose Npgsql types: " + string.Join(", ", leaks.Select(t => t.FullName)));
    }

    [Fact]
    public void PublicSurface_Redis_NoStackExchangeTypes()
    {
        var assembly = Assembly.Load("Aster.Messaging.Transport.Redis");
        var leaks = ThirdPartySurface(
                assembly,
                t => (t.Namespace ?? string.Empty).StartsWith("StackExchange.Redis", StringComparison.Ordinal)
                     || (t.Assembly.GetName().Name ?? string.Empty).StartsWith("StackExchange.Redis", StringComparison.Ordinal))
            .ToArray();

        Assert.True(leaks.Length == 0, "Redis package must not expose StackExchange.Redis types: " + string.Join(", ", leaks.Select(t => t.FullName)));
    }

    [Fact]
    public void PublicSurface_MongoDb_OnlyClientSessionHandle()
    {
        var assembly = Assembly.Load("Aster.Messaging.Persistence.MongoDb");
        const string allowedType = "MongoDB.Driver.IClientSessionHandle";
        var leaks = ThirdPartySurface(
                assembly,
                t => (t.Namespace ?? string.Empty).StartsWith("MongoDB", StringComparison.Ordinal)
                     || (t.Assembly.GetName().Name ?? string.Empty).StartsWith("MongoDB", StringComparison.Ordinal))
            .Where(t => !string.Equals(t.FullName, allowedType, StringComparison.Ordinal))
            .ToArray();

        Assert.True(leaks.Length == 0, $"MongoDb package may expose only {allowedType}: " + string.Join(", ", leaks.Select(t => t.FullName)));
    }

    [Fact]
    public void BenchmarkPackages_AppearOnlyUnderBenchmarks()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var offenders = new List<string>();

        foreach (var path in AllProjects())
        {
            var rel = Path.GetRelativePath(root, path).Replace('\\', '/');
            if (rel.StartsWith("tests/Benchmarks/", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var name = Path.GetFileNameWithoutExtension(path);
            var packages = string.Equals(name, "Aster.Architecture.Tests", StringComparison.OrdinalIgnoreCase)
                ? DirectPackages(path)
                : DirectAndRestoredPackages(path);

            foreach (var id in packages)
            {
                if (BenchmarkOnlyPackagePrefixes.Any(p => id.StartsWith(p, StringComparison.OrdinalIgnoreCase)))
                {
                    offenders.Add($"{name}: {id}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "Benchmark packages leaked outside tests/Benchmarks/: " + string.Join(", ", offenders.Distinct(StringComparer.Ordinal)));
    }

    [Fact]
    public void Wolverine_OnlyInFrameworksAndColdStart()
    {
        var offenders = new List<string>();

        foreach (var path in AllProjects())
        {
            var name = Path.GetFileNameWithoutExtension(path);
            if (name is "Aster.Benchmarks.Frameworks" or "Aster.Benchmarks.ColdStart")
            {
                continue;
            }

            var packages = string.Equals(name, "Aster.Architecture.Tests", StringComparison.OrdinalIgnoreCase)
                ? DirectPackages(path)
                : DirectAndRestoredPackages(path);

            foreach (var id in packages)
            {
                if (id.StartsWith("WolverineFx", StringComparison.OrdinalIgnoreCase))
                {
                    offenders.Add($"{name}: {id}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "WolverineFx packages may only appear in Frameworks and ColdStart: " + string.Join(", ", offenders.Distinct(StringComparer.Ordinal)));
    }

    [Fact]
    public void MassTransit_RestoredMajorIs8()
    {
        var offenders = new List<string>();
        var foundAny = false;

        foreach (var path in AllProjects())
        {
            using var json = Assets(path);
            if (json is null)
            {
                continue;
            }

            var name = Path.GetFileNameWithoutExtension(path);
            foreach (var lib in json.RootElement.GetProperty("libraries").EnumerateObject())
            {
                var parts = lib.Name.Split('/', 2);
                var id = parts[0];
                if (!id.Equals("MassTransit", StringComparison.OrdinalIgnoreCase)
                    && !id.StartsWith("MassTransit.", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                foundAny = true;
                var version = parts.Length > 1 ? parts[1] : string.Empty;
                var majorText = version.Split('.')[0];
                if (!int.TryParse(majorText, out var major) || major != 8)
                {
                    offenders.Add($"{name}: {lib.Name} (major {majorText}, expected 8 — v9+ commercial is forbidden)");
                }
            }
        }

        Assert.True(foundAny, "Expected MassTransit 8.x in benchmark project assets.");
        Assert.True(offenders.Count == 0, string.Join(Environment.NewLine, offenders));
    }

    [Fact]
    public void Mediator_ComparisonHasNoIterationSetup()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var config = new DirectoryInfo(Path.GetDirectoryName(typeof(Phase10BoundaryTests).Assembly.Location)!).Parent?.Name ?? "Release";

        var benchmarkProjects = new[]
        {
            "tests/Benchmarks/Aster.Benchmarks.Comparison/Aster.Benchmarks.Comparison.csproj",
            "tests/Benchmarks/Aster.Benchmarks.Comparison.Foundatio/Aster.Benchmarks.Comparison.Foundatio.csproj",
            "tests/Benchmarks/Aster.Benchmarks.Frameworks/Aster.Benchmarks.Frameworks.csproj",
        };

        var violations = new List<string>();
        foreach (var relProj in benchmarkProjects)
        {
            var projDir = Path.GetDirectoryName(Path.Combine(root, relProj))!;
            var asmName = Path.GetFileNameWithoutExtension(relProj);
            var dllPath = ResolveBenchmarkDll(projDir, asmName, config);
            Assert.True(File.Exists(dllPath), $"Missing built benchmark assembly '{dllPath}'. Build Aster.slnx first.");

            using var stream = File.OpenRead(dllPath);
            using var pe = new PEReader(stream);
            var reader = pe.GetMetadataReader();

            foreach (var typeHandle in reader.TypeDefinitions)
            {
                var typeDef = reader.GetTypeDefinition(typeHandle);
                var typeName = reader.GetString(typeDef.Name);
                var typeNs = reader.GetString(typeDef.Namespace);
                var fullTypeName = string.IsNullOrEmpty(typeNs) ? typeName : $"{typeNs}.{typeName}";

                foreach (var methodHandle in typeDef.GetMethods())
                {
                    var methodDef = reader.GetMethodDefinition(methodHandle);
                    var methodName = reader.GetString(methodDef.Name);

                    foreach (var attrHandle in methodDef.GetCustomAttributes())
                    {
                        var attrTypeName = ResolveAttributeTypeName(reader, attrHandle);
                        if (attrTypeName is "BenchmarkDotNet.Attributes.IterationSetupAttribute"
                            or "BenchmarkDotNet.Attributes.IterationCleanupAttribute")
                        {
                            violations.Add($"{asmName}: {fullTypeName}.{methodName} has [{attrTypeName}]");
                        }
                    }
                }
            }
        }

        Assert.True(violations.Count == 0, "Mediator comparison benchmarks must not use [IterationSetup] or [IterationCleanup] (ADR-024): " + string.Join("; ", violations));
    }

    [Fact]
    public void MongoDb_NoGlobalBsonRegistration()
    {
        var mongoDir = Path.Combine(ProjectDependencyTests.RepoRoot(), "src", "Messaging", "Aster.Messaging.Persistence.MongoDb");
        Assert.True(Directory.Exists(mongoDir), $"Missing directory {mongoDir}");

        var forbiddenCalls = new[] { "BsonSerializer.Register", "BsonClassMap.Register", "ConventionRegistry.Register" };
        var offenders = new List<string>();

        foreach (var file in Directory.GetFiles(mongoDir, "*.cs", SearchOption.AllDirectories))
        {
            if (file.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar).Any(s => s is "bin" or "obj"))
            {
                continue;
            }

            var content = File.ReadAllText(file);
            foreach (var call in forbiddenCalls)
            {
                if (content.Contains(call, StringComparison.Ordinal))
                {
                    offenders.Add($"{Path.GetFileName(file)}: {call}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "MongoDb package must not register global BSON serializers or class maps: " + string.Join(", ", offenders));
    }

    [Fact]
    public void MapsterGenerated_HeaderMatchesCpm()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var propsDoc = XDocument.Load(Path.Combine(root, "Directory.Packages.props"));
        var mapsterVersion = propsDoc.Descendants("PackageVersion")
            .FirstOrDefault(e => string.Equals(e.Attribute("Include")?.Value, "Mapster", StringComparison.OrdinalIgnoreCase))
            ?.Attribute("Version")?.Value;
        Assert.False(string.IsNullOrWhiteSpace(mapsterVersion), "Directory.Packages.props must declare Mapster version.");

        var toolsPath = Path.Combine(root, ".config", "dotnet-tools.json");
        Assert.True(File.Exists(toolsPath), "Missing .config/dotnet-tools.json");
        using var toolsJson = JsonDocument.Parse(File.ReadAllText(toolsPath));
        var toolVersion = toolsJson.RootElement
            .GetProperty("tools")
            .GetProperty("mapster.tool")
            .GetProperty("version")
            .GetString();
        Assert.Equal(mapsterVersion, toolVersion);

        var genDir = Path.Combine(root, "tests", "Benchmarks", "Aster.Benchmarks.MappingModels", "MapsterGenerated");
        if (!Directory.Exists(genDir))
        {
            return;
        }

        var expectedPrefix = $"// <auto-generated> Mapster.Tool {mapsterVersion};";
        var generatedFiles = Directory.GetFiles(genDir, "*.g.cs", SearchOption.AllDirectories);
        var bad = new List<string>();
        foreach (var file in generatedFiles)
        {
            var firstLine = File.ReadLines(file).FirstOrDefault() ?? string.Empty;
            if (!firstLine.StartsWith(expectedPrefix, StringComparison.Ordinal))
            {
                bad.Add($"{Path.GetFileName(file)}: expected header starting with '{expectedPrefix}', found '{firstLine}'");
            }
        }

        Assert.True(bad.Count == 0, string.Join(Environment.NewLine, bad));
    }

    [Fact]
    public void Testcontainers_OnlyUnderIntegrationLoadShared()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var offenders = new List<string>();

        foreach (var path in AllProjects())
        {
            var rel = Path.GetRelativePath(root, path).Replace('\\', '/');
            if (rel.StartsWith("tests/Integration/", StringComparison.OrdinalIgnoreCase)
                || rel.StartsWith("tests/Load/", StringComparison.OrdinalIgnoreCase)
                || rel.StartsWith("tests/Shared/", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var name = Path.GetFileNameWithoutExtension(path);
            var packages = string.Equals(name, "Aster.Architecture.Tests", StringComparison.OrdinalIgnoreCase)
                ? DirectPackages(path)
                : DirectAndRestoredPackages(path);

            foreach (var id in packages)
            {
                if (id.StartsWith("Testcontainers", StringComparison.OrdinalIgnoreCase))
                {
                    offenders.Add($"{name}: {id}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "Testcontainers packages may only appear under tests/Integration, tests/Load, or tests/Shared: " + string.Join(", ", offenders.Distinct(StringComparer.Ordinal)));
    }

    [Fact]
    public void AdapterPackages_AppearOnlyInOwningPackageTestsAndHarness()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var offenders = new List<string>();

        foreach (var path in AllProjects())
        {
            var rel = Path.GetRelativePath(root, path).Replace('\\', '/');
            var name = Path.GetFileNameWithoutExtension(path);
            var isLoadHarness = rel.StartsWith("tests/Load/", StringComparison.OrdinalIgnoreCase);

            var packages = string.Equals(name, "Aster.Architecture.Tests", StringComparison.OrdinalIgnoreCase)
                ? DirectPackages(path)
                : DirectAndRestoredPackages(path);

            foreach (var id in packages)
            {
                if (id.StartsWith("Npgsql", StringComparison.OrdinalIgnoreCase)
                    && !(name is "Aster.Messaging.Persistence.PostgreSql"
                        or "Aster.Messaging.Persistence.PostgreSql.Tests"
                        or "Aster.Messaging.Persistence.PostgreSql.IntegrationTests"
                        or "Aster.Messaging.Migrations.Design"
                        || isLoadHarness))
                {
                    offenders.Add($"{name}: {id}");
                }

                if (id.StartsWith("MongoDB.", StringComparison.OrdinalIgnoreCase)
                    && !(name is "Aster.Messaging.Persistence.MongoDb"
                        or "Aster.Messaging.Persistence.MongoDb.Tests"
                        or "Aster.Messaging.Persistence.MongoDb.IntegrationTests"
                        || isLoadHarness))
                {
                    offenders.Add($"{name}: {id}");
                }

                if (id.StartsWith("StackExchange.Redis", StringComparison.OrdinalIgnoreCase)
                    && !(name is "Aster.Messaging.Transport.Redis"
                        or "Aster.Messaging.Transport.Redis.Tests"
                        or "Aster.Messaging.Transport.Redis.IntegrationTests"
                        || isLoadHarness))
                {
                    offenders.Add($"{name}: {id}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "Adapter driver packages leaked outside owning package/tests/harness: " + string.Join(", ", offenders.Distinct(StringComparer.Ordinal)));
    }

    [Fact]
    public void NewtonsoftJson_AppearsOnlyInSerializationAdapterAndItsTests()
    {
        var offenders = new List<string>();

        foreach (var path in AllProjects())
        {
            var name = Path.GetFileNameWithoutExtension(path);
            if (name is "Aster.Messaging.Serialization.NewtonsoftJson"
                or "Aster.Messaging.Serialization.NewtonsoftJson.Tests")
            {
                continue;
            }

            // Aster.Architecture.Tests references every src/ assembly via ProjectReference for reflection checks,
            // and Aster.Messaging.Migrations.Design pulls Microsoft.EntityFrameworkCore.Design (PrivateAssets="all")
            // which transitively depends on Newtonsoft.Json.
            var packages = name is "Aster.Architecture.Tests" or "Aster.Messaging.Migrations.Design"
                ? DirectPackages(path)
                : DirectAndRestoredPackages(path);

            foreach (var id in packages)
            {
                if (id.StartsWith("Newtonsoft.Json", StringComparison.OrdinalIgnoreCase))
                {
                    offenders.Add($"{name}: {id}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "Newtonsoft.Json leaked outside serialization adapter and its tests: " + string.Join(", ", offenders.Distinct(StringComparer.Ordinal)));
    }

    private static string ResolveBenchmarkDll(string projDir, string asmName, string preferredConfig)
    {
        var preferred = Path.Combine(projDir, "bin", preferredConfig, "net10.0", $"{asmName}.dll");
        if (File.Exists(preferred))
        {
            return preferred;
        }

        var release = Path.Combine(projDir, "bin", "Release", "net10.0", $"{asmName}.dll");
        if (File.Exists(release))
        {
            return release;
        }

        return Path.Combine(projDir, "bin", "Debug", "net10.0", $"{asmName}.dll");
    }

    private static string? ResolveAttributeTypeName(MetadataReader reader, CustomAttributeHandle attrHandle)
    {
        var attr = reader.GetCustomAttribute(attrHandle);
        if (attr.Constructor.Kind == HandleKind.MemberReference)
        {
            var memberRef = reader.GetMemberReference((MemberReferenceHandle)attr.Constructor);
            if (memberRef.Parent.Kind == HandleKind.TypeReference)
            {
                var typeRef = reader.GetTypeReference((TypeReferenceHandle)memberRef.Parent);
                var ns = reader.GetString(typeRef.Namespace);
                var name = reader.GetString(typeRef.Name);
                return string.IsNullOrEmpty(ns) ? name : $"{ns}.{name}";
            }
        }
        else if (attr.Constructor.Kind == HandleKind.MethodDefinition)
        {
            var ctorDef = reader.GetMethodDefinition((MethodDefinitionHandle)attr.Constructor);
            var declaringType = reader.GetTypeDefinition(ctorDef.GetDeclaringType());
            var ns = reader.GetString(declaringType.Namespace);
            var name = reader.GetString(declaringType.Name);
            return string.IsNullOrEmpty(ns) ? name : $"{ns}.{name}";
        }

        return null;
    }

    private static IEnumerable<Type> ThirdPartySurface(Assembly assembly, Func<Type, bool> isThirdParty) =>
        assembly.GetExportedTypes()
            .SelectMany(PackageBoundaryTests.PublicSignatureTypes)
            .Where(t => !t.IsGenericParameter && t.Assembly != assembly && isThirdParty(t))
            .Distinct();

    private static string[] AllProjects()
    {
        var root = ProjectDependencyTests.RepoRoot();
        return Directory.GetFiles(root, "*.csproj", SearchOption.AllDirectories)
            .Where(p => !p.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar).Any(s => s is "bin" or "obj" or "artifacts" or "BenchmarkDotNet.Artifacts"))
            .ToArray();
    }

    private static string[] DirectPackages(string projectPath) =>
        XDocument.Load(projectPath).Descendants("PackageReference")
            .Select(e => e.Attribute("Include")?.Value ?? e.Attribute("Update")?.Value)
            .OfType<string>()
            .ToArray();

    private static string[] DirectAndRestoredPackages(string projectPath)
    {
        var direct = DirectPackages(projectPath);

        using var json = Assets(projectPath);
        if (json is null)
        {
            return direct;
        }

        var restored = json.RootElement.GetProperty("libraries").EnumerateObject()
            .Select(l => l.Name.Split('/')[0]);

        return direct.Concat(restored).ToArray();
    }

    private static JsonDocument? Assets(string projectPath)
    {
        var assets = Path.Combine(Path.GetDirectoryName(projectPath)!, "obj", "project.assets.json");
        return File.Exists(assets) ? JsonDocument.Parse(File.ReadAllText(assets)) : null;
    }
}
