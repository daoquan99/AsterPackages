using System.Reflection;
using System.Runtime.Loader;
using Microsoft.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.SourceGenerator.Tests;

/// <summary>
/// Fix round 1 (security P1): types that are <c>internal</c> / <c>protected internal</c> in ANOTHER assembly (no
/// InternalsVisibleTo) must not be emitted into generated code. The handler must be classified as inaccessible
/// (ASTER1002), no module is generated, and the runtime reflection path still registers and dispatches the handler.
/// </summary>
public sealed class CrossAssemblyAccessibilityTests
{
    private const string LibB = Fixtures.Usings + """
        namespace LibB
        {
            internal sealed class InternalReq : IRequest<int>
            {
            }

            public class BaseHandler : IRequestHandler<InternalReq, int>
            {
                Task<int> IRequestHandler<InternalReq, int>.Handle(InternalReq request, CancellationToken ct) => Task.FromResult(41);
            }

            public class Outer
            {
                protected internal sealed class ProtectedInternalReq : IRequest<int>
                {
                }
            }

            public class ProtectedInternalBaseHandler : IRequestHandler<Outer.ProtectedInternalReq, int>
            {
                Task<int> IRequestHandler<Outer.ProtectedInternalReq, int>.Handle(Outer.ProtectedInternalReq request, CancellationToken ct) => Task.FromResult(43);
            }

            public sealed class PublicNotification : INotification
            {
            }

            internal sealed class InternalPayload
            {
            }

            public sealed class Envelope<T> : INotification
            {
            }

            public class EnvelopeBaseHandler : INotificationHandler<Envelope<InternalPayload[]>>
            {
                Task INotificationHandler<Envelope<InternalPayload[]>>.Handle(Envelope<InternalPayload[]> notification, CancellationToken ct) => Task.CompletedTask;
            }
        }
        """;

    public static TheoryData<string, string, string, int> Cases => new()
    {
        { "AppInternal", "public sealed class DerivedHandler : LibB.BaseHandler { }", "LibB.InternalReq", 41 },
        { "AppProtectedInternal", "public sealed class DerivedHandler : LibB.ProtectedInternalBaseHandler { }", "LibB.Outer+ProtectedInternalReq", 43 },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task InternalTypeOfOtherAssembly_ASTER1002_NoUncompilableCode_ReflectionPathStillDispatches(
        string appName,
        string handlerDeclaration,
        string requestMetadataName,
        int expected)
    {
        var libImage = Emit(GeneratorHarness.CreateCompilation([LibB], assemblyName: "LibB"));
        var app = GeneratorHarness.CreateCompilation(
            [Fixtures.Usings + "namespace AppA\n{\n    " + handlerDeclaration + "\n}\n"],
            assemblyName: appName)
            .AddReferences(MetadataReference.CreateFromImage(libImage));
        Assert.Empty(app.GetDiagnostics().Where(static d => d.Severity >= DiagnosticSeverity.Warning));

        var (result, output, _) = GeneratorHarness.Run(app);

        var diagnostic = Assert.Single(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Equal("ASTER1002", diagnostic.Id);
        Assert.Contains("AppA.DerivedHandler", diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal);
        Assert.Empty(result.GeneratedTrees);
        Assert.Empty(output.GetDiagnostics().Where(static d => d.Severity >= DiagnosticSeverity.Warning));
        var appImage = Emit((Microsoft.CodeAnalysis.CSharp.CSharpCompilation)output);

        // Runtime: the app assembly has no module, so both settings use reflection and dispatch the handler.
        var context = new FixtureLoadContext(new Dictionary<string, byte[]> { ["LibB"] = libImage });
        try
        {
            var appAssembly = context.LoadFromStream(new MemoryStream(appImage));
            var libAssembly = context.LoadFromAssemblyName(new AssemblyName("LibB"));
            Assert.Null(appAssembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>());
            var requestType = libAssembly.GetType(requestMetadataName, throwOnError: true)!;

            foreach (var useGenerated in new[] { true, false })
            {
                var services = new ServiceCollection();
                services.AddAsterMediator(o =>
                {
                    o.UseGeneratedRegistrations = useGenerated;
                    o.RegisterServicesFromAssembly(appAssembly);
                });
                var sender = new MinimalServiceProvider(services).GetRequiredService<ISender>();
                var request = (IRequest<int>)Activator.CreateInstance(requestType, nonPublic: true)!;

                Assert.Equal(expected, await sender.Send(request));
            }
        }
        finally
        {
            context.Unload();
        }
    }

    [Fact]
    public void InternalTypeOfOtherAssembly_InsideArrayAndGenericArgument_ASTER1002()
    {
        var libImage = Emit(GeneratorHarness.CreateCompilation([LibB], assemblyName: "LibB"));
        var app = GeneratorHarness.CreateCompilation(
            [Fixtures.Usings + "namespace AppA\n{\n    public sealed class DerivedHandler : LibB.EnvelopeBaseHandler { }\n}\n"],
            assemblyName: "AppEnvelope")
            .AddReferences(MetadataReference.CreateFromImage(libImage));

        var (result, output, _) = GeneratorHarness.Run(app);

        Assert.Equal("ASTER1002", Assert.Single(GeneratorHarness.GeneratorDiagnostics(result)).Id);
        Assert.Empty(result.GeneratedTrees);
        Assert.Empty(output.GetDiagnostics().Where(static d => d.Severity >= DiagnosticSeverity.Warning));
    }

    [Fact]
    public void PublicTypesOfOtherAssembly_ModuleGenerated_Compiles()
    {
        var libImage = Emit(GeneratorHarness.CreateCompilation([LibB], assemblyName: "LibB"));
        var app = GeneratorHarness.CreateCompilation(
            [Fixtures.Usings + """
                namespace AppA
                {
                    public sealed class PublicHandler : INotificationHandler<LibB.PublicNotification>
                    {
                        public Task Handle(LibB.PublicNotification notification, CancellationToken ct) => Task.CompletedTask;
                    }
                }
                """],
            assemblyName: "AppPublic")
            .AddReferences(MetadataReference.CreateFromImage(libImage));

        var (result, output, _) = GeneratorHarness.Run(app);

        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Contains(
            "registrar.AddNotificationHandler<global::LibB.PublicNotification, global::AppA.PublicHandler>();",
            GeneratorHarness.GeneratedSource(result),
            StringComparison.Ordinal);
        Assert.Empty(output.GetDiagnostics().Where(static d => d.Severity >= DiagnosticSeverity.Warning));
    }

    private static byte[] Emit(Microsoft.CodeAnalysis.CSharp.CSharpCompilation compilation)
    {
        using var stream = new MemoryStream();
        var emit = compilation.Emit(stream);
        Assert.True(emit.Success, string.Join(Environment.NewLine, emit.Diagnostics));
        return stream.ToArray();
    }

    private sealed class FixtureLoadContext(Dictionary<string, byte[]> images) : AssemblyLoadContext(isCollectible: true)
    {
        protected override Assembly? Load(AssemblyName assemblyName) =>
            assemblyName.Name is { } name && images.TryGetValue(name, out var image)
                ? LoadFromStream(new MemoryStream(image))
                : null;
    }

    /// <summary>
    /// Tiny resolver over <see cref="IServiceCollection"/> (this test project only references the DI abstractions):
    /// singletons/scoped cached per provider, constructor injection with the greediest public constructor.
    /// </summary>
    private sealed class MinimalServiceProvider(IServiceCollection services) : IServiceProvider
    {
        private readonly Dictionary<Type, object> _cache = [];

        public object? GetService(Type serviceType)
        {
            if (serviceType == typeof(IServiceProvider))
            {
                return this;
            }

            ServiceDescriptor? descriptor = null;
            foreach (var candidate in services)
            {
                if (candidate.ServiceType == serviceType)
                {
                    descriptor = candidate;
                }
            }

            if (descriptor is null)
            {
                return null;
            }

            if (descriptor.Lifetime != ServiceLifetime.Transient && _cache.TryGetValue(serviceType, out var cached))
            {
                return cached;
            }

            var instance = descriptor.ImplementationInstance
                ?? descriptor.ImplementationFactory?.Invoke(this)
                ?? Create(descriptor.ImplementationType!);
            if (descriptor.Lifetime != ServiceLifetime.Transient)
            {
                _cache[serviceType] = instance;
            }

            return instance;
        }

        private object Create(Type type)
        {
            var ctor = type.GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
                .OrderByDescending(static c => c.GetParameters().Length)
                .First();
            var args = ctor.GetParameters()
                .Select(p => GetService(p.ParameterType) ?? throw new InvalidOperationException($"Cannot resolve {p.ParameterType}."))
                .ToArray();
            return ctor.Invoke(args);
        }
    }
}
