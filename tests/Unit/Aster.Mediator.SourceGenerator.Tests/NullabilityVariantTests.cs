using Microsoft.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.SourceGenerator.Tests;

/// <summary>
/// Polish (security P2): a handler that re-implements a handler interface differing only by nullability is ONE runtime
/// interface. It must not raise a false ASTER1001 ("'X' and 'X'"); the module compiles and dispatches.
/// </summary>
public sealed class NullabilityVariantTests
{
    private const string Source = Fixtures.Usings + """
        namespace AppA
        {
            public sealed record NReq(int Value) : IRequest<string?>;

            public abstract class BaseN : IRequestHandler<NReq, string?>
            {
                public abstract Task<string?> Handle(NReq request, CancellationToken ct);
            }

            public sealed class DerivedN : BaseN, IRequestHandler<NReq, string>
            {
                public override Task<string?> Handle(NReq request, CancellationToken ct) => Task.FromResult<string?>("n:" + request.Value);

                Task<string> IRequestHandler<NReq, string>.Handle(NReq request, CancellationToken ct) => Task.FromResult("explicit:" + request.Value);
            }

            public sealed record NEvent<T>(T Value) : INotification;

            public abstract class BaseEventHandler : INotificationHandler<NEvent<string?>>
            {
                public abstract Task Handle(NEvent<string?> notification, CancellationToken ct);
            }

            public sealed class NEventHandler : BaseEventHandler, INotificationHandler<NEvent<string>>
            {
                public static int Calls;

                public override Task Handle(NEvent<string?> notification, CancellationToken ct)
                {
                    Calls++;
                    return Task.CompletedTask;
                }
            }
        }
        """;

    [Fact]
    public async Task HandlerReimplementingNullabilityVariant_NoASTER1001_ModuleCompiles_Dispatches()
    {
        // The fixture itself may carry nullability warnings about the variant interfaces (user code); only the
        // generator's diagnostics and the generated tree are under test here.
        var compilation = GeneratorHarness.CreateCompilation([Source], assemblyName: "AppNullability");
        Assert.Empty(compilation.GetDiagnostics().Where(static d => d.Severity == DiagnosticSeverity.Error && d.DefaultSeverity == DiagnosticSeverity.Error));
        var fixtureDiagnostics = compilation.GetDiagnostics().Select(static d => d.Id).ToHashSet();

        var (result, output, _) = GeneratorHarness.Run(compilation);

        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
        var source = GeneratorHarness.GeneratedSource(result)!;
        Assert.Equal(1, CountOccurrences(source, "registrar.AddRequestHandler<"));
        Assert.Contains("registrar.AddRequestHandler<global::AppA.NReq, string?, global::AppA.DerivedN>();", source, StringComparison.Ordinal);
        Assert.Equal(1, CountOccurrences(source, "registrar.AddNotificationHandler<"));

        var generatedTree = Assert.Single(result.GeneratedTrees);
        var generatedDiagnostics = output.GetDiagnostics()
            .Where(d => d.Location.SourceTree == generatedTree || !fixtureDiagnostics.Contains(d.Id))
            .ToArray();
        Assert.True(generatedDiagnostics.Length == 0, string.Join(Environment.NewLine, generatedDiagnostics.Select(static d => d.ToString())));

        var context = new RuntimeHarness.FixtureLoadContext([]);
        try
        {
            var image = RuntimeHarness.Emit((Microsoft.CodeAnalysis.CSharp.CSharpCompilation)output.WithOptions(
                output.Options.WithGeneralDiagnosticOption(ReportDiagnostic.Default)));
            var assembly = context.LoadFromStream(new MemoryStream(image));
            Assert.NotNull(System.Reflection.CustomAttributeExtensions.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>(assembly));
            var requestType = assembly.GetType("AppA.NReq", throwOnError: true)!;
            var eventType = assembly.GetType("AppA.NEvent`1", throwOnError: true)!.MakeGenericType(typeof(string));
            var handlerType = assembly.GetType("AppA.NEventHandler", throwOnError: true)!;

            var responses = new List<string>();
            foreach (var useGenerated in new[] { true, false })
            {
                var services = new ServiceCollection();
                services.AddAsterMediator(o =>
                {
                    o.UseGeneratedRegistrations = useGenerated;
                    o.RegisterServicesFromAssembly(assembly);
                });
                var mediator = new RuntimeHarness.MinimalServiceProvider(services).GetRequiredService<IMediator>();
                var request = (IRequest<string>)Activator.CreateInstance(requestType, 5)!;
                responses.Add(await mediator.Send(request));
                await mediator.Publish((INotification)Activator.CreateInstance(eventType, "x")!);
            }

            // Both paths dispatch through the single runtime interface and agree; the notification handler runs once per publish.
            Assert.Equal(responses[0], responses[1]);
            Assert.Equal(2, (int)handlerType.GetField("Calls")!.GetValue(null)!);
        }
        finally
        {
            context.Unload();
        }
    }

    private static int CountOccurrences(string text, string value)
    {
        var count = 0;
        for (var i = text.IndexOf(value, StringComparison.Ordinal); i >= 0; i = text.IndexOf(value, i + value.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }
}
