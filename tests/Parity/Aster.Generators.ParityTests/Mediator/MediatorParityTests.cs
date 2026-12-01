using System.Reflection;
using System.Reflection.Emit;
using Aster.Mediator;
using Aster.Mediator.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Generators.ParityTests.Mediator;

/// <summary>
/// Generated registration (module emitted by Aster.Mediator.SourceGenerator into this assembly) versus reflection
/// scanning of the same assembly (test-plan-p6-p9 §5.4, §R1 Q3). Both paths must produce the same registry, dispatch
/// order and exceptions; the generated path must not scan types nor use MakeGenericType for dispatchers.
/// </summary>
public sealed class MediatorParityTests
{
    private static readonly Assembly FixtureAssembly = typeof(ParityPing).Assembly;

    private sealed class PathContext(ServiceProvider provider, AsterMediatorOptions options, ParityLog log) : IAsyncDisposable
    {
        public ServiceProvider Provider { get; } = provider;

        public AsterMediatorOptions Options { get; } = options;

        public ParityLog Log { get; } = log;

        public MediatorRegistry Registry => Provider.GetRequiredService<MediatorRegistry>();

        public MediatorDispatchCache Cache => Provider.GetRequiredService<MediatorDispatchCache>();

        public ValueTask DisposeAsync() => Provider.DisposeAsync();
    }

    private static PathContext Build(bool generated, Action<AsterMediatorOptions>? configure = null, IServiceCollection? services = null)
    {
        services ??= new ServiceCollection();
        var log = new ParityLog();
        services.AddSingleton(log);
        AsterMediatorOptions? captured = null;
        services.AddAsterMediator(o =>
        {
            o.UseGeneratedRegistrations = generated;
            o.RegisterServicesFromAssembly(FixtureAssembly);
            configure?.Invoke(o);
            captured = o;
        });
        return new PathContext(services.BuildServiceProvider(), captured!, log);
    }

    [Fact]
    public void FixtureAssembly_CarriesGeneratedModule()
    {
        var attribute = FixtureAssembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>();

        Assert.NotNull(attribute);
        Assert.StartsWith("AsterMediatorModule_", attribute.ModuleType.Name, StringComparison.Ordinal);
        Assert.Equal("Aster.Mediator.Generated", attribute.ModuleType.Namespace);
        var module = (IAsterGeneratedMediatorModule)Activator.CreateInstance(attribute.ModuleType)!;
        Assert.Equal(1, module.ContractVersion);
    }

    [Fact]
    public async Task Parity_RequestHandlerSet()
    {
        var runtimeServices = new ServiceCollection();
        var generatedServices = new ServiceCollection();
        await using var runtime = Build(generated: false, services: runtimeServices);
        await using var generated = Build(generated: true, services: generatedServices);

        Assert.Equal(1, runtime.Options.ReflectionScanCount);
        Assert.Equal(0, runtime.Options.GeneratedModuleUseCount);
        Assert.Equal(0, generated.Options.ReflectionScanCount);
        Assert.Equal(1, generated.Options.GeneratedModuleUseCount);

        Assert.Equal(Describe(runtime.Registry.RequestHandlers), Describe(generated.Registry.RequestHandlers));
        Assert.Contains($"{typeof(ParityBox<int>).FullName}|{typeof(List<int>).FullName}=>{typeof(ParityIntBoxHandler).FullName}", Describe(generated.Registry.RequestHandlers));

        // Same DI registrations in the same order (handler concrete types, lifetimes).
        Assert.Equal(DescribeServices(runtimeServices), DescribeServices(generatedServices));

        using var runtimeScope = runtime.Provider.CreateScope();
        using var generatedScope = generated.Provider.CreateScope();
        var runtimeSender = runtimeScope.ServiceProvider.GetRequiredService<ISender>();
        var generatedSender = generatedScope.ServiceProvider.GetRequiredService<ISender>();

        Assert.Equal(await runtimeSender.Send(new ParityPing(1)), await generatedSender.Send(new ParityPing(1)));
        Assert.Equal(await runtimeSender.Send(new ParityBox<int>(5)), await generatedSender.Send(new ParityBox<int>(5)));
        Assert.Equal(await runtimeSender.Send(new ParityVoid()), await generatedSender.Send(new ParityVoid()));

        Assert.True(runtime.Cache.MakeGenericTypeCount > 0);
        Assert.Equal(0, generated.Cache.MakeGenericTypeCount);
    }

    [Fact]
    public async Task Parity_NotificationOrder_RuntimeFullNameSort()
    {
        await using var runtime = Build(generated: false);
        await using var generated = Build(generated: true);

        Assert.Equal(DescribeNotifications(runtime.Registry), DescribeNotifications(generated.Registry));
        Assert.All(generated.Registry.NotificationHandlers.ToArray(), static r => Assert.NotNull(r.InvokerFactories));

        using (var scope = runtime.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<IPublisher>().Publish(new ParityEvent(1));
            await scope.ServiceProvider.GetRequiredService<IPublisher>().Publish(new ParityEnvelope<int>(1));
        }

        using (var scope = generated.Provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<IPublisher>().Publish(new ParityEvent(1));
            await scope.ServiceProvider.GetRequiredService<IPublisher>().Publish(new ParityEnvelope<int>(1));
        }

        Assert.Equal(runtime.Log.Entries, generated.Log.Entries);
        Assert.Equal(0, generated.Cache.MakeGenericTypeCount);

        // Independent oracle: handlers in ordinal FullName order (nested '+', global namespace, Ahandler vs AHandler),
        // and the most specific interface chosen for ZParityEventDualHandler.
        var expectedEventOrder = new[]
            {
                typeof(Ahandler), typeof(AHandler), typeof(BaseOnlyParityHandler), typeof(ParityNotificationOuter.NestedHandler),
                typeof(ZParityEventDualHandler), typeof(GlobalNamespaceParityHandler),
            }
            .OrderBy(static t => t.FullName, StringComparer.Ordinal)
            .Select(static t => t == typeof(ZParityEventDualHandler) ? t.FullName + ":derived" : t.FullName!)
            .Append(typeof(ParityEnvelopeIntHandler).FullName!)
            .ToArray();
        Assert.Equal(expectedEventOrder, generated.Log.Entries);
        Assert.True(
            StringComparer.Ordinal.Compare(typeof(AHandler).FullName, typeof(Ahandler).FullName) < 0,
            "Fixture must exercise an ordinal (not culture) case difference.");
    }

    [Theory]
    [InlineData(NotificationPublishStrategy.Sequential)]
    [InlineData(NotificationPublishStrategy.Parallel)]
    public async Task Parity_PublishStrategies_SameHandlersInvoked(NotificationPublishStrategy strategy)
    {
        await using var runtime = Build(generated: false, o => o.NotificationPublishStrategy = strategy);
        await using var generated = Build(generated: true, o => o.NotificationPublishStrategy = strategy);

        foreach (var path in new[] { runtime, generated })
        {
            using var scope = path.Provider.CreateScope();
            await scope.ServiceProvider.GetRequiredService<IPublisher>().Publish(new ParityEvent(2));
        }

        Assert.Equal(runtime.Log.Entries.Order(StringComparer.Ordinal), generated.Log.Entries.Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task Parity_BehaviorOrder()
    {
        static void Configure(AsterMediatorOptions o) => o
            .AddOpenBehavior(typeof(ParityOuterBehavior<,>))
            .AddBehavior<ParityPingClosedBehavior>()
            .AddOpenBehavior(typeof(ParityInnerBehavior<,>));

        await using var runtime = Build(generated: false, Configure);
        await using var generated = Build(generated: true, Configure);

        foreach (var path in new[] { runtime, generated })
        {
            using var scope = path.Provider.CreateScope();
            var sender = scope.ServiceProvider.GetRequiredService<ISender>();
            Assert.Equal(2, await sender.Send(new ParityPing(1)));
            Assert.Equal([3], await sender.Send(new ParityBox<int>(3)));
        }

        string[] expected =
        [
            "before:outer", "before:closed", "before:inner", "handler:ParityPingHandler", "after:inner", "after:closed", "after:outer",
            "before:outer", "before:inner", "after:inner", "after:outer",
        ];
        Assert.Equal(expected, runtime.Log.Entries);
        Assert.Equal(runtime.Log.Entries, generated.Log.Entries);
        Assert.Equal(0, generated.Cache.MakeGenericTypeCount);
    }

    [Fact]
    public async Task Parity_NullabilityVariantHandlers_SingleRegistration_SameDispatch()
    {
        await using var runtime = Build(generated: false);
        await using var generated = Build(generated: true);
        Assert.Equal(1, generated.Options.GeneratedModuleUseCount);

        var key = (typeof(NullabilityVariantReq), typeof(string));
        Assert.Equal(typeof(NullabilityVariantHandler), runtime.Registry.RequestHandlers[key]);
        Assert.Equal(typeof(NullabilityVariantHandler), generated.Registry.RequestHandlers[key]);
        Assert.Equal(
            DescribeNotifications(runtime.Registry).Where(static d => d.Contains("NullabilityVariant", StringComparison.Ordinal)),
            DescribeNotifications(generated.Registry).Where(static d => d.Contains("NullabilityVariant", StringComparison.Ordinal)));

        var responses = new List<string?>();
        foreach (var path in new[] { runtime, generated })
        {
            using var scope = path.Provider.CreateScope();
            responses.Add(await scope.ServiceProvider.GetRequiredService<ISender>().Send(new NullabilityVariantReq(5)));
            await scope.ServiceProvider.GetRequiredService<IPublisher>().Publish(new NullabilityVariantEnvelope<string>("x"));
        }

        Assert.Equal(responses[0], responses[1]);
        Assert.NotNull(responses[0]);
        Assert.Equal(runtime.Log.Entries, generated.Log.Entries);
        Assert.Single(generated.Log.Entries);
        Assert.Equal(0, generated.Cache.MakeGenericTypeCount);
    }

    [Fact]
    public async Task Parity_Exceptions_MissingHandler()
    {
        var runtimeError = await SendAndCapture(generated: false, static s => s.Send(new ParityOrphan()));
        var generatedError = await SendAndCapture(generated: true, static s => s.Send(new ParityOrphan()));

        AssertSameException(runtimeError, generatedError);
        Assert.StartsWith("No handler registered for request type", generatedError.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Parity_Exceptions_ResponseMismatch()
    {
        var runtimeError = await SendAndCapture(generated: false, static s => s.Send<string>(new ParityMulti()));
        var generatedError = await SendAndCapture(generated: true, static s => s.Send<string>(new ParityMulti()));

        AssertSameException(runtimeError, generatedError);
        Assert.StartsWith("Response type mismatch for request type", generatedError.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Parity_Exceptions_DuplicateHandlerAcrossAssemblies()
    {
        var other = CreateAssemblyWithParityPingHandler();

        Exception Capture(bool generated, bool otherFirst)
        {
            var services = new ServiceCollection();
            return Assert.Throws<InvalidOperationException>(() => services.AddAsterMediator(o =>
            {
                o.UseGeneratedRegistrations = generated;
                if (otherFirst)
                {
                    o.RegisterServicesFromAssembly(other);
                }

                o.RegisterServicesFromAssembly(FixtureAssembly);
                o.RegisterServicesFromAssembly(other);
            }));
        }

        foreach (var otherFirst in new[] { false, true })
        {
            var runtimeError = Capture(generated: false, otherFirst);
            var generatedError = Capture(generated: true, otherFirst);
            AssertSameException(runtimeError, generatedError);
            Assert.StartsWith("Multiple request handlers registered for request", generatedError.Message, StringComparison.Ordinal);
        }
    }

    private static async Task<Exception> SendAndCapture(bool generated, Func<ISender, Task> send)
    {
        await using var path = Build(generated);
        using var scope = path.Provider.CreateScope();
        return await Assert.ThrowsAnyAsync<Exception>(() => send(scope.ServiceProvider.GetRequiredService<ISender>()));
    }

    private static void AssertSameException(Exception runtime, Exception generated)
    {
        Assert.Equal(runtime.GetType(), generated.GetType());
        Assert.Equal(runtime.Message, generated.Message);
    }

    private static string[] Describe(IReadOnlyDictionary<(Type RequestType, Type ResponseType), Type> handlers) =>
        handlers
            .Select(static kv => $"{kv.Key.RequestType.FullName}|{kv.Key.ResponseType.FullName}=>{kv.Value.FullName}")
            .Order(StringComparer.Ordinal)
            .ToArray();

    private static string[] DescribeNotifications(MediatorRegistry registry) =>
        registry.NotificationHandlers.ToArray()
            .Select(static r => r.HandlerType.FullName + "<=" + string.Join(",", r.DeclaredNotificationTypes.Select(static t => t.FullName)))
            .ToArray();

    private static string[] DescribeServices(IServiceCollection services) =>
        services
            .Select(static d => $"{d.ServiceType.FullName}|{d.ImplementationType?.FullName}|{d.Lifetime}")
            .ToArray();

    private static AssemblyBuilder CreateAssemblyWithParityPingHandler()
    {
        const string name = "Aster.Generators.ParityTests.Dynamic.DuplicatePing";
        var asmBuilder = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName(name), AssemblyBuilderAccess.Run);
        var moduleBuilder = asmBuilder.DefineDynamicModule("Main");
        var handlerInterface = typeof(IRequestHandler<ParityPing, int>);
        var tb = moduleBuilder.DefineType(
            "Dynamic.DuplicateParityPingHandler",
            TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
            typeof(object),
            [handlerInterface]);
        tb.DefineDefaultConstructor(MethodAttributes.Public);
        var handleMethod = handlerInterface.GetMethod(nameof(IRequestHandler<ParityPing, int>.Handle))!;
        var method = tb.DefineMethod(
            handleMethod.Name,
            MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.Final | MethodAttributes.HideBySig | MethodAttributes.NewSlot,
            typeof(Task<int>),
            [typeof(ParityPing), typeof(CancellationToken)]);
        var il = method.GetILGenerator();
        il.Emit(OpCodes.Ldc_I4_0);
        il.Emit(OpCodes.Call, typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(typeof(int)));
        il.Emit(OpCodes.Ret);
        tb.DefineMethodOverride(method, handleMethod);
        tb.CreateType();
        return asmBuilder;
    }
}
