using System.Reflection;
using System.Reflection.Emit;
using Aster.Mediator.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Tests.Generated;

/// <summary>
/// Runtime side of generated registrations (tech-design-p6-p9 §5.3): module discovery, ContractVersion fallback,
/// <see cref="AsterMediatorOptions.UseGeneratedRegistrations"/> opt-out and registrar ordering.
/// </summary>
#pragma warning disable CA1708 // Fixture names differing only by case are the point of the ordinal-sort test.
public sealed class GeneratedModuleRegistrationTests
{
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, Assembly> DynamicAssemblies = new();

    static GeneratedModuleRegistrationTests()
    {
        // Custom-attribute Type arguments are decoded by assembly name; in-memory AssemblyBuilder assemblies are not
        // discoverable by name, so resolve them explicitly (compiled assemblies with a generated module do not need this).
        AppDomain.CurrentDomain.AssemblyResolve += static (_, args) =>
            DynamicAssemblies.TryGetValue(new AssemblyName(args.Name).Name ?? string.Empty, out var asm) ? asm : null;
    }

    // Handler fixtures below are abstract so reflection scans of this test assembly skip them (the duplicate pair would
    // otherwise break every test that scans it); the registrar never instantiates handlers.
    public sealed record GeneratedModuleReq(int Value) : IRequest<int>;

    public sealed record OrderNotification : INotification;

    public sealed record OtherOrderNotification : INotification;

    public abstract class ZetaOrderHandler : INotificationHandler<OrderNotification>
    {
        public abstract Task Handle(OrderNotification notification, CancellationToken ct);
    }

    public abstract class AlphaOrderHandler : INotificationHandler<OrderNotification>, INotificationHandler<OtherOrderNotification>
    {
        public abstract Task Handle(OrderNotification notification, CancellationToken ct);

        public abstract Task Handle(OtherOrderNotification notification, CancellationToken ct);
    }

    public abstract class alphaOrderHandler : INotificationHandler<OrderNotification>
    {
        public abstract Task Handle(OrderNotification notification, CancellationToken ct);
    }

    public sealed record DuplicateKeyReq : IRequest<int>;

    public abstract class DuplicateKeyHandlerB : IRequestHandler<DuplicateKeyReq, int>
    {
        public abstract Task<int> Handle(DuplicateKeyReq request, CancellationToken ct);
    }

    public abstract class DuplicateKeyHandlerA : IRequestHandler<DuplicateKeyReq, int>
    {
        public abstract Task<int> Handle(DuplicateKeyReq request, CancellationToken ct);
    }

    [Fact]
    public async Task ModuleContractVersion1_UsedInsteadOfReflection_NoMakeGenericType()
    {
        var asm = CreateAssembly("Aster.Mediator.Dynamic.GenModuleV1", contractVersion: 1, registerHandler: true);
        AsterMediatorOptions? captured = null;
        await using var provider = Build(asm, o => captured = o);
        var cache = provider.GetRequiredService<MediatorDispatchCache>();
        using var scope = provider.CreateScope();

        var result = await scope.ServiceProvider.GetRequiredService<ISender>().Send(new GeneratedModuleReq(1));

        Assert.Equal(42, result);
        Assert.NotNull(captured);
        Assert.Equal(1, captured.GeneratedModuleUseCount);
        Assert.Equal(0, captured.ReflectionScanCount);
        Assert.Equal(0, cache.MakeGenericTypeCount);
        Assert.Equal(1, cache.WrapperBuildCount);
    }

    [Fact]
    public async Task ModuleThatRegistersNothing_IsTrusted_NoReflectionFallback()
    {
        var asm = CreateAssembly("Aster.Mediator.Dynamic.GenModuleEmpty", contractVersion: 1, registerHandler: false);
        AsterMediatorOptions? captured = null;
        await using var provider = Build(asm, o => captured = o);
        using var scope = provider.CreateScope();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => scope.ServiceProvider.GetRequiredService<ISender>().Send(new GeneratedModuleReq(1)));

        Assert.StartsWith("No handler registered for request type", ex.Message, StringComparison.Ordinal);
        Assert.Equal(1, captured!.GeneratedModuleUseCount);
        Assert.Equal(0, captured.ReflectionScanCount);
    }

    [Fact]
    public async Task ModuleContractVersionOther_FallsBackToReflectionSilently()
    {
        var asm = CreateAssembly("Aster.Mediator.Dynamic.GenModuleV2", contractVersion: 2, registerHandler: false);
        AsterMediatorOptions? captured = null;
        await using var provider = Build(asm, o => captured = o);
        var cache = provider.GetRequiredService<MediatorDispatchCache>();
        using var scope = provider.CreateScope();

        Assert.Equal(42, await scope.ServiceProvider.GetRequiredService<ISender>().Send(new GeneratedModuleReq(1)));
        Assert.Equal(0, captured!.GeneratedModuleUseCount);
        Assert.Equal(1, captured.ReflectionScanCount);
        Assert.Equal(1, cache.MakeGenericTypeCount);
    }

    [Fact]
    public async Task UseGeneratedRegistrationsFalse_IgnoresModule_UsesReflection()
    {
        var asm = CreateAssembly("Aster.Mediator.Dynamic.GenModuleOptOut", contractVersion: 1, registerHandler: false);
        AsterMediatorOptions? captured = null;
        await using var provider = Build(asm, o =>
        {
            o.UseGeneratedRegistrations = false;
            captured = o;
        });
        using var scope = provider.CreateScope();

        Assert.Equal(42, await scope.ServiceProvider.GetRequiredService<ISender>().Send(new GeneratedModuleReq(1)));
        Assert.Equal(0, captured!.GeneratedModuleUseCount);
        Assert.Equal(1, captured.ReflectionScanCount);
    }

    [Fact]
    public void Registrar_SortsHandlersByRuntimeFullName_RegardlessOfCallOrder()
    {
        var registrar = new AsterGeneratedMediatorRegistrar();
        registrar.AddNotificationHandler<OrderNotification, ZetaOrderHandler>();
        registrar.AddNotificationHandler<OtherOrderNotification, AlphaOrderHandler>();
        registrar.AddNotificationHandler<OrderNotification, alphaOrderHandler>();
        registrar.AddNotificationHandler<OrderNotification, AlphaOrderHandler>();

        var notifications = new List<NotificationHandlerRegistration>();
        var concrete = new HashSet<Type>();
        registrar.Apply([], [], notifications, concrete);

        var expectedHandlers = new[] { typeof(ZetaOrderHandler), typeof(AlphaOrderHandler), typeof(alphaOrderHandler) }
            .OrderBy(t => t.FullName, StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(expectedHandlers, notifications.Select(n => n.HandlerType).ToArray());
        Assert.Equal(expectedHandlers, concrete.ToArray());

        var alpha = notifications.Single(n => n.HandlerType == typeof(AlphaOrderHandler));
        var expectedDeclared = new[] { typeof(OrderNotification), typeof(OtherOrderNotification) }
            .OrderBy(t => t.FullName, StringComparer.Ordinal)
            .ToArray();
        Assert.Equal(expectedDeclared, alpha.DeclaredNotificationTypes);
        Assert.NotNull(alpha.InvokerFactories);
        Assert.Equal(2, alpha.InvokerFactories!.Length);
    }

    [Fact]
    public void Registrar_DuplicateRequestKey_ThrowsSameMessageAsReflectionOrder()
    {
        var registrar = new AsterGeneratedMediatorRegistrar();
        registrar.AddRequestHandler<DuplicateKeyReq, int, DuplicateKeyHandlerB>();
        registrar.AddRequestHandler<DuplicateKeyReq, int, DuplicateKeyHandlerA>();

        var ex = Assert.Throws<InvalidOperationException>(() => registrar.Apply([], [], [], []));

        Assert.Equal(
            $"Multiple request handlers registered for request '{typeof(DuplicateKeyReq).FullName}' (response 'System.Int32'): " +
            $"'{typeof(DuplicateKeyHandlerA).FullName}' and '{typeof(DuplicateKeyHandlerB).FullName}'.",
            ex.Message);
    }

    private static ServiceProvider Build(Assembly assembly, Action<AsterMediatorOptions> configure)
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssembly(assembly);
            configure(o);
        });
        return services.BuildServiceProvider();
    }

    private static AssemblyBuilder CreateAssembly(string name, int contractVersion, bool registerHandler)
    {
        var asmBuilder = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName(name), AssemblyBuilderAccess.Run);
        DynamicAssemblies[name] = asmBuilder;
        var moduleBuilder = asmBuilder.DefineDynamicModule("Main");

        // Handler: Task<int> Handle(GeneratedModuleReq, CancellationToken) => Task.FromResult(42)
        var handlerInterface = typeof(IRequestHandler<GeneratedModuleReq, int>);
        var handlerBuilder = moduleBuilder.DefineType(
            "Gen.GeneratedModuleReqHandler",
            TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
            typeof(object),
            [handlerInterface]);
        handlerBuilder.DefineDefaultConstructor(MethodAttributes.Public);
        var handleMethod = handlerInterface.GetMethod(nameof(IRequestHandler<GeneratedModuleReq, int>.Handle))!;
        var handle = handlerBuilder.DefineMethod(
            handleMethod.Name,
            MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.Final | MethodAttributes.HideBySig | MethodAttributes.NewSlot,
            typeof(Task<int>),
            [typeof(GeneratedModuleReq), typeof(CancellationToken)]);
        var il = handle.GetILGenerator();
        il.Emit(OpCodes.Ldc_I4, 42);
        il.Emit(OpCodes.Call, typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(typeof(int)));
        il.Emit(OpCodes.Ret);
        handlerBuilder.DefineMethodOverride(handle, handleMethod);
        var handlerType = handlerBuilder.CreateType();

        // Module: ContractVersion => contractVersion; Register(r) => r.AddRequestHandler<GeneratedModuleReq, int, Handler>() (optional)
        var moduleInterface = typeof(IAsterGeneratedMediatorModule);
        var moduleTypeBuilder = moduleBuilder.DefineType(
            "Gen.AsterMediatorModule_Test",
            TypeAttributes.NotPublic | TypeAttributes.Sealed | TypeAttributes.Class,
            typeof(object),
            [moduleInterface]);
        moduleTypeBuilder.DefineDefaultConstructor(MethodAttributes.Public);

        var versionGetter = moduleInterface.GetProperty(nameof(IAsterGeneratedMediatorModule.ContractVersion))!.GetGetMethod()!;
        var getter = moduleTypeBuilder.DefineMethod(
            versionGetter.Name,
            MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.Final | MethodAttributes.HideBySig | MethodAttributes.NewSlot | MethodAttributes.SpecialName,
            typeof(int),
            Type.EmptyTypes);
        var gil = getter.GetILGenerator();
        gil.Emit(OpCodes.Ldc_I4, contractVersion);
        gil.Emit(OpCodes.Ret);
        moduleTypeBuilder.DefineMethodOverride(getter, versionGetter);

        var registerMethod = moduleInterface.GetMethod(nameof(IAsterGeneratedMediatorModule.Register))!;
        var register = moduleTypeBuilder.DefineMethod(
            registerMethod.Name,
            MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.Final | MethodAttributes.HideBySig | MethodAttributes.NewSlot,
            typeof(void),
            [typeof(AsterGeneratedMediatorRegistrar)]);
        var ril = register.GetILGenerator();
        if (registerHandler)
        {
            var add = typeof(AsterGeneratedMediatorRegistrar)
                .GetMethod(nameof(AsterGeneratedMediatorRegistrar.AddRequestHandler))!
                .MakeGenericMethod(typeof(GeneratedModuleReq), typeof(int), handlerType);
            ril.Emit(OpCodes.Ldarg_1);
            ril.Emit(OpCodes.Callvirt, add);
        }

        ril.Emit(OpCodes.Ret);
        moduleTypeBuilder.DefineMethodOverride(register, registerMethod);
        var moduleType = moduleTypeBuilder.CreateType();

        asmBuilder.SetCustomAttribute(new CustomAttributeBuilder(
            typeof(AsterGeneratedMediatorModuleAttribute).GetConstructor([typeof(Type)])!,
            [moduleType]));
        return asmBuilder;
    }
}
#pragma warning restore CA1708
