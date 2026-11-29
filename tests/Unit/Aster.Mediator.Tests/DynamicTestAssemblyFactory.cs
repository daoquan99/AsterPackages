using System.Reflection;
using System.Reflection.Emit;

namespace Aster.Mediator.Tests;

internal static class DynamicTestAssemblyFactory
{
    public static Assembly CreateAssemblyWithHandlers(
        string assemblyName,
        IEnumerable<(string TypeName, Type InterfaceType)> handlers)
    {
        var asmBuilder = AssemblyBuilder.DefineDynamicAssembly(
            new AssemblyName(assemblyName),
            AssemblyBuilderAccess.Run);
        var moduleBuilder = asmBuilder.DefineDynamicModule("Main");

        foreach (var (typeName, interfaceType) in handlers)
        {
            DefineStubHandler(moduleBuilder, typeName, interfaceType);
        }

        return asmBuilder;
    }

    public static Assembly CreateAssemblyWithTrackingNotificationHandlers(
        string assemblyName,
        Type notificationType,
        params string[] typeNames)
    {
        var asmBuilder = AssemblyBuilder.DefineDynamicAssembly(
            new AssemblyName(assemblyName),
            AssemblyBuilderAccess.Run);
        var moduleBuilder = asmBuilder.DefineDynamicModule("Main");

        var handlerInterface = typeof(INotificationHandler<>).MakeGenericType(notificationType);
        var handleMethod = handlerInterface.GetMethod(nameof(INotificationHandler<INotification>.Handle))!;
        var logType = typeof(ExecutionLog);
        var recordMethod = logType.GetMethod(nameof(ExecutionLog.Record))!;
        var completedTaskGetter = typeof(Task).GetProperty(nameof(Task.CompletedTask))!.GetGetMethod()!;

        foreach (var typeName in typeNames)
        {
            var tb = moduleBuilder.DefineType(
                typeName,
                TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
                typeof(object),
                [handlerInterface]);

            var logField = tb.DefineField("_log", logType, FieldAttributes.Private | FieldAttributes.InitOnly);

            var ctor = tb.DefineConstructor(
                MethodAttributes.Public,
                CallingConventions.Standard,
                [logType]);
            var ctorIl = ctor.GetILGenerator();
            ctorIl.Emit(OpCodes.Ldarg_0);
            ctorIl.Emit(OpCodes.Call, typeof(object).GetConstructor(Type.EmptyTypes)!);
            ctorIl.Emit(OpCodes.Ldarg_0);
            ctorIl.Emit(OpCodes.Ldarg_1);
            ctorIl.Emit(OpCodes.Stfld, logField);
            ctorIl.Emit(OpCodes.Ret);

            var method = tb.DefineMethod(
                handleMethod.Name,
                MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.Final | MethodAttributes.HideBySig | MethodAttributes.NewSlot,
                handleMethod.ReturnType,
                [notificationType, typeof(CancellationToken)]);
            var il = method.GetILGenerator();
            il.Emit(OpCodes.Ldarg_0);
            il.Emit(OpCodes.Ldfld, logField);
            il.Emit(OpCodes.Ldstr, typeName);
            il.Emit(OpCodes.Callvirt, recordMethod);
            il.Emit(OpCodes.Call, completedTaskGetter);
            il.Emit(OpCodes.Ret);

            tb.DefineMethodOverride(method, handleMethod);
            tb.CreateType();
        }

        return asmBuilder;
    }

    public static Assembly CreateAssemblyWithInstanceIdRequestHandler(
        string assemblyName,
        string typeName,
        Type requestType)
    {
        var asmBuilder = AssemblyBuilder.DefineDynamicAssembly(
            new AssemblyName(assemblyName),
            AssemblyBuilderAccess.Run);
        var moduleBuilder = asmBuilder.DefineDynamicModule("Main");

        var handlerInterface = typeof(IRequestHandler<,>).MakeGenericType(requestType, typeof(Guid));
        var handleMethod = handlerInterface.GetMethod(nameof(IRequestHandler<IRequest<Guid>, Guid>.Handle))!;
        var counterType = typeof(InstanceCreationCounter);
        var incrementMethod = counterType.GetMethod(nameof(InstanceCreationCounter.Increment))!;
        var newGuidMethod = typeof(Guid).GetMethod(nameof(Guid.NewGuid))!;
        var fromResultMethod = typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(typeof(Guid));

        var tb = moduleBuilder.DefineType(
            typeName,
            TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
            typeof(object),
            [handlerInterface]);

        var idField = tb.DefineField("_instanceId", typeof(Guid), FieldAttributes.Private | FieldAttributes.InitOnly);

        var ctor = tb.DefineConstructor(
            MethodAttributes.Public,
            CallingConventions.Standard,
            [counterType]);
        var ctorIl = ctor.GetILGenerator();
        ctorIl.Emit(OpCodes.Ldarg_0);
        ctorIl.Emit(OpCodes.Call, typeof(object).GetConstructor(Type.EmptyTypes)!);
        ctorIl.Emit(OpCodes.Ldarg_1);
        ctorIl.Emit(OpCodes.Callvirt, incrementMethod);
        ctorIl.Emit(OpCodes.Ldarg_0);
        ctorIl.Emit(OpCodes.Call, newGuidMethod);
        ctorIl.Emit(OpCodes.Stfld, idField);
        ctorIl.Emit(OpCodes.Ret);

        var method = tb.DefineMethod(
            handleMethod.Name,
            MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.Final | MethodAttributes.HideBySig | MethodAttributes.NewSlot,
            typeof(Task<Guid>),
            [requestType, typeof(CancellationToken)]);
        var il = method.GetILGenerator();
        il.Emit(OpCodes.Ldarg_0);
        il.Emit(OpCodes.Ldfld, idField);
        il.Emit(OpCodes.Call, fromResultMethod);
        il.Emit(OpCodes.Ret);

        tb.DefineMethodOverride(method, handleMethod);
        tb.CreateType();

        return asmBuilder;
    }

    private static void DefineStubHandler(ModuleBuilder moduleBuilder, string typeName, Type interfaceType)
    {
        var tb = moduleBuilder.DefineType(
            typeName,
            TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
            typeof(object),
            [interfaceType]);

        tb.DefineDefaultConstructor(MethodAttributes.Public);

        foreach (var iface in interfaceType.GetInterfaces().Append(interfaceType).Distinct())
        {
            foreach (var ifaceMethod in iface.GetMethods())
            {
                var paramTypes = ifaceMethod.GetParameters().Select(p => p.ParameterType).ToArray();
                var method = tb.DefineMethod(
                    ifaceMethod.Name,
                    MethodAttributes.Public | MethodAttributes.Virtual | MethodAttributes.Final | MethodAttributes.HideBySig | MethodAttributes.NewSlot,
                    ifaceMethod.ReturnType,
                    paramTypes);

                var il = method.GetILGenerator();
                if (ifaceMethod.ReturnType == typeof(Task))
                {
                    var completed = typeof(Task).GetProperty(nameof(Task.CompletedTask))!.GetGetMethod()!;
                    il.Emit(OpCodes.Call, completed);
                }
                else
                {
                    var fromResult = typeof(Task)
                        .GetMethod(nameof(Task.FromResult))!
                        .MakeGenericMethod(ifaceMethod.ReturnType.GetGenericArguments()[0]);
                    var local = il.DeclareLocal(ifaceMethod.ReturnType.GetGenericArguments()[0]);
                    il.Emit(OpCodes.Ldloca_S, local);
                    il.Emit(OpCodes.Initobj, ifaceMethod.ReturnType.GetGenericArguments()[0]);
                    il.Emit(OpCodes.Ldloc_0);
                    il.Emit(OpCodes.Call, fromResult);
                }

                il.Emit(OpCodes.Ret);
                tb.DefineMethodOverride(method, ifaceMethod);
            }
        }

        tb.CreateType();
    }
}

public sealed class ExecutionLog
{
    private readonly List<string> _entries = [];
    private readonly object _gate = new();

    public void Record(string entry)
    {
        lock (_gate)
        {
            _entries.Add(entry);
        }
    }

    public IReadOnlyList<string> Snapshot()
    {
        lock (_gate)
        {
            return [.. _entries];
        }
    }
}

public sealed class InstanceCreationCounter
{
    private int _count;

    public int Count => Volatile.Read(ref _count);

    public void Increment() => Interlocked.Increment(ref _count);
}
