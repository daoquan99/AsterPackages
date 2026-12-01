using System.Reflection;
using System.Runtime.Loader;
using Microsoft.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.SourceGenerator.Tests;

/// <summary>Emit/load/resolve helpers for tests that execute generated code at runtime.</summary>
internal static class RuntimeHarness
{
    public static byte[] Emit(Microsoft.CodeAnalysis.CSharp.CSharpCompilation compilation)
    {
        using var stream = new MemoryStream();
        var emit = compilation.Emit(stream);
        Assert.True(emit.Success, string.Join(Environment.NewLine, emit.Diagnostics));
        return stream.ToArray();
    }

    public sealed class FixtureLoadContext(Dictionary<string, byte[]> images) : AssemblyLoadContext(isCollectible: true)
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
    public sealed class MinimalServiceProvider(IServiceCollection services) : IServiceProvider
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
