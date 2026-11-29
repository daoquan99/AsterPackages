using Aster.Mapping;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Extension methods for registering Aster.Mapping with <see cref="IServiceCollection"/>.
/// </summary>
public static class AsterMappingServiceCollectionExtensions
{
    /// <summary>
    /// Configures, eagerly validates and compiles an <see cref="IMapper"/>, and registers it as a singleton service.
    /// </summary>
    /// <param name="services">The service collection to register the mapper in.</param>
    /// <param name="configure">An action that configures mapping rules and converters.</param>
    /// <returns>The <paramref name="services"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException">
    /// Thrown when <paramref name="services"/> or <paramref name="configure"/> is <see langword="null"/>.
    /// </exception>
    /// <exception cref="MappingConfigurationException">
    /// Thrown eagerly when mapping configuration validation fails.
    /// </exception>
    public static IServiceCollection AddAsterMapping(
        this IServiceCollection services,
        Action<MappingConfiguration> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var configuration = new MappingConfiguration();
        configure(configuration);
        var mapper = configuration.BuildMapper();
        services.AddSingleton(mapper);
        return services;
    }
}
