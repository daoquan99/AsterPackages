using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.Dapper;

internal sealed class DapperMessagingSchemaInitializer(
    IServiceProvider serviceProvider,
    IDapperPersistenceProvider provider,
    IOptions<AsterDapperMessagingOptions> optionsAccessor,
    ILogger<DapperMessagingSchemaInitializer> logger) : IDapperMessagingSchemaInitializer
{
    private readonly AsterDapperMessagingOptions _options = optionsAccessor.Value;

    public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await using var connection = provider.CreateConnection(serviceProvider, _options, logger);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        await provider.EnsureSchemaAsync(connection, _options.Schema, _options.CommandTimeout, cancellationToken)
            .ConfigureAwait(false);
        DapperLog.SchemaInitialized(logger, provider.ProviderName, _options.Schema);
    }
}

internal sealed class DapperStartupValidator(
    IServiceProvider serviceProvider,
    IOptions<AsterDapperMessagingOptions> optionsAccessor,
    ILogger<DapperStartupValidator> logger) : IHostedService
{
    private readonly AsterDapperMessagingOptions _options = optionsAccessor.Value;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var provider = serviceProvider.GetService<IDapperPersistenceProvider>()
            ?? throw new MessagingConfigurationException(
                ["Dapper persistence was configured, but no Dapper database provider (AddAsterDapperSqlServer or AddAsterDapperPostgreSql) is registered."]);

        var errors = new List<string>();
        DapperSchemaValidation.ValidateMessagingOptions(_options, provider, errors);
        DapperSchemaValidation.ThrowIfErrors(errors);

        if (!_options.ValidateSchemaOnStartup)
        {
            DapperLog.StartupValidationSkipped(logger, provider.ProviderName);
            return;
        }

        await using var connection = provider.CreateConnection(serviceProvider, _options, logger);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        var issues = await provider.ValidateStartupSchemaAsync(
            connection,
            _options.Schema,
            _options.CommandTimeout,
            cancellationToken).ConfigureAwait(false);

        if (issues.Count > 0)
        {
            var summary = string.Join("; ", issues);
            DapperLog.StartupValidationFailed(logger, provider.ProviderName, _options.Schema, issues.Count, summary);
            throw new InvalidOperationException(
                $"Dapper {provider.ProviderName} schema validation failed for schema '{_options.Schema}': {summary}. Run EF migrations or IDapperMessagingSchemaInitializer.EnsureSchemaAsync first.");
        }

        DapperLog.StartupValidationSucceeded(logger, provider.ProviderName, _options.Schema);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
