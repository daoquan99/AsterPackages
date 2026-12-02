using Aster.LoadHarness.Reporting;
using Aster.Messaging.Transport.RabbitMQ;

namespace Aster.LoadHarness.Scenarios.PostgreSql;

/// <summary>
/// <c>outbox.postgresql.rabbitmq</c>: seed N rows (1000 per transaction), drain via OutboxDispatcher to RabbitMQ, count consumed.
/// </summary>
[LoadScenario("outbox.postgresql.rabbitmq")]
public sealed class PostgreSqlOutboxRabbitMqScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureOutboxConcurrencySupported(options.OutboxConcurrency);
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var rabbitContainer = LoadContainerHelpers.BuildRabbitMqContainer();
        return PostgreSqlOutboxDrainHelper.RunDrainAsync(
            "outbox.postgresql.rabbitmq",
            options,
            context,
            rabbitContainer,
            LoadContainerHelpers.RabbitMqImage,
            "rabbit",
            m => m.AddTransport<RabbitMqTransport>("rabbit", t =>
            {
                t.ConnectionString(rabbitContainer.GetConnectionString());
                t.PublisherConfirms = true;
            }),
            partitionKeySelector: null,
            cancellationToken);
    }
}
