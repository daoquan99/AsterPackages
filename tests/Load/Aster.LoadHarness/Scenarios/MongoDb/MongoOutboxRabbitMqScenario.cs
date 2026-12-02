using Aster.LoadHarness.Reporting;
using Aster.Messaging.Transport.RabbitMQ;

namespace Aster.LoadHarness.Scenarios.MongoDb;

/// <summary>
/// <c>outbox.mongodb.rabbitmq</c>: seed N documents (1000 per transaction), drain via OutboxDispatcher to RabbitMQ, count consumed (§3.2).
/// </summary>
[LoadScenario("outbox.mongodb.rabbitmq")]
public sealed class MongoOutboxRabbitMqScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureOutboxConcurrencySupported(options.OutboxConcurrency);
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var rabbitContainer = LoadContainerHelpers.BuildRabbitMqContainer();
        return MongoOutboxDrainHelper.RunDrainAsync(
            "outbox.mongodb.rabbitmq",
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
            cancellationToken);
    }
}
