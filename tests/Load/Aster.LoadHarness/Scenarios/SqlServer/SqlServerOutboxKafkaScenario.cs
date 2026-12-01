using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging.Transport.Kafka;

namespace Aster.LoadHarness.Scenarios.SqlServer;

/// <summary>
/// <c>outbox.sqlserver.kafka</c>: seed N rows (1000 per transaction), drain via OutboxDispatcher to 6-partition Kafka, count consumed (§3.2).
/// </summary>
[LoadScenario("outbox.sqlserver.kafka")]
public sealed class SqlServerOutboxKafkaScenario : ILoadScenario
{
    private const int PartitionCount = 6;

    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureOutboxConcurrencySupported(options.OutboxConcurrency);
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeKafkaBatch: options.PublishMode == PublishMode.Batch);
        LoadCapabilities.EnsureKafkaTuningSupported(options);

        var kafkaContainer = LoadContainerHelpers.BuildKafkaContainer();
        return SqlServerOutboxDrainHelper.RunDrainAsync(
            "outbox.sqlserver.kafka",
            options,
            context,
            kafkaContainer,
            LoadContainerHelpers.KafkaImage,
            "kafka",
            m => m.AddTransport<KafkaTransport>("kafka", t =>
            {
                var bootstrap = new Uri(kafkaContainer.GetBootstrapAddress()).Authority;
                t.BootstrapServers(bootstrap);
                t.DefaultPartitionCount = PartitionCount;
                t.ConsumerGroupPrefix = $"load.outbox.{Guid.NewGuid():N}.";
                LoadCapabilities.ApplyKafkaOptions(t, options);
            }),
            static seq => (seq % 64).ToString(CultureInfo.InvariantCulture),
            cancellationToken);
    }
}
