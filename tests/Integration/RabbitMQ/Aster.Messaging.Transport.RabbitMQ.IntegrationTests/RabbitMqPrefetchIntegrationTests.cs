using System.Text;
using System.Text.Json;
using Aster.Messaging.Transport;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqPrefetchIntegrationTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    private static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static MessageEnvelope CreateEnvelope(string messageType, string messageId, string payload = "{\"v\":1}") =>
        new(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes(payload));

    private static async Task<int> WaitForConsumerPrefetchCountAsync(
        HttpClient managementClient,
        string vhostName,
        string queueName,
        TimeSpan timeout,
        CancellationToken ct = default)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(timeout);

        var url = $"consumers/{Uri.EscapeDataString(vhostName)}";
        while (true)
        {
            cts.Token.ThrowIfCancellationRequested();
            try
            {
                using var resp = await managementClient.GetAsync(url, cts.Token);
                if (resp.IsSuccessStatusCode)
                {
                    var json = await resp.Content.ReadAsStringAsync(cts.Token);
                    using var doc = JsonDocument.Parse(json);
                    if (doc.RootElement.ValueKind == JsonValueKind.Array)
                    {
                        foreach (var consumer in doc.RootElement.EnumerateArray())
                        {
                            if (consumer.TryGetProperty("queue", out var queueProp)
                                && queueProp.TryGetProperty("name", out var nameProp)
                                && string.Equals(nameProp.GetString(), queueName, StringComparison.Ordinal)
                                && consumer.TryGetProperty("prefetch_count", out var prefetchProp))
                            {
                                return prefetchProp.GetInt32();
                            }
                        }
                    }
                }
            }
            catch (HttpRequestException) when (!cts.Token.IsCancellationRequested)
            {
            }

            await Task.Delay(150, cts.Token);
        }
    }

    [Fact]
    public async Task Defaults_BrokerReportsPrefetch1024ForDurableEndpoint_And16ForTemporaryEndpoint()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        Assert.Null(transport.ConsumerPrefetchMemoryBudgetBytes);
        await transport.Start("rmq");

        var durableQueue = UniqueName("prefetch-durable");
        var durableContract = UniqueName("evt.prefetch.durable");
        var durableEp = new EndpointDefinition(
            durableQueue,
            "rmq",
            [new MessageContractId(durableContract, 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: 16,
            Durable: true);
        await transport.Provisioner.Provision(durableEp);

        var tempQueue = $"aster.reply.{Guid.NewGuid():N}";
        var tempEp = new EndpointDefinition(
            tempQueue,
            "rmq",
            [],
            PrefetchCount: null,
            ConcurrentMessageLimit: 1,
            Durable: false)
        {
            Temporary = true,
        };
        await transport.Provisioner.Provision(tempEp);

        await using var durableConsumer = transport.CreateConsumer(durableEp, (_, _) => Task.CompletedTask);
        await using var tempConsumer = transport.CreateConsumer(tempEp, (_, _) => Task.CompletedTask);

        await durableConsumer.Start();
        await tempConsumer.Start();

        var durablePrefetch = await WaitForConsumerPrefetchCountAsync(
            fixture.ManagementClient,
            vhost,
            durableQueue,
            SafetyTimeout);
        var tempPrefetch = await WaitForConsumerPrefetchCountAsync(
            fixture.ManagementClient,
            vhost,
            tempQueue,
            SafetyTimeout);

        Assert.Equal(1024, durablePrefetch);
        Assert.Equal(16, tempPrefetch);

        await tempConsumer.Stop();
        await durableConsumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task MemoryBudget32MiB_With1MiBMaxMessage_BlockedHandler_CapsUnacknowledgedAt32()
    {
        const int totalMessages = 1000;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();

        await using var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = 32L * 1024 * 1024,
            MaxMessageSizeBytes = 1024 * 1024,
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var epName = UniqueName("prefetch-budget-32");
        var contractName = UniqueName("evt.prefetch.budget32");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            firstEntered.TrySetResult();
            await releaseGate.Task.WaitAsync(ct).ConfigureAwait(false);
        });

        try
        {
            await consumer.Start();

            var brokerPrefetch = await WaitForConsumerPrefetchCountAsync(
                fixture.ManagementClient,
                vhost,
                epName,
                SafetyTimeout);
            Assert.Equal(32, brokerPrefetch);

            var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
            const int chunkSize = 200;
            for (var offset = 0; offset < totalMessages; offset += chunkSize)
            {
                var items = Enumerable.Range(offset, chunkSize)
                    .Select(i => new TransportBatchItem(CreateEnvelope(contractName, $"b32-{i}"), Destination: epName))
                    .ToArray();
                var results = await batchPublisher.PublishBatch(items);
                Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));
            }

            await firstEntered.Task.WaitAsync(SafetyTimeout);

            using var queueInfo = await fixture.WaitForQueueInfoAsync(
                vhost,
                epName,
                root =>
                {
                    var ready = root.TryGetProperty("messages_ready", out var r) ? r.GetInt32() : 0;
                    var unacked = root.TryGetProperty("messages_unacknowledged", out var u) ? u.GetInt32() : 0;
                    return ready + unacked == totalMessages && unacked == 32;
                },
                SafetyTimeout);

            var unacknowledged = queueInfo.RootElement.GetProperty("messages_unacknowledged").GetInt32();
            var readyCount = queueInfo.RootElement.GetProperty("messages_ready").GetInt32();
            Assert.InRange(unacknowledged, 1, 32);
            Assert.Equal(totalMessages, unacknowledged + readyCount);
        }
        finally
        {
            releaseGate.TrySetResult();
            await consumer.Stop();
            await transport.Stop();
        }
    }

    [Fact]
    public async Task MemoryBudget1Byte_BlockedHandler_CapsUnacknowledgedAtConcurrencyFloor()
    {
        const int totalMessages = 100;
        const int concurrency = 4;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();

        await using var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = 1L,
            MaxMessageSizeBytes = 1024 * 1024,
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var epName = UniqueName("prefetch-budget-1b");
        var contractName = UniqueName("evt.prefetch.budget1b");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: concurrency,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var enteredCount = 0;
        var allConcurrencyEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            if (Interlocked.Increment(ref enteredCount) >= concurrency)
            {
                allConcurrencyEntered.TrySetResult();
            }

            await releaseGate.Task.WaitAsync(ct).ConfigureAwait(false);
        });

        try
        {
            await consumer.Start();

            var brokerPrefetch = await WaitForConsumerPrefetchCountAsync(
                fixture.ManagementClient,
                vhost,
                epName,
                SafetyTimeout);
            Assert.Equal(concurrency, brokerPrefetch);

            var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
            var items = Enumerable.Range(0, totalMessages)
                .Select(i => new TransportBatchItem(CreateEnvelope(contractName, $"b1-{i}"), Destination: epName))
                .ToArray();
            var results = await batchPublisher.PublishBatch(items);
            Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

            await allConcurrencyEntered.Task.WaitAsync(SafetyTimeout);

            using var queueInfo = await fixture.WaitForQueueInfoAsync(
                vhost,
                epName,
                root =>
                {
                    var ready = root.TryGetProperty("messages_ready", out var r) ? r.GetInt32() : 0;
                    var unacked = root.TryGetProperty("messages_unacknowledged", out var u) ? u.GetInt32() : 0;
                    return ready + unacked == totalMessages && unacked == concurrency;
                },
                SafetyTimeout);

            var unacknowledged = queueInfo.RootElement.GetProperty("messages_unacknowledged").GetInt32();
            var readyCount = queueInfo.RootElement.GetProperty("messages_ready").GetInt32();
            Assert.InRange(unacknowledged, 1, concurrency);
            Assert.Equal(totalMessages, unacknowledged + readyCount);
        }
        finally
        {
            releaseGate.TrySetResult();
            await consumer.Stop();
            await transport.Stop();
        }
    }
}
