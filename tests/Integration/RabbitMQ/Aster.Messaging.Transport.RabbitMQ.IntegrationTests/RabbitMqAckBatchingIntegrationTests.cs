using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Aster.Messaging.Transport;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqAckBatchingIntegrationTests(RabbitMqContainerFixture fixture)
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

    [Fact]
    public async Task BatchAck_HighConcurrencyWithMixedOutcomes_ZeroLossAndProperDlq()
    {
        const int totalMessages = 200;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();

        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 16,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.batchack");
        var epName = UniqueName("batchack-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 16,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var crashedOnce = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var succeeded = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var expectedDlqCount = totalMessages / 29;
        var expectedSuccessCount = totalMessages - expectedDlqCount;
        var allSucceeded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var id = msg.Envelope.MessageId;
            var num = int.Parse(id.AsSpan(3), CultureInfo.InvariantCulture);

            if (num % 5 == 0)
            {
                await Task.Delay(2, ct).ConfigureAwait(false);
            }

            if (num % 19 == 0 && crashedOnce.TryAdd(id, 0))
            {
                throw new SimulatedCrashException("simulated crash before ack");
            }

            if (num % 29 == 0)
            {
                throw new InvalidOperationException("poison message");
            }

            if (succeeded.TryAdd(id, 0) && succeeded.Count == expectedSuccessCount)
            {
                allSucceeded.TrySetResult();
            }
        });

        await consumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var items = Enumerable.Range(1, totalMessages)
            .Select(i => new TransportBatchItem(CreateEnvelope(contractName, $"id-{i}"), Destination: epName))
            .ToArray();
        var pubResults = await batchPublisher.PublishBatch(items);
        Assert.All(pubResults, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await allSucceeded.Task.WaitAsync(SafetyTimeout);

        // Verify broker drains to 0 ready and 0 unacked without requiring Stop().
        using (var info = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, info.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        await consumer.Stop();
        await transport.Stop();

        Assert.Equal(expectedSuccessCount, succeeded.Count);

        // Verify DLQ received exactly the poisoned messages.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        var dlqCount = 0;
        while (await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true) is not null)
        {
            dlqCount++;
        }

        Assert.Equal(expectedDlqCount, dlqCount);
    }

    [Fact]
    public async Task BatchAck_StopFlushesPartialBatch_NoRedeliveryOnRestart()
    {
        const int totalMessages = 5;
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();

        var contractName = UniqueName("evt.stopflush");
        var epName = UniqueName("stopflush-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 4,
            Durable: true);

        var firstPassIds = new ConcurrentBag<string>();
        var firstPassDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using (var transport1 = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 64,
            // Long interval so Stop() must flush the partial batch explicitly.
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(30),
        }.ConnectionString(uri))
        {
            await transport1.Start("rmq");
            await transport1.Provisioner.Provision(ep);

            await using var consumer1 = transport1.CreateConsumer(ep, (msg, _) =>
            {
                firstPassIds.Add(msg.Envelope.MessageId);
                if (firstPassIds.Count == totalMessages)
                {
                    firstPassDone.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer1.Start();

            for (var i = 1; i <= totalMessages; i++)
            {
                await transport1.Publisher.Send(CreateEnvelope(contractName, $"sf-{i}"), epName);
            }

            await firstPassDone.Task.WaitAsync(SafetyTimeout);
            await consumer1.Stop();
            await transport1.Stop();
        }

        Assert.Equal(totalMessages, firstPassIds.Count);

        // Start a second consumer: none of the 5 messages may be redelivered; only sentinel arrives.
        await using var transport2 = new RabbitMqTransport().ConnectionString(uri);
        await transport2.Start("rmq");
        await transport2.Provisioner.Provision(ep);

        var secondPassUnexpected = 0;
        var sentinelDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer2 = transport2.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
            else
            {
                Interlocked.Increment(ref secondPassUnexpected);
            }

            return Task.CompletedTask;
        });
        await consumer2.Start();

        await transport2.Publisher.Send(CreateEnvelope(contractName, "sentinel"), epName);
        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(0, Volatile.Read(ref secondPassUnexpected));

        await consumer2.Stop();
        await transport2.Stop();
    }
}
