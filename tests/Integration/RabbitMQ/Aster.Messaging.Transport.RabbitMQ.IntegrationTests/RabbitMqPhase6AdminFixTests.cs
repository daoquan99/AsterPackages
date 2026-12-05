using System.Globalization;
using System.Text;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

/// <summary>
/// Phase 6 Fix Round 1 tests covering P2-1 (dead-letter channel pool bound/reuse and ChannelAllocationException mapping),
/// P2-2 (cancellation safety after BasicGet), P2-3 (admin loop stops on transport stop), and P2-4 (ack failure message).
/// </summary>
[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqPhase6AdminFixTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    private static EndpointDefinition Endpoint(params int[] retryMs) => new(
        "p6-fix1-" + Guid.NewGuid().ToString("N"),
        "rmq",
        [new MessageContractId("phase6.fix1", 1)],
        8,
        8,
        true)
    {
        RedeliveryIntervals = retryMs.Select(ms => TimeSpan.FromMilliseconds(ms)).ToArray(),
    };

    private static MessageEnvelope Envelope(string id) => new(
        id,
        "phase6.fix1",
        1,
        "application/json",
        DateTimeOffset.UtcNow,
        "corr-" + id,
        null,
        null,
        null,
        null,
        new Dictionary<string, string> { ["safe-user-header"] = "retained" },
        Encoding.UTF8.GetBytes("{\"id\":\"" + id + "\"}"));

    private static BasicProperties DeadLetterProperties(MessageEnvelope envelope) => new()
    {
        MessageId = envelope.MessageId,
        CorrelationId = envelope.CorrelationId,
        ContentType = envelope.ContentType,
        Type = envelope.MessageType,
        DeliveryMode = DeliveryModes.Persistent,
        Headers = new Dictionary<string, object?>
        {
            ["aster-schema-version"] = "1",
            ["aster-created-at"] = envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
        },
    };

    private static async Task SeedDeadLetterMessagesAsync(string uri, string dlqQueue, params MessageEnvelope[] envelopes)
    {
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        foreach (var envelope in envelopes)
        {
            await channel.BasicPublishAsync("", dlqQueue, true, DeadLetterProperties(envelope), envelope.Body);
        }
    }

    private static async Task<List<BasicGetResult>> DrainAllAsync(IChannel channel, string queue)
    {
        var results = new List<BasicGetResult>();
        while (await channel.BasicGetAsync(queue, true) is { } msg)
        {
            results.Add(msg);
        }

        return results;
    }

    private static async Task<BasicGetResult> GetEventuallyAsync(IChannel channel, string queue)
    {
        using var timeout = new CancellationTokenSource(SafetyTimeout);
        while (true)
        {
            var result = await channel.BasicGetAsync(queue, true, timeout.Token);
            if (result is not null)
            {
                return result;
            }

            await Task.Yield();
        }
    }

    [Fact]
    public async Task DeadLetterChannelPool_ReusedAcrossConcurrentRedeliveriesAndAdmin_NeverExceedsTwoChannels()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(10_000);
        await transport.Provisioner.Provision(endpoint);

        var scheduler = (ITransportRedeliveryScheduler)(object)transport;
        var redeliverTasks = Enumerable.Range(0, 20)
            .Select(i => scheduler.ScheduleRedelivery(
                new TransportMessage(Envelope("redeliver-" + i), "rmq", endpoint.Name, 1, 0),
                endpoint.RedeliveryIntervals[0],
                1))
            .ToArray();
        await Task.WhenAll(redeliverTasks);

        var dlq = endpoint.Name + ".dead-letter";
        var seeded = Enumerable.Range(0, 5).Select(i => Envelope("dlq-" + i)).ToArray();
        await SeedDeadLetterMessagesAsync(uri, dlq, seeded);

        var admin = (IDeadLetterQueueAdmin)(object)transport;
        var inspected = await admin.Inspect(endpoint.Name, 5);
        Assert.Equal(5, inspected.Count);
        Assert.Equal(5, await admin.Requeue(endpoint.Name, 5));

        Assert.Equal(2, transport.DeadLetterSlotCount);
        Assert.InRange(transport.UsedDeadLetterChannelCount, 1, 2);
        Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);
        Assert.Equal(30L, transport.TotalDeadLetterPublishUses);
    }

    [Fact]
    public async Task PublishConfirmedCopy_AndAdminCreateChannel_WhenChannelMaxReached_ThrowsTransportUnavailableException()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport
        {
            RequestedChannelMaxForTesting = 2,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
        }.ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(10_000);
        await transport.Provisioner.Provision(endpoint);

        // Hold channel 1 in publisher pool and channel 2 in an active consumer, saturating ChannelMax = 2.
        var consumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(endpoint, (_, _) =>
        {
            consumed.TrySetResult();
            return Task.CompletedTask;
        });
        await consumer.Start();
        await transport.Publisher.Send(Envelope("saturate"), endpoint.Name);
        await consumed.Task.WaitAsync(SafetyTimeout);

        var scheduler = (ITransportRedeliveryScheduler)(object)transport;
        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            scheduler.ScheduleRedelivery(
                new TransportMessage(Envelope("blocked-redelivery"), "rmq", endpoint.Name, 1, 0),
                endpoint.RedeliveryIntervals[0],
                1));

        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 1));
    }

    [Fact]
    public async Task PublishConfirmedCopy_AndAdminCreateChannel_WithSeparateConsumerConnectionTrue_WhenChannelMaxReached_ThrowsTransportUnavailableException()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport
        {
            RequestedChannelMaxForTesting = 2,
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromSeconds(5),
        }.ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(10_000);
        await transport.Provisioner.Provision(endpoint);

        // With SeparateConsumerConnection=true, the consumer resides on -consume, leaving both channels on -publish
        // available so publisher (channel 1) + ScheduleRedelivery (dead-letter channel 2) succeed before hitting ChannelMax=2.
        var consumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(endpoint, (_, _) =>
        {
            consumed.TrySetResult();
            return Task.CompletedTask;
        });
        await consumer.Start();
        await transport.Publisher.Send(Envelope("consume-isolated"), endpoint.Name);
        await consumed.Task.WaitAsync(SafetyTimeout);

        var scheduler = (ITransportRedeliveryScheduler)(object)transport;
        await scheduler.ScheduleRedelivery(
            new TransportMessage(Envelope("redelivery-uses-ch2"), "rmq", endpoint.Name, 1, 0),
            endpoint.RedeliveryIntervals[0],
            1);

        // Now -publish holds channel 1 (publisher slot) and channel 2 (dead-letter slot);
        // Admin.Inspect needs a 3rd channel on -publish and must throw TransportUnavailableException while consumer remains healthy.
        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 1));
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
    }

    [Fact]
    public async Task AdminInspect_WhenPublishConfirmedCopyHitsChannelAllocationException_ThrowsTransportUnavailableAndPreservesMessage()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport
        {
            RequestedChannelMaxForTesting = 2,
            PublishTimeout = TimeSpan.FromSeconds(5),
        }.ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);

        // Channel 1 held open by publisher pool; channel 2 will be opened by AdminCoreAsync for BasicGet;
        // PublishConfirmedCopyAsync then attempts channel 3 and hits ChannelAllocationException.
        await transport.Publisher.Send(Envelope("hold-ch1"), endpoint.Name);

        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        Assert.Equal("hold-ch1", (await GetEventuallyAsync(channel, endpoint.Name)).BasicProperties.MessageId);
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name)).MessageCount);

        var dlq = endpoint.Name + ".dead-letter";
        var dlqMessage = Envelope("dlq-preserve");
        await SeedDeadLetterMessagesAsync(uri, dlq, dlqMessage);

        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 1));

        using (var waitTimeout = new CancellationTokenSource(SafetyTimeout))
        {
            while ((await channel.QueueDeclarePassiveAsync(dlq, waitTimeout.Token)).MessageCount == 0)
            {
                await Task.Yield();
            }
        }

        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Requeue(endpoint.Name, 1));

        var survivor = await GetEventuallyAsync(channel, dlq);
        Assert.Equal(dlqMessage.MessageId, survivor.BasicProperties.MessageId);
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(dlq)).MessageCount);
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name)).MessageCount);
    }

    [Fact]
    public async Task Dlq_Inspect_CallerCancelledAfterBasicGet_CompletesInFlightRotationWithoutDuplication()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var m1 = Envelope("m1");
        var m2 = Envelope("m2");
        await SeedDeadLetterMessagesAsync(uri, dlq, m1, m2);

        using var cts = new CancellationTokenSource();
        var copyCount = 0;
        transport.BeforeAdminConfirmedCopyForTesting = () =>
        {
            if (Interlocked.Increment(ref copyCount) == 1)
            {
                cts.Cancel();
            }

            return Task.CompletedTask;
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 10, cts.Token));

        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        var remaining = await DrainAllAsync(channel, dlq);
        Assert.Equal(2, remaining.Count);
        Assert.Equal([m2.MessageId, m1.MessageId], remaining.Select(r => r.BasicProperties.MessageId ?? string.Empty).ToArray());
    }

    [Fact]
    public async Task Dlq_Requeue_CallerCancelledAfterBasicGet_CompletesInFlightRequeueWithoutDuplication()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var m1 = Envelope("m1");
        var m2 = Envelope("m2");
        await SeedDeadLetterMessagesAsync(uri, dlq, m1, m2);

        using var cts = new CancellationTokenSource();
        var copyCount = 0;
        transport.BeforeAdminConfirmedCopyForTesting = () =>
        {
            if (Interlocked.Increment(ref copyCount) == 1)
            {
                cts.Cancel();
            }

            return Task.CompletedTask;
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Requeue(endpoint.Name, 10, cts.Token));

        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        var moved = await DrainAllAsync(channel, endpoint.Name);
        var remaining = await DrainAllAsync(channel, dlq);
        Assert.Single(moved);
        Assert.Equal(m1.MessageId, moved[0].BasicProperties.MessageId);
        Assert.Single(remaining);
        Assert.Equal(m2.MessageId, remaining[0].BasicProperties.MessageId);
    }

    [Fact]
    public async Task Dlq_Requeue_TransportStopsMidBatch_StopsLoopReturnsConfirmedCount()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var messages = Enumerable.Range(1, 4).Select(i => Envelope("stop-" + i)).ToArray();
        await SeedDeadLetterMessagesAsync(uri, dlq, messages);

        var firstInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowFirstFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var count = 0;
        transport.BeforeAdminConfirmedCopyForTesting = async () =>
        {
            if (Interlocked.Increment(ref count) == 1)
            {
                firstInFlight.TrySetResult();
                await allowFirstFinish.Task.ConfigureAwait(false);
            }
        };

        var requeueTask = ((IDeadLetterQueueAdmin)(object)transport).Requeue(endpoint.Name, 4);
        await firstInFlight.Task.WaitAsync(SafetyTimeout);
        var stopTask = transport.Stop();
        allowFirstFinish.SetResult();

        var requeued = await requeueTask.WaitAsync(SafetyTimeout);
        await stopTask.WaitAsync(SafetyTimeout);

        Assert.Equal(1, requeued);
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        var moved = await DrainAllAsync(channel, endpoint.Name);
        var remaining = await DrainAllAsync(channel, dlq);
        Assert.Single(moved);
        Assert.Equal(messages[0].MessageId, moved[0].BasicProperties.MessageId);
        Assert.Equal(3, remaining.Count);
        Assert.Equal(messages.Skip(1).Select(m => m.MessageId).ToArray(), remaining.Select(r => r.BasicProperties.MessageId ?? string.Empty).ToArray());
    }

    [Fact]
    public async Task Dlq_Inspect_TransportStopsMidBatch_StopsLoopReturnsPartialMetadata()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var messages = Enumerable.Range(1, 4).Select(i => Envelope("inspect-stop-" + i)).ToArray();
        await SeedDeadLetterMessagesAsync(uri, dlq, messages);

        var firstInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowFirstFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var count = 0;
        transport.BeforeAdminConfirmedCopyForTesting = async () =>
        {
            if (Interlocked.Increment(ref count) == 1)
            {
                firstInFlight.TrySetResult();
                await allowFirstFinish.Task.ConfigureAwait(false);
            }
        };

        var inspectTask = ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 4);
        await firstInFlight.Task.WaitAsync(SafetyTimeout);
        var stopTask = transport.Stop();
        allowFirstFinish.SetResult();

        var inspected = await inspectTask.WaitAsync(SafetyTimeout);
        await stopTask.WaitAsync(SafetyTimeout);

        var info = Assert.Single(inspected);
        Assert.Equal(messages[0].MessageId, info.MessageId);
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        Assert.Equal(4u, (await channel.QueueDeclarePassiveAsync(dlq)).MessageCount);
    }

    [Fact]
    public async Task Dlq_Inspect_TransportStoppedBeforeFirstGet_ThrowsInvalidOperationException()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var m1 = Envelope("stop0-1");
        var m2 = Envelope("stop0-2");
        await SeedDeadLetterMessagesAsync(uri, dlq, m1, m2);

        // First call enters BasicGet and waits for Stop; after message 1 completes, iteration 2 hits IsStoppingOrStopped() -> break.
        // To hit completed == 0 before BasicGet, trigger Stop while held before BasicGet on iteration 0 via queue wait or gate.
        // Wait: Stop() waits for EnterInFlightPublish, so once Stop() runs, iteration 0 finishes BasicGet->Publish->Ack (completed=1)
        // unless BasicGet returns null or a second Admin call enters after Stop started. Test a queued admin call stopped before first get:
        var gateHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.BeforeAdminGetForTesting = async () =>
        {
            if (gateHeld.TrySetResult())
            {
                await releaseGate.Task.ConfigureAwait(false);
            }
        };

        var firstInspect = ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 1);
        await gateHeld.Task.WaitAsync(SafetyTimeout);
        var secondInspect = ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 1);
        var stopTask = transport.Stop();
        releaseGate.SetResult();

        var firstResult = await firstInspect.WaitAsync(SafetyTimeout);
        Assert.Single(firstResult);
        await Assert.ThrowsAsync<InvalidOperationException>(() => secondInspect.WaitAsync(SafetyTimeout));
        await stopTask.WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task Dlq_Requeue_WhenOnlyFinalAckFails_ThrowsTransportUnavailableWithDuplicationMessage()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var msg = Envelope("ack-fail-primary");
        await SeedDeadLetterMessagesAsync(uri, dlq, msg);

        transport.BeforeAdminAckForTesting = channel => channel.CloseAsync();

        var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Requeue(endpoint.Name, 1));
        Assert.DoesNotContain("could not be preserved", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("could not be acknowledged", ex.Message, StringComparison.OrdinalIgnoreCase);

        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var checkChannel = await connection.CreateChannelAsync();
        var mainMsg = await GetEventuallyAsync(checkChannel, endpoint.Name);
        var dlqMsg = await GetEventuallyAsync(checkChannel, dlq);
        Assert.Equal(msg.MessageId, mainMsg.BasicProperties.MessageId);
        Assert.Equal(msg.MessageId, dlqMsg.BasicProperties.MessageId);
    }

    [Fact]
    public async Task Dlq_Requeue_N1Rotation_WhenOnlyFinalAckFails_ThrowsTransportUnavailableWithDuplicationMessage()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var msg = Envelope("ack-fail-rotation");
        await SeedDeadLetterMessagesAsync(uri, dlq, msg);

        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var checkChannel = await connection.CreateChannelAsync();
        await checkChannel.QueueDeleteAsync(endpoint.Name, false, false);

        transport.BeforeAdminAckForTesting = channel => channel.CloseAsync();

        var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            ((IDeadLetterQueueAdmin)(object)transport).Requeue(endpoint.Name, 1));
        Assert.DoesNotContain("could not be preserved", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("could not be acknowledged", ex.Message, StringComparison.OrdinalIgnoreCase);

        // Both the confirmed rotation copy and the unacknowledged original (returned on channel close) reside in DLQ.
        var first = await GetEventuallyAsync(checkChannel, dlq);
        var second = await GetEventuallyAsync(checkChannel, dlq);
        Assert.Equal(msg.MessageId, first.BasicProperties.MessageId);
        Assert.Equal(msg.MessageId, second.BasicProperties.MessageId);
    }
}
