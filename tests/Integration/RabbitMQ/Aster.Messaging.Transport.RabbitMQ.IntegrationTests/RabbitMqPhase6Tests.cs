using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqPhase6Tests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    private static EndpointDefinition Endpoint(params int[] milliseconds) => new(
        "p6-" + Guid.NewGuid().ToString("N"), "rmq", [new MessageContractId("phase6.message", 1)], 1, 1, true)
    {
        RedeliveryIntervals = milliseconds.Select(ms => TimeSpan.FromMilliseconds(ms)).ToArray(),
    };

    private static MessageEnvelope Envelope(string? id = null) => new(
        id ?? Guid.NewGuid().ToString("N"), "phase6.message", 1, "application/json",
        DateTimeOffset.UtcNow, "p6-correlation", null, null, null, null,
        new Dictionary<string, string> { ["safe-user-header"] = "retained" }, Encoding.UTF8.GetBytes("{\"value\":1}"));

#pragma warning disable CA1859 // Exercise the frozen interfaces, whose members are explicitly implemented by the transport.
    private static IDeadLetterQueueAdmin Admin(RabbitMqTransport transport) => (IDeadLetterQueueAdmin)(object)transport;

    private static ITransportRedeliveryScheduler Scheduler(RabbitMqTransport transport) => (ITransportRedeliveryScheduler)(object)transport;
#pragma warning restore CA1859

    private static BasicProperties Properties(MessageEnvelope envelope) => new()
    {
        MessageId = envelope.MessageId,
        Type = envelope.MessageType,
        ContentType = envelope.ContentType,
        CorrelationId = envelope.CorrelationId,
        DeliveryMode = DeliveryModes.Persistent,
        Headers = new Dictionary<string, object?>
        {
            ["aster-schema-version"] = "1",
            ["aster-created-at"] = envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
            ["safe-user-header"] = "retained",
        },
    };

    private static TaskCompletionSource<T> Completion<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task<IConnection> Connect(string uri) =>
        await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();

    private static async Task<BasicGetResult> GetEventually(IChannel channel, string queue)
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
    public async Task Capabilities_AdvertisePhase6Features()
    {
        await using var transport = new RabbitMqTransport();
        Assert.True(transport.Capabilities.DelayedRedelivery);
        Assert.True(transport.Capabilities.TemporaryEndpoints);
        Assert.Equal("rabbitmq", transport.Capabilities.MessagingSystem);
        Assert.False(transport.Capabilities.DelayedDelivery);
        Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
        Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        Assert.IsAssignableFrom<ITransportHealthProbe>(transport);
    }

    [Fact]
    public async Task Redelivery_RetryQueues_DeclaredWithExactArgs()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(1000, 2000);
        await transport.Provisioner.Provision(endpoint);
        foreach (var ms in new[] { 1000, 2000 })
        {
            using var info = await fixture.GetQueueInfoAsync(vhost, $"{endpoint.Name}.retry.{ms}");
            var root = info.RootElement;
            Assert.True(root.GetProperty("durable").GetBoolean());
            var args = root.GetProperty("arguments");
            Assert.Equal(6, args.EnumerateObject().Count());
            Assert.Equal("quorum", args.GetProperty("x-queue-type").GetString());
            Assert.Equal(ms, args.GetProperty("x-message-ttl").GetInt32());
            Assert.Equal("aster.redelivery", args.GetProperty("x-dead-letter-exchange").GetString());
            Assert.Equal(endpoint.Name, args.GetProperty("x-dead-letter-routing-key").GetString());
            Assert.Equal("at-least-once", args.GetProperty("x-dead-letter-strategy").GetString());
            Assert.Equal("reject-publish", args.GetProperty("x-overflow").GetString());
        }
        using var bindings = await fixture.GetQueueBindingsAsync(vhost, endpoint.Name);
        Assert.Contains(bindings.RootElement.EnumerateArray(), b =>
            b.GetProperty("source").GetString() == "aster.redelivery"
            && b.GetProperty("routing_key").GetString() == endpoint.Name);

        var noRetryEndpoint = Endpoint();
        await transport.Provisioner.Provision(noRetryEndpoint);
        using var noRetryBindings = await fixture.GetQueueBindingsAsync(vhost, noRetryEndpoint.Name);
        Assert.DoesNotContain(noRetryBindings.RootElement.EnumerateArray(), b =>
            b.GetProperty("source").GetString() == "aster.redelivery");
    }

    [Fact]
    public async Task Redelivery_MainQueueArgs_Unchanged_ByteForByte()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(1000);
        await transport.Provisioner.Provision(endpoint);
        using var info = await fixture.GetQueueInfoAsync(vhost, endpoint.Name);
        var args = info.RootElement.GetProperty("arguments");
        Assert.Equal(5, args.EnumerateObject().Count());
        Assert.Equal("quorum", args.GetProperty("x-queue-type").GetString());
        Assert.Equal("aster.dead-letter", args.GetProperty("x-dead-letter-exchange").GetString());
        Assert.Equal(endpoint.Name, args.GetProperty("x-dead-letter-routing-key").GetString());
        Assert.Equal("at-least-once", args.GetProperty("x-dead-letter-strategy").GetString());
        Assert.Equal("reject-publish", args.GetProperty("x-overflow").GetString());
    }

    [Fact]
    public async Task Redelivery_ProvisionTwice_No406()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var endpoint = Endpoint(1000, 2000);
        await using var first = new RabbitMqTransport().ConnectionString(uri);
        await first.Start("rmq");
        await first.Provisioner.Provision(endpoint);
        await first.Provisioner.Provision(endpoint);
        await using var second = new RabbitMqTransport().ConnectionString(uri);
        await second.Start("rmq");
        await second.Provisioner.Provision(endpoint);
        Assert.True(second.Capabilities.DelayedRedelivery);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Redelivery_RetryQueueNameCollision_RejectedInEitherProvisionOrder(bool retryEndpointFirst)
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(1000);
        var colliding = Endpoint() with { Name = endpoint.Name + ".retry.1000" };
        await transport.Provisioner.Provision(retryEndpointFirst ? colliding : endpoint);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Provisioner.Provision(retryEndpointFirst ? endpoint : colliding));
    }

    [Fact]
    public async Task Redelivery_RetryQueueNameExceeds255Utf8Bytes_Rejected()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(86_400_000) with { Name = new string('a', 242) };
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Provisioner.Provision(endpoint));
    }

    [Fact]
    public async Task Redelivery_TwoIntervals_MessageReturnsAfterTtl_CountIncrements_SameMessageId()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(1000, 2000);
        await transport.Provisioner.Provision(endpoint);
        var deliveries = new ConcurrentQueue<(TransportMessage Message, TimeSpan Elapsed)>();
        var done = Completion<bool>();
        var stopwatch = Stopwatch.StartNew();
        await using var consumer = transport.CreateConsumer(endpoint, async (message, ct) =>
        {
            deliveries.Enqueue((message, stopwatch.Elapsed));
            if (message.RedeliveryCount < 2)
            {
                await Scheduler(transport).ScheduleRedelivery(message, endpoint.RedeliveryIntervals[message.RedeliveryCount], message.RedeliveryCount + 1, ct);
            }
            else
            {
                done.TrySetResult(true);
            }
        });
        await consumer.Start();
        var envelope = Envelope();
        await transport.Publisher.Send(envelope, endpoint.Name);
        await done.Task.WaitAsync(SafetyTimeout);
        var received = deliveries.ToArray();
        Assert.Equal(new[] { 0, 1, 2 }, received.Select(x => x.Message.RedeliveryCount));
        Assert.All(received, x => Assert.Equal(envelope.MessageId, x.Message.Envelope.MessageId));
        Assert.All(received, x => Assert.Equal(1, x.Message.DeliveryCount));
        Assert.True(received[1].Elapsed - received[0].Elapsed >= TimeSpan.FromMilliseconds(900));
        Assert.True(received[2].Elapsed - received[1].Elapsed >= TimeSpan.FromMilliseconds(1900));
    }

    [Fact]
    public async Task Redelivery_Exhausted_ToDeadLetterQueue()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(1000);
        await transport.Provisioner.Provision(endpoint);
        var attempts = new ConcurrentQueue<int>();
        await using var consumer = transport.CreateConsumer(endpoint, async (message, ct) =>
        {
            attempts.Enqueue(message.RedeliveryCount);
            if (message.RedeliveryCount == 0)
            {
                await Scheduler(transport).ScheduleRedelivery(message, endpoint.RedeliveryIntervals[0], 1, ct);
                return;
            }

            throw new InvalidOperationException("permanent-after-redelivery");
        });
        await consumer.Start();
        var envelope = Envelope();
        await transport.Publisher.Send(envelope, endpoint.Name);
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync();
        var rejected = await GetEventually(channel, endpoint.Name + ".dead-letter");
        Assert.Equal(envelope.MessageId, rejected.BasicProperties.MessageId);
        Assert.Equal(new[] { 0, 1 }, attempts);
    }

    [Fact]
    public async Task Redelivery_SchedulePublishFails_DeadLetteredByBroker_NoLoss()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.TestHooks = new RabbitMqTestHooks { BeforeDeadLetterPublish = () => throw new IOException("synthetic-publish-failure") };
        await transport.Start("rmq");
        var endpoint = Endpoint(1000);
        await transport.Provisioner.Provision(endpoint);
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeleteAsync(endpoint.Name + ".retry.1000", false, false);
        // Retry queue deleted => the ScheduleRedelivery publish is returned (unroutable); the hook additionally fails the
        // transport DLQ republish, so the message can only reach the DLQ through the broker DLX (BasicReject requeue:false).
        var scheduleFailure = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(endpoint, async (message, ct) =>
        {
            try
            {
                await Scheduler(transport).ScheduleRedelivery(message, endpoint.RedeliveryIntervals[0], 1, ct);
            }
            catch (Exception ex)
            {
                scheduleFailure.TrySetResult(ex);
                throw;
            }
        });
        await consumer.Start();
        var envelope = Envelope();
        await transport.Publisher.Send(envelope, endpoint.Name);
        var failure = await scheduleFailure.Task.WaitAsync(SafetyTimeout);
        Assert.IsType<MessagingException>(failure);
        var rejected = await GetEventually(channel, endpoint.Name + ".dead-letter");
        Assert.Equal(envelope.MessageId, rejected.BasicProperties.MessageId);
        Assert.Equal(envelope.Body.ToArray(), rejected.Body.ToArray());
        Assert.Contains("x-death", rejected.BasicProperties.Headers!.Keys);
    }

    [Fact]
    public async Task Redelivery_CrashAfterScheduleBeforeAck_Duplicate()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        var crashed = 0;
        transport.TestHooks = new RabbitMqTestHooks
        {
            AfterHandlerBeforeAck = message =>
            {
                if (message.RedeliveryCount == 0 && Interlocked.Exchange(ref crashed, 1) == 0)
                {
                    throw new SimulatedCrashException();
                }
                return Task.CompletedTask;
            },
        };
        await transport.Start("rmq");
        var endpoint = Endpoint(1000);
        await transport.Provisioner.Provision(endpoint);
        var delayed = new ConcurrentQueue<TransportMessage>();
        var duplicates = Completion<bool>();
        await using var consumer = transport.CreateConsumer(endpoint, async (message, ct) =>
        {
            if (message.RedeliveryCount == 0)
            {
                await Scheduler(transport).ScheduleRedelivery(message, endpoint.RedeliveryIntervals[0], 1, ct);
            }
            else
            {
                delayed.Enqueue(message);
                if (delayed.Count >= 2)
                {
                    duplicates.TrySetResult(true);
                }
            }
        });
        await consumer.Start();
        var envelope = Envelope();
        await transport.Publisher.Send(envelope, endpoint.Name);
        await duplicates.Task.WaitAsync(SafetyTimeout);
        Assert.All(delayed, message => Assert.Equal(envelope.MessageId, message.Envelope.MessageId));
        Assert.Equal(1, Volatile.Read(ref crashed));
    }

    [Fact]
    public async Task NoHotLoop_HandlerAlwaysThrows_DeliveryCountStaysOne()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var calls = new ConcurrentQueue<int>();
        var sentinel = Completion<bool>();
        await using var consumer = transport.CreateConsumer(endpoint, (message, _) =>
        {
            if (message.Envelope.MessageId == "sentinel")
            {
                sentinel.TrySetResult(true);
                return Task.CompletedTask;
            }
            calls.Enqueue(message.DeliveryCount);
            throw new InvalidOperationException("failure-body-sentinel");
        });
        await consumer.Start();
        await transport.Publisher.Send(Envelope("failure"), endpoint.Name);
        await transport.Publisher.Send(Envelope("sentinel"), endpoint.Name);
        await sentinel.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(new[] { 1 }, calls);
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync();
        Assert.Equal("failure", (await GetEventually(channel, endpoint.Name + ".dead-letter")).BasicProperties.MessageId);
    }

    [Theory]
    [InlineData("garbage")]
    [InlineData("-1")]
    [InlineData("1001")]
    public async Task Redelivery_RedeliveryCountHeaderMalformed_Rejected(string value)
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var called = 0;
        await using var consumer = transport.CreateConsumer(endpoint, (_, _) => { Interlocked.Increment(ref called); return Task.CompletedTask; });
        await consumer.Start();
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        var envelope = Envelope();
        var properties = Properties(envelope);
        properties.Headers!["aster-redelivery-count"] = value;
        await channel.BasicPublishAsync("", endpoint.Name, true, properties, envelope.Body);
        var rejected = await GetEventually(channel, endpoint.Name + ".dead-letter");
        Assert.Equal(envelope.MessageId, rejected.BasicProperties.MessageId);
        Assert.Equal(0, Volatile.Read(ref called));
    }

    [Fact]
    public async Task Redelivery_RedeliveryCountHeaderNonString_Rejected()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var called = 0;
        await using var consumer = transport.CreateConsumer(endpoint, (_, _) => { Interlocked.Increment(ref called); return Task.CompletedTask; });
        await consumer.Start();
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        var envelope = Envelope();
        var properties = Properties(envelope);
        properties.Headers!["aster-redelivery-count"] = 1;
        await channel.BasicPublishAsync("", endpoint.Name, true, properties, envelope.Body);
        var rejected = await GetEventually(channel, endpoint.Name + ".dead-letter");
        Assert.Equal(envelope.MessageId, rejected.BasicProperties.MessageId);
        Assert.Equal(0, Volatile.Read(ref called));
    }

    [Fact]
    public async Task Dlq_Inspect_ReturnsMetadata_NoBody_MessageCountPreserved()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        for (var i = 0; i < 3; i++)
        {
            var envelope = Envelope("inspect-" + i);
            var properties = Properties(envelope);
            properties.Headers!["aster-dead-letter-reason"] = "consumer-faulted";
            properties.Headers["aster-exception-type"] = typeof(InvalidOperationException).FullName;
            await channel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, properties, envelope.Body);
        }

        var infos = await Admin(transport).Inspect(endpoint.Name, 100);
        Assert.Equal(3, infos.Count);
        Assert.Equal(3u, (await channel.QueueDeclarePassiveAsync(endpoint.Name + ".dead-letter")).MessageCount);
        Assert.All(infos, info =>
        {
            Assert.Equal("phase6.message", info.MessageType);
            Assert.Equal(1, info.SchemaVersion);
            Assert.Equal("consumer-faulted", info.Reason);
            Assert.Equal(typeof(InvalidOperationException).FullName, info.ExceptionType);
            Assert.DoesNotContain("value", JsonSerializer.Serialize(info), StringComparison.Ordinal);
            Assert.DoesNotContain("retained", JsonSerializer.Serialize(info), StringComparison.Ordinal);
        });
        var ids = new HashSet<string>();
        for (var i = 0; i < 3; i++)
        {
            var original = await channel.BasicGetAsync(endpoint.Name + ".dead-letter", true);
            Assert.NotNull(original);
            Assert.Equal(Encoding.UTF8.GetBytes("{\"value\":1}"), original.Body.ToArray());
            ids.Add(original.BasicProperties.MessageId!);
        }
        Assert.Equal(new[] { "inspect-0", "inspect-1", "inspect-2" }, ids.OrderBy(x => x));
    }

    [Fact]
    public async Task Dlq_Requeue_MovesToEndpoint_HeadersStripped()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        var envelope = Envelope();
        var properties = Properties(envelope);
        properties.Headers!["aster-dead-letter-reason"] = "consumer-faulted";
        properties.Headers["aster-exception-type"] = typeof(InvalidOperationException).FullName;
        properties.Headers["aster-original-endpoint"] = endpoint.Name;
        properties.Headers["aster-redelivery-count"] = "2";
        await channel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, properties, envelope.Body);
        Assert.Equal(1, await Admin(transport).Requeue(endpoint.Name, 100));
        var result = await GetEventually(channel, endpoint.Name);
        Assert.Equal(envelope.MessageId, result.BasicProperties.MessageId);
        Assert.Equal(envelope.Body.ToArray(), result.Body.ToArray());
        Assert.DoesNotContain("aster-redelivery-count", result.BasicProperties.Headers!.Keys);
        Assert.DoesNotContain("aster-exception-type", result.BasicProperties.Headers.Keys);
        Assert.DoesNotContain("aster-original-endpoint", result.BasicProperties.Headers.Keys);
        Assert.DoesNotContain(result.BasicProperties.Headers.Keys, key => key.StartsWith("aster-dead-letter-", StringComparison.Ordinal));
        Assert.Contains("safe-user-header", result.BasicProperties.Headers.Keys);
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name + ".dead-letter")).MessageCount);
    }

    [Fact]
    public async Task Dlq_Requeue_EndpointWithoutRedelivery_Delivered()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var received = Completion<TransportMessage>();
        await using var consumer = transport.CreateConsumer(endpoint, (message, _) =>
        {
            received.TrySetResult(message);
            return Task.CompletedTask;
        });
        await consumer.Start();
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        var envelope = Envelope("no-redelivery-requeue");
        var properties = Properties(envelope);
        properties.Headers!["aster-dead-letter-reason"] = "consumer-faulted";
        properties.Headers["aster-exception-type"] = typeof(InvalidOperationException).FullName;
        properties.Headers["aster-original-endpoint"] = endpoint.Name;
        properties.Headers["aster-redelivery-count"] = "1";
        await channel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, properties, envelope.Body);

        Assert.Equal(1, await Admin(transport).Requeue(endpoint.Name, 10));
        var delivered = await received.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(envelope.MessageId, delivered.Envelope.MessageId);
        Assert.Equal(0, delivered.RedeliveryCount);
        Assert.Equal(envelope.Body.ToArray(), delivered.Envelope.Body.ToArray());
        Assert.Equal("retained", delivered.Envelope.Headers["safe-user-header"]);
    }

    [Fact]
    public async Task Dlq_Admin_UnknownEndpoint_AndOutOfRangeBatch_Rejected()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var admin = Admin(transport);
        await Assert.ThrowsAsync<ArgumentException>(() => admin.Inspect("unprovisioned", 1));
        await Assert.ThrowsAsync<ArgumentException>(() => admin.Requeue("unprovisioned", 1));
        foreach (var count in new[] { 0, 10001 })
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Inspect(endpoint.Name, count));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Requeue(endpoint.Name, count));
        }
    }

    [Fact]
    public async Task Dlq_Requeue_Returned_NotAcked_RemainsInDlq()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        var envelope = Envelope();
        await channel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, Properties(envelope), envelope.Body);
        await channel.QueueDeleteAsync(endpoint.Name, false, false);
        await Assert.ThrowsAsync<MessagingException>(() => Admin(transport).Requeue(endpoint.Name, 1));
        var result = await GetEventually(channel, endpoint.Name + ".dead-letter");
        Assert.Equal(envelope.MessageId, result.BasicProperties.MessageId);
        Assert.Equal(envelope.Body.ToArray(), result.Body.ToArray());
    }

    [Fact]
    public async Task Dlq_Requeue_Fails25Times_MessageStillInDlq()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        using var policy = await fixture.ManagementClient.PutAsJsonAsync(
            $"policies/{Uri.EscapeDataString(vhost)}/p6-full",
            new Dictionary<string, object>
            {
                ["pattern"] = "^" + endpoint.Name + "$",
                ["definition"] = new Dictionary<string, object> { ["max-length"] = 1, ["overflow"] = "reject-publish" },
                ["priority"] = 100,
                ["apply-to"] = "queues",
            });
        policy.EnsureSuccessStatusCode();
        using var policyApplied = await fixture.WaitForQueueInfoAsync(vhost, endpoint.Name,
            root => root.TryGetProperty("effective_policy_definition", out var definition)
                && definition.TryGetProperty("max-length", out var maximum) && maximum.GetInt32() == 1,
            SafetyTimeout);
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        // Publish until the broker confirms a nack: the oracle proves the full-queue policy is effective.
        var full = false;
        for (var i = 0; i < 100 && !full; i++)
        {
            var fill = Envelope("fill-" + i);
            var result = await transport.Publisher.Send(fill, endpoint.Name);
            full = !result.Confirmed;
        }
        Assert.True(full, "The main queue must reject publishes before testing DLQ requeue failures.");
        var envelope = Envelope("survives-25-failures");
        await channel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, Properties(envelope), envelope.Body);
        for (var attempt = 0; attempt < 25; attempt++)
        {
            await Assert.ThrowsAsync<MessagingException>(() => Admin(transport).Requeue(endpoint.Name, 1));
            Assert.Equal(1u, (await channel.QueueDeclarePassiveAsync(endpoint.Name + ".dead-letter")).MessageCount);
        }
        var survivor = await channel.BasicGetAsync(endpoint.Name + ".dead-letter", true);
        Assert.NotNull(survivor);
        Assert.Equal(envelope.MessageId, survivor.BasicProperties.MessageId);
        Assert.Equal(envelope.Body.ToArray(), survivor.Body.ToArray());
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name + ".dead-letter")).MessageCount);
    }

    [Fact]
    public async Task ReplyHeaders_MovedToTransportMessage_NotInEnvelopeHeaders()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var received = Completion<TransportMessage>();
        await using var consumer = transport.CreateConsumer(endpoint, (message, _) => { received.TrySetResult(message); return Task.CompletedTask; });
        await consumer.Start();
        await using var connection = await Connect(uri);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        var envelope = Envelope();
        var properties = Properties(envelope);
        var replyTo = "aster.reply." + Guid.NewGuid().ToString("N");
        properties.Headers!["aster-reply-to"] = replyTo;
        properties.Headers["aster-in-reply-to"] = "request-id";
        await channel.BasicPublishAsync("", endpoint.Name, true, properties, envelope.Body);
        var delivered = await received.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(replyTo, delivered.ReplyTo);
        Assert.Equal("request-id", delivered.InReplyTo);
        Assert.DoesNotContain("aster-reply-to", delivered.Envelope.Headers.Keys);
        Assert.DoesNotContain("aster-in-reply-to", delivered.Envelope.Headers.Keys);
    }

    [Fact]
    public async Task ReplyHeaders_InternalOutgoingValues_RoundtripThroughPublisher()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var received = Completion<TransportMessage>();
        await using var consumer = transport.CreateConsumer(endpoint, (message, _) => { received.TrySetResult(message); return Task.CompletedTask; });
        await consumer.Start();
        var replyTo = "aster.reply." + Guid.NewGuid().ToString("N");
        var envelope = Envelope() with
        {
            Headers = new Dictionary<string, string>
            {
                ["aster-reply-to"] = replyTo,
                ["aster-in-reply-to"] = "request-id",
                ["safe-user-header"] = "retained",
            },
        };
        var result = await transport.Publisher.Send(envelope, endpoint.Name);
        Assert.True(result.Confirmed && result.Routed);
        var delivered = await received.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(replyTo, delivered.ReplyTo);
        Assert.Equal("request-id", delivered.InReplyTo);
        Assert.Equal("retained", delivered.Envelope.Headers["safe-user-header"]);
        Assert.DoesNotContain("aster-reply-to", delivered.Envelope.Headers.Keys);
        Assert.DoesNotContain("aster-in-reply-to", delivered.Envelope.Headers.Keys);
    }

    [Fact]
    public async Task ReplyQueue_ExclusiveAutoDelete_RemovedOnStop()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint() with { Name = "aster.reply." + Guid.NewGuid().ToString("N"), Temporary = true, Durable = false };
        await transport.Provisioner.Provision(endpoint);
        await using var consumer = transport.CreateConsumer(endpoint, (_, _) => Task.CompletedTask);
        await consumer.Start();
        using (var info = await fixture.GetQueueInfoAsync(vhost, endpoint.Name))
        {
            var root = info.RootElement;
            Assert.False(root.GetProperty("durable").GetBoolean());
            Assert.True(root.GetProperty("auto_delete").GetBoolean());
            Assert.True(root.GetProperty("exclusive").GetBoolean());
            Assert.Equal("classic", root.GetProperty("type").GetString());
            Assert.False(root.GetProperty("arguments").TryGetProperty("x-dead-letter-exchange", out _));
        }
        await transport.Stop();
        using var response = await fixture.ManagementClient.GetAsync($"queues/{Uri.EscapeDataString(vhost)}/{Uri.EscapeDataString(endpoint.Name)}");
        Assert.Equal(System.Net.HttpStatusCode.NotFound, response.StatusCode);
    }

    [Fact]
    public async Task ReplyConsumerDetached_HealthDegraded_QueueRedeclaredBeforeAttach()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        var redeclareEntered = Completion<bool>();
        var releaseRedeclare = Completion<bool>();
        var reattached = Completion<bool>();
        var recovering = 0;
        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeReplyEndpointRedeclare = async () =>
            {
                if (Volatile.Read(ref recovering) != 0)
                {
                    redeclareEntered.TrySetResult(true);
                    await releaseRedeclare.Task.WaitAsync(SafetyTimeout);
                }
            },
            OnReplyConsumerAttached = () =>
            {
                if (Volatile.Read(ref recovering) != 0)
                {
                    reattached.TrySetResult(true);
                }
            },
        };
        await transport.Start("rmq");
        var endpoint = Endpoint() with { Name = "aster.reply." + Guid.NewGuid().ToString("N"), Temporary = true, Durable = false };
        await transport.Provisioner.Provision(endpoint);
        var received = Completion<TransportMessage>();
        await using var consumer = transport.CreateConsumer(endpoint, (message, _) => { received.TrySetResult(message); return Task.CompletedTask; });
        await consumer.Start();
        Volatile.Write(ref recovering, 1);
        try
        {
            var ownerConnection = transport.TryGetOpenConsumerConnection();
            Assert.NotNull(ownerConnection);
            await using var adminChannel = await ownerConnection.CreateChannelAsync();
            await adminChannel.QueueDeleteAsync(endpoint.Name, ifUnused: false, ifEmpty: false);
            await redeclareEntered.Task.WaitAsync(SafetyTimeout);
            var health = ((ITransportHealthProbe)(object)transport).GetHealth();
            Assert.Equal(TransportHealthStatus.Degraded, health.Status);
            Assert.Equal("reply-endpoint-detached", health.Description);
        }
        finally
        {
            releaseRedeclare.TrySetResult(true);
        }
        await reattached.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)(object)transport).GetHealth().Status);
        var envelope = Envelope();
        var sent = await transport.Publisher.Send(envelope, endpoint.Name);
        Assert.True(sent.Confirmed && sent.Routed);
        Assert.Equal(envelope.MessageId, (await received.Task.WaitAsync(SafetyTimeout)).Envelope.MessageId);
    }

    [Fact]
    public async Task Health_Probe_StartedAndStopped_FixedCodes()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        var probe = (ITransportHealthProbe)(object)transport;
        Assert.Equal(TransportHealthStatus.Unhealthy, probe.GetHealth().Status);
        await transport.Start("rmq");
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);
        await transport.Stop();
        Assert.Equal(TransportHealthStatus.Unhealthy, probe.GetHealth().Status);
        Assert.DoesNotContain(uri, probe.GetHealth().Description, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ChannelLevelRefusal_PublishWithoutWritePermission_MessagingException_NotUnavailable()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        await fixture.SetVhostPermissionsAsync(vhost, ".*", "^aster-never$", ".*");
        var error = await Assert.ThrowsAsync<MessagingException>(() => transport.Publisher.Publish(Envelope()));
        Assert.IsNotType<TransportUnavailableException>(error);
        Assert.Contains("replyCode=403", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ChannelLevelRefusal_SendAndScheduleRedelivery_WithoutWritePermission_MessagingException_NotUnavailable()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint(1000);
        await transport.Provisioner.Provision(endpoint);
        await fixture.SetVhostPermissionsAsync(vhost, ".*", "^aster-never$", ".*");

        var sendError = await Assert.ThrowsAsync<MessagingException>(() => transport.Publisher.Send(Envelope(), endpoint.Name));
        Assert.IsNotType<TransportUnavailableException>(sendError);
        Assert.Contains("replyCode=403", sendError.Message, StringComparison.Ordinal);

        var transportMessage = new TransportMessage(Envelope(), "rmq", endpoint.Name, deliveryCount: 1, redeliveryCount: 0);
        var redeliveryError = await Assert.ThrowsAsync<MessagingException>(() =>
            Scheduler(transport).ScheduleRedelivery(transportMessage, endpoint.RedeliveryIntervals[0], 1));
        Assert.IsNotType<TransportUnavailableException>(redeliveryError);
        Assert.Contains("replyCode=403", redeliveryError.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Runtime_Redelivery_TwoIntervals_DeadLetterAdmin_And_HealthProbe_EndToEnd()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var endpointName = "p6-rt-" + Guid.NewGuid().ToString("N");
        var recorder = new RuntimeRedeliveryProbe();
        var services = new ServiceCollection();
        services.AddSingleton(recorder);
        services.AddAsterMessaging(builder =>
        {
            builder.AddTransport<RabbitMqTransport>("rmq", transport => transport.ConnectionString(uri));
            builder.AddDeadLetterObserver<RuntimeDeadLetterRecorder>();
            builder.AddConsumer<RuntimeRedeliveryConsumer>();
            builder.ConfigureEndpoint<RuntimeRedeliveryConsumer>(options =>
            {
                options.Name = endpointName;
                options.Transport = "rmq";
                options.Retry = new RetryPolicyOptions { MaxAttempts = 2, InitialDelay = TimeSpan.FromMilliseconds(10), MaxDelay = TimeSpan.FromMilliseconds(10), JitterFactor = 0 };
                options.Redelivery = new RedeliveryPolicyOptions();
                options.Redelivery.Intervals.Add(TimeSpan.FromSeconds(1));
                options.Redelivery.Intervals.Add(TimeSpan.FromSeconds(2));
            });
        });

        await using var provider = services.BuildServiceProvider();
        var busState = provider.GetRequiredService<IMessageBusState>();
        var admin = provider.GetRequiredService<IDeadLetterAdmin>();
        Assert.Equal(TransportHealthStatus.Unhealthy, busState.GetTransportHealth("rmq").Status);
        await Assert.ThrowsAsync<InvalidOperationException>(() => admin.Inspect("rmq", endpointName, 10));

        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var service in hosted)
        {
            await service.StartAsync(CancellationToken.None);
        }

        try
        {
            Assert.Equal(TransportHealthStatus.Healthy, busState.GetTransportHealth("rmq").Status);
            await Assert.ThrowsAsync<ArgumentException>(() => admin.Inspect("rmq", "not-in-topology", 10));

            await provider.GetRequiredService<IPublishEndpoint>().Publish(new RuntimeRedeliveryMessage("rt-secret-body"));
            var deadLettered = await recorder.DeadLettered.Task.WaitAsync(SafetyTimeout);
            Assert.Equal(DeadLetterReason.RetriesExhausted, deadLettered.Reason);
            Assert.Equal(2, deadLettered.RedeliveryCount);
            Assert.Equal(2, deadLettered.Attempts);
            Assert.Equal(new[] { (0, 1), (0, 2), (1, 1), (1, 2), (2, 1), (2, 2) }, recorder.Attempts.ToArray());

            // The observer runs inside MessagingRuntime before the transport confirms the DLQ publish;
            // wait on a sentinel through the single-concurrency endpoint so the DLQ copy is guaranteed committed.
            await provider.GetRequiredService<IPublishEndpoint>().Publish(new RuntimeRedeliveryMessage("sentinel-dlq-flush"));
            await recorder.SentinelProcessed.Task.WaitAsync(SafetyTimeout);

            var inspected = await admin.Inspect("rmq", endpointName, 10);
            var item = Assert.Single(inspected);
            Assert.Equal(deadLettered.MessageId, item.MessageId);
            Assert.Equal("consumer-faulted", item.Reason);

            recorder.ShouldSucceed = true;
            Assert.Equal(1, await admin.Requeue("rmq", endpointName, 10));
            var recovered = await recorder.Succeeded.Task.WaitAsync(SafetyTimeout);
            Assert.Equal(deadLettered.MessageId, recovered.MessageId);
            Assert.Equal(0, recovered.RedeliveryCount);
        }
        finally
        {
            foreach (var service in hosted.Reverse())
            {
                await service.StopAsync(CancellationToken.None);
            }
        }

        Assert.Equal(TransportHealthStatus.Unhealthy, busState.GetTransportHealth("rmq").Status);
    }

    [Fact]
    public async Task Telemetry_EndToEnd_TraceThroughBroker()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var endpointName = "p6-trace-" + Guid.NewGuid().ToString("N");
        var stopped = new ConcurrentQueue<Activity>();
        var consumed = Completion<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == AsterTelemetry.MessagingSourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                if ((string?)activity.GetTagItem("aster.endpoint.name") == endpointName || activity.Kind == ActivityKind.Producer)
                {
                    stopped.Enqueue(activity);
                    if (activity.Kind == ActivityKind.Consumer && (string?)activity.GetTagItem("aster.endpoint.name") == endpointName)
                    {
                        consumed.TrySetResult(activity);
                    }
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        var services = new ServiceCollection();
        services.AddAsterMessaging(builder =>
        {
            builder.AddTransport<RabbitMqTransport>("rmq", transport => transport.ConnectionString(uri));
            builder.AddConsumer<TraceConsumer>();
            builder.ConfigureEndpoint<TraceConsumer>(options => { options.Name = endpointName; options.Transport = "rmq"; });
        });
        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        try
        {
            foreach (var service in hosted)
            {
                await service.StartAsync(CancellationToken.None);
            }
            await provider.GetRequiredService<IPublishEndpoint>().Publish(new TraceMessage("trace-body-sentinel"));
            var process = await consumed.Task.WaitAsync(SafetyTimeout);
            var producer = Assert.Single(stopped, a => a.Kind == ActivityKind.Producer && a.TraceId == process.TraceId);
            Assert.Equal(producer.SpanId, process.ParentSpanId);
            Assert.Equal("rabbitmq", process.GetTagItem("messaging.system"));
            // Privacy scan covers display names, status descriptions, tags, events and event (exception) tags.
            var surface = string.Join(" ", stopped.SelectMany(a =>
                new object?[] { a.DisplayName, a.OperationName, a.StatusDescription }
                    .Concat(a.TagObjects.Select(t => (object?)(t.Key + "=" + t.Value)))
                    .Concat(a.Events.Select(e => (object?)e.Name))
                    .Concat(a.Events.SelectMany(e => e.Tags).Select(t => (object?)(t.Key + "=" + t.Value)))
                    .Concat(a.Baggage.Select(b => (object?)(b.Key + "=" + b.Value)))));
            Assert.DoesNotContain("trace-body-sentinel", surface, StringComparison.Ordinal);
        }
        finally
        {
            foreach (var service in hosted.Reverse())
            {
                await service.StopAsync(CancellationToken.None);
            }
        }
    }

    [AsterMessage("phase6.trace", 1)]
    public sealed record TraceMessage(string Value);

    public sealed class TraceConsumer : IConsumer<TraceMessage>
    {
        public Task Consume(ConsumeContext<TraceMessage> context) => Task.CompletedTask;
    }

    [AsterMessage("phase6.runtime-redelivery", 1)]
    public sealed record RuntimeRedeliveryMessage(string Body);

    public sealed class RuntimeRedeliveryProbe
    {
        private volatile bool _shouldSucceed;

        public ConcurrentQueue<(int RedeliveryCount, int Attempt)> Attempts { get; } = new();
        public TaskCompletionSource<DeadLetterContext> DeadLettered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SentinelProcessed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<(string MessageId, int RedeliveryCount)> Succeeded { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool ShouldSucceed { get => _shouldSucceed; set => _shouldSucceed = value; }
    }

    public sealed class RuntimeRedeliveryConsumer(RuntimeRedeliveryProbe probe) : IConsumer<RuntimeRedeliveryMessage>
    {
        public Task Consume(ConsumeContext<RuntimeRedeliveryMessage> context)
        {
            if (context.Message.Body == "sentinel-dlq-flush")
            {
                probe.SentinelProcessed.TrySetResult();
                return Task.CompletedTask;
            }

            if (probe.ShouldSucceed)
            {
                probe.Succeeded.TrySetResult((context.Envelope.MessageId, context.Delivery.RedeliveryCount));
                return Task.CompletedTask;
            }

            probe.Attempts.Enqueue((context.Delivery.RedeliveryCount, context.Delivery.Attempt));
            throw new TimeoutException("transient-for-runtime-redelivery");
        }
    }

    public sealed class RuntimeDeadLetterRecorder(RuntimeRedeliveryProbe probe) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            probe.DeadLettered.TrySetResult(context);
            return Task.CompletedTask;
        }
    }
}
