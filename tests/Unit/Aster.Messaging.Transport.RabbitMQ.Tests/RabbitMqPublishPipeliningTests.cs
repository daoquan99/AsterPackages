using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqPublishPipeliningTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static MessageEnvelope CreateEnvelope(string id, string messageType = "orders.pipelined") =>
        new(
            MessageId: id,
            MessageType: messageType,
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes("{\"ok\":true}"));

    private static void UpdateMax(ref int target, int value)
    {
        int current;
        while ((current = Volatile.Read(ref target)) < value)
        {
            if (Interlocked.CompareExchange(ref target, value, current) == current)
            {
                break;
            }
        }
    }

    private static (FakeRabbitMqBroker Broker, List<(ConnectionFactory Factory, FakeRabbitMqConnection Connection)> Created, RabbitMqTestHooks Hooks) CreateHarness()
    {
        var broker = new FakeRabbitMqBroker();
        var created = new List<(ConnectionFactory Factory, FakeRabbitMqConnection Connection)>();
        var hooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                lock (created)
                {
                    created.Add((factory, conn));
                }

                return Task.FromResult<IConnection>(conn);
            },
        };
        return (broker, created, hooks);
    }

    [Fact]
    public async Task Publish_ConcurrentOnSingleSlot_PipelinesConfirmsConcurrently()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            if (current == total)
            {
                allEntered.TrySetResult();
            }

            try
            {
                await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"p-{i}")))
                .ToArray();

            // Must NOT serialize: all 8 must enter broker confirm wait concurrently.
            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            releaseConfirms.TrySetResult();

            var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);
            Assert.All(results, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Equal(total, Volatile.Read(ref maxObserved));
            Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);
            Assert.Single(created[0].Connection.Channels);
        }
        finally
        {
            releaseConfirms.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_ConcurrentDelayedConfirmsOnSingleSlot_CompletesInRoughlyOneDelayInsteadOfNDelays()
    {
        const int total = 8;
        var confirmDelay = TimeSpan.FromMilliseconds(80);
        var (broker, _, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            try
            {
                await Task.Delay(confirmDelay, ct).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");

        // Warm up exchange cache on channel 1 first so timing only measures pipelined BasicPublishAsync.
        var warmup = await transport.Publisher.Publish(CreateEnvelope("warmup"));
        Assert.True(warmup.Confirmed);
        Volatile.Write(ref maxObserved, 0);

        var sw = Stopwatch.StartNew();
        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Publish(CreateEnvelope($"timed-{i}")))
            .ToArray();
        var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);
        sw.Stop();

        Assert.All(results, r => Assert.True(r is { Confirmed: true, Routed: true }));
        Assert.Equal(total, Volatile.Read(ref maxObserved));
        // Serial execution would take >= 8 * 80 ms = 640 ms; pipelined completes well under half that.
        Assert.True(
            sw.Elapsed < TimeSpan.FromMilliseconds(320),
            $"Expected ~1x confirm delay (<320 ms) for {total} pipelined publishes, elapsed={sw.Elapsed.TotalMilliseconds:F1} ms.");

        await transport.Stop();
    }

    [Fact]
    public async Task Send_ConcurrentOnSingleSlot_PipelinesConfirmsConcurrently()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            if (current == total)
            {
                allEntered.TrySetResult();
            }

            try
            {
                await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Send(CreateEnvelope($"s-{i}"), "orders"))
                .ToArray();

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            releaseConfirms.TrySetResult();

            var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);
            Assert.All(results, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Equal(total, Volatile.Read(ref maxObserved));
            Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);
            Assert.Single(created[0].Connection.Channels);
        }
        finally
        {
            releaseConfirms.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_ConcurrentBatchesOnSingleSlot_PipelinesConfirmsConcurrently()
    {
        const int batchCount = 4;
        const int itemsPerBatch = 2;
        const int total = batchCount * itemsPerBatch;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            if (current == total)
            {
                allEntered.TrySetResult();
            }

            try
            {
                await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        try
        {
            var batchTasks = Enumerable.Range(0, batchCount)
                .Select(b => batchPublisher.PublishBatch(
                    Enumerable.Range(0, itemsPerBatch)
                        .Select(i => new TransportBatchItem(CreateEnvelope($"b-{b}-{i}"), Destination: "orders"))
                        .ToArray()))
                .ToArray();

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            releaseConfirms.TrySetResult();

            var allResults = await Task.WhenAll(batchTasks).WaitAsync(SafetyTimeout);
            Assert.All(allResults, batch => Assert.All(batch, r => Assert.True(r.Result is { Confirmed: true, Routed: true })));
            Assert.Equal(total, Volatile.Read(ref maxObserved));
            Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);
            Assert.Single(created[0].Connection.Channels);
        }
        finally
        {
            releaseConfirms.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task ScheduleRedelivery_ConcurrentOnDeadLetterPool_PipelinesConfirmsAcrossSlots()
    {
        const int total = 8; // 2 dead-letter slots -> without pipelining only 2 can enter concurrently.
        var (broker, _, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            if (current == total)
            {
                allEntered.TrySetResult();
            }

            try
            {
                await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var ep = new EndpointDefinition("orders", "rmq", [new MessageContractId("orders.pipelined", 1)], null, 1, true)
        {
            RedeliveryIntervals = [TimeSpan.FromSeconds(5)],
        };
        await transport.Provisioner.Provision(ep);

        var scheduler = (ITransportRedeliveryScheduler)transport;

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => scheduler.ScheduleRedelivery(
                    new TransportMessage(CreateEnvelope($"dlq-copy-{i}"), "rmq", "orders", 1, 0),
                    TimeSpan.FromSeconds(5),
                    1))
                .ToArray();

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            releaseConfirms.TrySetResult();

            await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);
            Assert.Equal(total, Volatile.Read(ref maxObserved));
            Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);
        }
        finally
        {
            releaseConfirms.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_ChannelShutdownWithMultiplePendingConfirms_AllFailUnavailable_NeverFalseSuccess_SlotRecreated()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdConfirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var phase = 0;

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            if (Volatile.Read(ref phase) == 0 && current == total)
            {
                allEntered.TrySetResult();
            }

            try
            {
                if (Volatile.Read(ref phase) == 0)
                {
                    await holdConfirm.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                }
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Publish(CreateEnvelope($"shut-{i}")))
            .ToArray();

        await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var ch1 = Assert.Single(pubConn.Channels);
        Assert.Equal(total, ch1.PendingPublishConfirmCount);

        // Simulate broker channel shutdown (504) while all 8 confirms are pending.
        await ch1.SimulateChannelShutdownAsync(504, "simulated broker channel shutdown");

        var exceptions = new Exception[total];
        for (var i = 0; i < total; i++)
        {
            exceptions[i] = await Assert.ThrowsAsync<TransportUnavailableException>(() => tasks[i]).WaitAsync(SafetyTimeout);
        }

        Assert.All(exceptions, ex => Assert.IsType<TransportUnavailableException>(ex));
        Assert.Equal(1L, transport.PublisherChannelResetCount);

        // Capacity must be completely restored and slot recreated on a fresh channel.
        Volatile.Write(ref phase, 1);
        var nextInFlight = 0;
        var nextAllEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nextRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            if (Interlocked.Increment(ref nextInFlight) == total)
            {
                nextAllEntered.TrySetResult();
            }

            await nextRelease.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
        };

        try
        {
            var followUp = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"after-shut-{i}")))
                .ToArray();
            await nextAllEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            nextRelease.TrySetResult();

            var followUpResults = await Task.WhenAll(followUp).WaitAsync(SafetyTimeout);
            Assert.All(followUpResults, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Equal(2, pubConn.Channels.Count);
            Assert.NotSame(ch1, pubConn.Channels[1]);
            Assert.True(pubConn.Channels[1].IsOpen);
        }
        finally
        {
            holdConfirm.TrySetResult();
            nextRelease.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Send_ChannelShutdownWithMultiplePendingConfirms_AllFailUnavailable_NeverFalseSuccess()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdConfirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            if (Interlocked.Increment(ref inFlight) == total)
            {
                allEntered.TrySetResult();
            }

            await holdConfirm.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Send(CreateEnvelope($"send-shut-{i}"), "orders"))
            .ToArray();

        await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var ch1 = Assert.Single(pubConn.Channels);
        await ch1.SimulateChannelShutdownAsync(504, "simulated broker channel shutdown");

        for (var i = 0; i < total; i++)
        {
            await Assert.ThrowsAsync<TransportUnavailableException>(() => tasks[i]).WaitAsync(SafetyTimeout);
        }

        Assert.Equal(1L, transport.PublisherChannelResetCount);

        holdConfirm.TrySetResult();
        broker.BeforeBasicPublishAsync = null;
        var recovered = await transport.Publisher.Send(CreateEnvelope("send-after"), "orders").WaitAsync(SafetyTimeout);
        Assert.True(recovered is { Confirmed: true, Routed: true });
        Assert.Equal(2, pubConn.Channels.Count);

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_ChannelShutdownWithPendingConfirms_AllFailUnavailable_NeverFalseSuccess()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdConfirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            if (Interlocked.Increment(ref inFlight) == total)
            {
                allEntered.TrySetResult();
            }

            await holdConfirm.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var items = Enumerable.Range(0, total)
            .Select(i => new TransportBatchItem(CreateEnvelope($"batch-shut-{i}"), Destination: "orders"))
            .ToArray();

        var batchTask = batchPublisher.PublishBatch(items);

        await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var ch1 = Assert.Single(pubConn.Channels);
        await ch1.SimulateChannelShutdownAsync(504, "simulated broker channel shutdown");

        var results = await batchTask.WaitAsync(SafetyTimeout);
        Assert.Equal(total, results.Count);
        Assert.All(results, r => Assert.IsType<TransportUnavailableException>(r.Error));
        Assert.Equal(1L, transport.PublisherChannelResetCount);

        holdConfirm.TrySetResult();
        broker.BeforeBasicPublishAsync = null;
        var nextBatch = await batchPublisher.PublishBatch([new TransportBatchItem(CreateEnvelope("batch-after"), "orders")]).WaitAsync(SafetyTimeout);
        Assert.True(Assert.Single(nextBatch).Result is { Confirmed: true, Routed: true });

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_BrokerNackForOneOfSeveralInFlight_FailsOnlyThatPublish_ChannelNotReset()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BasicPublishConfirmAsync = async (_, _, props, seqNo, ct) =>
        {
            if (Interlocked.Increment(ref inFlight) == total)
            {
                allEntered.TrySetResult();
            }

            await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);

            if (props.MessageId == "nack-3")
            {
                throw new PublishException(seqNo, isReturn: false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope(i == 3 ? "nack-3" : $"ok-{i}")))
                .ToArray();

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            releaseConfirms.TrySetResult();

            var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);

            for (var i = 0; i < total; i++)
            {
                if (i == 3)
                {
                    Assert.False(results[i].Confirmed);
                    Assert.True(results[i].Routed);
                }
                else
                {
                    Assert.True(results[i].Confirmed, $"Expected publish {i} to confirm.");
                    Assert.True(results[i].Routed);
                }
            }

            Assert.Equal(0L, transport.PublisherChannelResetCount);
            Assert.Single(pubConn.Channels);
            Assert.True(pubConn.Channels[0].IsOpen);
        }
        finally
        {
            releaseConfirms.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Send_BrokerReturnForOneOfSeveralInFlight_FailsRoutingOnlyForThatSend_ChannelNotReset()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BasicPublishConfirmAsync = async (_, _, props, seqNo, ct) =>
        {
            if (Interlocked.Increment(ref inFlight) == total)
            {
                allEntered.TrySetResult();
            }

            await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);

            if (props.MessageId == "return-4")
            {
                throw new PublishException(seqNo, isReturn: true);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Send(CreateEnvelope(i == 4 ? "return-4" : $"send-{i}"), "orders"))
                .ToArray();

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            releaseConfirms.TrySetResult();

            var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);

            for (var i = 0; i < total; i++)
            {
                if (i == 4)
                {
                    Assert.True(results[i].Confirmed);
                    Assert.False(results[i].Routed);
                }
                else
                {
                    Assert.True(results[i] is { Confirmed: true, Routed: true });
                }
            }

            Assert.Equal(0L, transport.PublisherChannelResetCount);
            Assert.Single(pubConn.Channels);
            Assert.True(pubConn.Channels[0].IsOpen);
        }
        finally
        {
            releaseConfirms.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_PipelinedAfterOutOfBandExchangeDelete_EvictsCacheAndAllConfirm()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        // 1. Seed _declaredExchanges cache.
        var seed = await transport.Publisher.Publish(CreateEnvelope("seed"));
        Assert.True(seed is { Confirmed: true, Routed: true });
        var ch1 = Assert.Single(pubConn.Channels);
        Assert.Equal(1, ch1.ExchangeDeclareCount);

        // 2. Simulate out-of-band exchange delete: when the first pipelined wave hits ch1, ch1 closes with 404 NOT_FOUND.
        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var triggerDelete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var simulated404 = 0;

        broker.BasicPublishConfirmAsync = async (_, _, _, _, ct) =>
        {
            if (Interlocked.Increment(ref inFlight) == total && Volatile.Read(ref simulated404) == 0)
            {
                allEntered.TrySetResult();
            }

            if (Volatile.Read(ref simulated404) == 0)
            {
                await triggerDelete.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
        };

        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Publish(CreateEnvelope($"oob-{i}")))
            .ToArray();

        await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Volatile.Write(ref simulated404, 1);
        await ch1.SimulateChannelShutdownAsync(Constants.NotFound, "NOT_FOUND - no exchange 'aster.orders.pipelined.v1'");
        triggerDelete.TrySetResult();

        var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);
        Assert.All(results, r => Assert.True(r is { Confirmed: true, Routed: true }));
        Assert.True(pubConn.Channels.Count >= 2);
        var totalDeclares = pubConn.Channels.Sum(c => c.ExchangeDeclareCount);
        Assert.True(totalDeclares >= 2, $"Expected evicted exchange to be re-declared on fresh channel, total declares={totalDeclares}.");

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_MaxInFlightPublishesPerChannel_BoundsConcurrentInFlightAndReleasesAllPermits()
    {
        const int limit = 4;
        const int total = 12;
        var (broker, _, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        var firstWaveFull = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wave = 0;

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            if (Volatile.Read(ref wave) == 0 && current == limit)
            {
                firstWaveFull.TrySetResult();
            }

            try
            {
                if (Volatile.Read(ref wave) == 0)
                {
                    await releaseFirstWave.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
                }
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = limit,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        Assert.Equal(limit, transport.AvailablePublisherInFlightPermitsForTesting);

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"bound-{i}")))
                .ToArray();

            await firstWaveFull.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await Task.Delay(50);

            Assert.Equal(limit, Volatile.Read(ref maxObserved));
            Assert.Equal(0, transport.AvailablePublisherInFlightPermitsForTesting);

            Volatile.Write(ref wave, 1);
            releaseFirstWave.TrySetResult();

            var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);
            Assert.All(results, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Equal(limit, Volatile.Read(ref maxObserved));
            Assert.Equal(limit, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            releaseFirstWave.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_ItemCountExceedingMaxInFlight_WindowsWithoutDeadlockAndBoundsInFlight()
    {
        const int limit = 4;
        const int itemCount = 10;
        var (broker, _, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        var publishedIds = new ConcurrentQueue<string>();

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            publishedIds.Enqueue(props.MessageId ?? string.Empty);
            try
            {
                await Task.Delay(25, ct).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref inFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = limit,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var items = Enumerable.Range(0, itemCount)
            .Select(i => new TransportBatchItem(CreateEnvelope($"win-{i}"), Destination: "orders"))
            .ToArray();

        var results = await batchPublisher.PublishBatch(items).WaitAsync(SafetyTimeout);

        Assert.Equal(itemCount, results.Count);
        Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));
        Assert.Equal(limit, Volatile.Read(ref maxObserved));
        Assert.Equal(limit, transport.AvailablePublisherInFlightPermitsForTesting);
        Assert.Equal(Enumerable.Range(0, itemCount).Select(i => $"win-{i}").ToArray(), publishedIds.ToArray());

        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterPublish_ConcurrentConsumerFaults_PipelinesOnDeadLetterSlotsAndRestoresPermits()
    {
        const int total = 4;
        var (broker, created, hooks) = CreateHarness();

        var dlqInFlight = 0;
        var maxDlqObserved = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (exchange, _, ct) =>
        {
            if (exchange != RabbitMqEnvelopeMapper.DeadLetterExchangeName)
            {
                return;
            }

            var current = Interlocked.Increment(ref dlqInFlight);
            UpdateMax(ref maxDlqObserved, current);
            if (current == total)
            {
                allEntered.TrySetResult();
            }

            try
            {
                await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
            }
            finally
            {
                Interlocked.Decrement(ref dlqInFlight);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 4,
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var ep = new EndpointDefinition("orders", "rmq", [new MessageContractId("orders.pipelined", 1)], PrefetchCount: 16, ConcurrentMessageLimit: total, Durable: true);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => throw new InvalidOperationException("poison"));
        await consumer.Start();

        try
        {
            for (var i = 0; i < total; i++)
            {
                var env = CreateEnvelope($"poison-{i}");
                broker.Enqueue("orders", new BrokerQueuedMessage(
                    env.MessageId,
                    env.MessageType,
                    env.SchemaVersion,
                    env.Body.ToArray(),
                    RabbitMqEnvelopeMapper.ToBasicProperties(env)));
            }

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            releaseConfirms.TrySetResult();

            var deadline = DateTime.UtcNow + SafetyTimeout;
            while (broker.DeadLetters.Count < total && DateTime.UtcNow < deadline)
            {
                await Task.Delay(20);
            }

            Assert.Equal(total, broker.DeadLetters.Count);
            Assert.Equal(total, Volatile.Read(ref maxDlqObserved));
            Assert.Equal(8, transport.AvailableDeadLetterInFlightPermitsForTesting); // 2 DLQ slots * 4 maxInFlight
        }
        finally
        {
            releaseConfirms.TrySetResult();
        }

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Publish_InFlightGateWaitTimeout_DoesNotRecordConfirmTimeoutOrPauseDurableConsumer()
    {
        var (broker, created, hooks) = CreateHarness();
        var releaseHolders = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdersEntered = 0;
        var bothHoldersInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId is "hold-1" or "hold-2")
            {
                if (Interlocked.Increment(ref holdersEntered) == 2)
                {
                    bothHoldersInFlight.TrySetResult();
                }

                await releaseHolders.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 2,
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromMilliseconds(450),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var conConn = created.Single(c => c.Factory.ClientProvidedName?.EndsWith("-consume", StringComparison.Ordinal) == true).Connection;

        var ep = new EndpointDefinition("orders", "rmq", [new MessageContractId("orders.pipelined", 1)], PrefetchCount: 16, ConcurrentMessageLimit: 1, Durable: true);
        await transport.Provisioner.Provision(ep);
        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();
        var conCh = conConn.LatestConsumerChannel!;

        // Warm up exchange cache first.
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm"))).Confirmed);

        try
        {
            // waiter starts at t=0 (timeout ~450 ms); wait 200 ms after holders enter... Wait: holders need to acquire the 2 permits FIRST at t=0,
            // Wait: if holders start at t=0 with deadline 450 ms, they would time out at t=450 ms too!
            // Give holders PublishTimeout margin by using BeforeBasicPublish delay? No: holders finish at t=350ms? Wait: then waiter gets permit at 350ms!
            // Use attempt 0 failure on waiter? Wait: simpler - have 2 holders start at t=0 (deadline 450ms), waiter starts at t=200ms? No, waiter times out AFTER holders!
            // Reverse: waiter fails attempt 0 at t=0 with BeforeBasicPublish retry delay 200ms while holders enter at t=50ms!
            // Let's keep it crystal clear:
            var waiterFailOnce = 1;
            var waiterEnteredHook = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWaiterHook = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            hooks.BeforeBasicPublish = async _ =>
            {
                if (Interlocked.Exchange(ref waiterFailOnce, 0) == 1)
                {
                    waiterEnteredHook.TrySetResult();
                    await releaseWaiterHook.Task.ConfigureAwait(false);
                    throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "retry-waiter"));
                }
            };

            // 1. waiter enters at t=0 (deadline t+450ms), fails attempt 0 before dispatch, and yields.
            var waiterTask = transport.Publisher.Publish(CreateEnvelope("waiter"));
            await waiterEnteredHook.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(220);
            releaseWaiterHook.TrySetResult();

            // 2. Simultaneously launch hold-1 & hold-2 at t~220ms (deadline t+670ms) so they hold both InFlightGate permits when waiter retries attempt 1!
            var hold1 = transport.Publisher.Publish(CreateEnvelope("hold-1"));
            var hold2 = transport.Publisher.Publish(CreateEnvelope("hold-2"));
            await bothHoldersInFlight.Task.WaitAsync(SafetyTimeout);

            // 3. waiter times out waiting on InFlightGate at t~450ms (220ms before holders' deadlines).
            var timeoutEx = await Assert.ThrowsAsync<MessagingException>(() => waiterTask).WaitAsync(SafetyTimeout);
            Assert.IsType<TimeoutException>(timeoutEx.InnerException);

            // 4. Release holders well before their t~670ms deadlines.
            releaseHolders.TrySetResult();
            var h1 = await hold1.WaitAsync(SafetyTimeout);
            var h2 = await hold2.WaitAsync(SafetyTimeout);
            Assert.True(h1.Confirmed && h2.Confirmed);

            // Wait on InFlightGate MUST NOT record confirm timeout or pause durable consumer.
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
            Assert.True(conCh.IsOpen);
            Assert.Equal(2, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            releaseHolders.TrySetResult();
        }

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Publish_OneConfirmTimesOutResettingChannel_OtherPendingFailUnavailable_PermitsRestored()
    {
        const int limit = 4;
        var (broker, created, hooks) = CreateHarness();
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var inFlight = 0;
        var allInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var p0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var phase = 0;

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId == "warm")
            {
                return;
            }

            if (Volatile.Read(ref phase) == 0)
            {
                if (props.MessageId == "to-0")
                {
                    p0Entered.TrySetResult();
                }

                if (Interlocked.Increment(ref inFlight) == limit)
                {
                    allInFlight.TrySetResult();
                }

                await hold.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = limit,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromMilliseconds(350),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm"))).Confirmed);

        try
        {
            var p0 = transport.Publisher.Publish(CreateEnvelope("to-0"));
            await p0Entered.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(150);

            var others = Enumerable.Range(1, limit - 1)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"pending-{i}")))
                .ToArray();

            await allInFlight.Task.WaitAsync(SafetyTimeout);

            var p0Ex = await Assert.ThrowsAsync<MessagingException>(() => p0).WaitAsync(SafetyTimeout);
            Assert.IsType<TimeoutException>(p0Ex.InnerException);

            // Reset triggered by p0's timeout must immediately fail all other pending confirms on that channel.
            foreach (var other in others)
            {
                await Assert.ThrowsAsync<TransportUnavailableException>(() => other).WaitAsync(SafetyTimeout);
            }

            Assert.Equal(1L, transport.PublisherChannelResetCount);
            Assert.Equal(limit, transport.AvailablePublisherInFlightPermitsForTesting);

            Volatile.Write(ref phase, 1);
            hold.TrySetResult();

            var recovered = await Task.WhenAll(Enumerable.Range(0, limit)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"rec-{i}")))).WaitAsync(SafetyTimeout);
            Assert.All(recovered, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Equal(limit, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            hold.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_ConnectionBlockedWithMultiplePendingConfirms_AllFailBlocked_PermitsRestored()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();
        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var phase = 0;

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            if (Volatile.Read(ref phase) == 0)
            {
                if (Interlocked.Increment(ref inFlight) == total)
                {
                    allEntered.TrySetResult();
                }

                await hold.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = total,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"blk-{i}")))
                .ToArray();

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(0, transport.AvailablePublisherInFlightPermitsForTesting);

            await pubConn.SimulateConnectionBlockedAsync("memory");

            for (var i = 0; i < total; i++)
            {
                var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() => tasks[i]).WaitAsync(SafetyTimeout);
                Assert.Contains("blocked", ex.Message, StringComparison.OrdinalIgnoreCase);
            }

            Assert.Equal(total, transport.AvailablePublisherInFlightPermitsForTesting);

            Volatile.Write(ref phase, 1);
            hold.TrySetResult();
            await pubConn.SimulateConnectionUnblockedAsync();

            var next = await Task.WhenAll(Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"unblk-{i}")))).WaitAsync(SafetyTimeout);
            Assert.All(next, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Equal(total, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            hold.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task DisposeAsync_WithMultiplePendingConfirms_FailsPendingCleanlyWithoutHanging()
    {
        const int total = 8;
        var (broker, created, hooks) = CreateHarness();
        var inFlight = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            if (Interlocked.Increment(ref inFlight) == total)
            {
                allEntered.TrySetResult();
            }

            await hold.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
        };

        var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = total,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(10),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");

        try
        {
            var tasks = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"disp-{i}")))
                .ToArray();

            await allEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            await transport.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);

            foreach (var task in tasks)
            {
                await Assert.ThrowsAnyAsync<Exception>(() => task).WaitAsync(SafetyTimeout);
            }
        }
        finally
        {
            hold.TrySetResult();
            await transport.DisposeAsync();
        }
    }

    [Fact]
    public async Task PublishBatch_MultiChunk_Chunk2HitsDeclareRefusal404_PreservesChunk1WithoutDuplicates()
    {
        var (broker, created, hooks) = CreateHarness();
        const int maxInFlight = 4;
        var chunk2Exchange = RabbitMqValidation.FormatContractExchangeName("orders.chunk2", 1);
        var chunk2Declares = 0;
        var chunk1Entered = 0;
        var chunk1AllEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeExchangeDeclareAsync = async (exchange, ct) =>
        {
            if (string.Equals(exchange, chunk2Exchange, StringComparison.Ordinal)
                && Interlocked.Increment(ref chunk2Declares) == 2)
            {
                var deadline = DateTime.UtcNow + SafetyTimeout;
                while (broker.Published.Count(p => p.Properties.MessageId?.StartsWith("c1-", StringComparison.Ordinal) == true) < maxInFlight
                    && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(5, ct).ConfigureAwait(false);
                }

                await Task.Delay(15, ct).ConfigureAwait(false);
                throw new OperationInterruptedException(
                    new ShutdownEventArgs(ShutdownInitiator.Peer, Constants.NotFound, "NOT_FOUND - chunk2 declare refusal"));
            }
        };

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId is not null && props.MessageId.StartsWith("c1-", StringComparison.Ordinal))
            {
                if (Interlocked.Increment(ref chunk1Entered) == maxInFlight)
                {
                    chunk1AllEntered.TrySetResult();
                }

                await releaseChunk1.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = maxInFlight,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        var declaredExchangesField = typeof(RabbitMqTransport).GetField(
            "_declaredExchanges",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        var declaredExchanges = Assert.IsAssignableFrom<ConcurrentDictionary<string, byte>>(declaredExchangesField.GetValue(transport));

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var items = new TransportBatchItem[8];
        for (var i = 0; i < 4; i++)
        {
            items[i] = new TransportBatchItem(CreateEnvelope($"c1-{i}", "orders.chunk1"), Destination: null);
        }

        for (var i = 4; i < 8; i++)
        {
            items[i] = new TransportBatchItem(CreateEnvelope($"c2-{i}", "orders.chunk2"), Destination: null);
        }

        try
        {
            var batchTask = batchPublisher.PublishBatch(items);
            await chunk1AllEntered.Task.WaitAsync(SafetyTimeout);
            declaredExchanges.TryRemove(chunk2Exchange, out _);
            releaseChunk1.TrySetResult();

            var results = await batchTask.WaitAsync(SafetyTimeout);
            Assert.Equal(8, results.Count);
            Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));
            Assert.True(Volatile.Read(ref chunk2Declares) >= 3, $"Expected initial declare + chunk2 refusal + retry declare, saw {chunk2Declares}.");

            for (var i = 0; i < 4; i++)
            {
                var id = $"c1-{i}";
                Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == id));
            }

            for (var i = 4; i < 8; i++)
            {
                var id = $"c2-{i}";
                Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == id));
            }

            Assert.Equal(maxInFlight, transport.AvailablePublisherInFlightPermitsForTesting);
            Assert.Single(created);
            await transport.Stop();
        }
        finally
        {
            releaseChunk1.TrySetResult();
        }
    }

    [Fact]
    public async Task PublishBatch_MultiChunk_Chunk2HitsTransportUnavailable_PreservesChunk1ConfirmedOutcomes()
    {
        var (broker, created, hooks) = CreateHarness();
        const int maxInFlight = 4;
        var chunk2Exchange = RabbitMqValidation.FormatContractExchangeName("orders.chunk2", 1);
        var declareCount = 0;
        var chunk1Entered = 0;
        var chunk1AllEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BeforeExchangeDeclareAsync = async (exchange, ct) =>
        {
            if (string.Equals(exchange, chunk2Exchange, StringComparison.Ordinal)
                && Interlocked.Increment(ref declareCount) >= 2)
            {
                var deadline = DateTime.UtcNow + SafetyTimeout;
                while (broker.Published.Count(p => p.Properties.MessageId?.StartsWith("u1-", StringComparison.Ordinal) == true) < maxInFlight
                    && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(5, ct).ConfigureAwait(false);
                }

                await Task.Delay(15, ct).ConfigureAwait(false);
                await created[0].Connection.SimulatePeerShutdownAsync().ConfigureAwait(false);
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "chunk2 connection lost"));
            }
        };

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId is not null && props.MessageId.StartsWith("u1-", StringComparison.Ordinal))
            {
                if (Interlocked.Increment(ref chunk1Entered) == maxInFlight)
                {
                    chunk1AllEntered.TrySetResult();
                }

                await releaseChunk1.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = maxInFlight,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        var declaredExchangesField = typeof(RabbitMqTransport).GetField(
            "_declaredExchanges",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        var declaredExchanges = Assert.IsAssignableFrom<ConcurrentDictionary<string, byte>>(declaredExchangesField.GetValue(transport));

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var items = new TransportBatchItem[8];
        for (var i = 0; i < 4; i++)
        {
            items[i] = new TransportBatchItem(CreateEnvelope($"u1-{i}", "orders.chunk1"), Destination: null);
        }

        for (var i = 4; i < 8; i++)
        {
            items[i] = new TransportBatchItem(CreateEnvelope($"u2-{i}", "orders.chunk2"), Destination: null);
        }

        try
        {
            var batchTask = batchPublisher.PublishBatch(items);
            await chunk1AllEntered.Task.WaitAsync(SafetyTimeout);
            declaredExchanges.TryRemove(chunk2Exchange, out _);
            releaseChunk1.TrySetResult();

            var results = await batchTask.WaitAsync(SafetyTimeout);
            Assert.Equal(8, results.Count);

            for (var i = 0; i < 4; i++)
            {
                Assert.Null(results[i].Error);
                Assert.True(results[i].Result is { Confirmed: true, Routed: true });
            }

            for (var i = 4; i < 8; i++)
            {
                Assert.Null(results[i].Result);
                Assert.IsType<TransportUnavailableException>(results[i].Error);
            }

            Assert.Equal(maxInFlight, transport.AvailablePublisherInFlightPermitsForTesting);
            await transport.Stop();
        }
        finally
        {
            releaseChunk1.TrySetResult();
        }
    }

    [Fact]
    public async Task PublishAndSend_WhenBasicPublishReturnsSynchronouslyFaultedTask_DoNotRetryDuplicate()
    {
        var (broker, _, hooks) = CreateHarness();
        var invocationCount = 0;

        broker.BeforeBasicPublishAsync = (_, _, _) =>
        {
            Interlocked.Increment(ref invocationCount);
            return Task.CompletedTask;
        };

        broker.BasicPublishConfirmAsync = (_, _, _, _, _) =>
            Task.FromException(new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "faulted after write")));

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 8,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");

        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Publish(CreateEnvelope("sync-fault-pub")));
        Assert.Equal(1, Volatile.Read(ref invocationCount));

        Volatile.Write(ref invocationCount, 0);
        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Send(CreateEnvelope("sync-fault-send"), "orders"));
        Assert.Equal(1, Volatile.Read(ref invocationCount));

        Assert.Equal(8, transport.AvailablePublisherInFlightPermitsForTesting);
        await transport.Stop();
    }

    [Fact]
    public async Task DisposeAsync_WhileWaitersQueuedOnInFlightGate_FailsFastWithoutTimeoutOrRawObjectDisposedException()
    {
        var (broker, _, hooks) = CreateHarness();
        const int maxInFlight = 2;
        var entered = 0;
        var bothEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdConfirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId is "hold-0" or "hold-1" && Interlocked.Increment(ref entered) == maxInFlight)
            {
                bothEntered.TrySetResult();
            }

            await holdConfirm.Task.WaitAsync(TimeSpan.FromSeconds(10), ct).ConfigureAwait(false);
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = maxInFlight,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(30),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        try
        {
            var holdingTasks = Enumerable.Range(0, maxInFlight)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"hold-{i}")))
                .ToArray();

            await bothEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var queuedPublishes = Enumerable.Range(0, 4)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"queued-{i}")))
                .ToArray();
            var queuedBatchTask = batchPublisher.PublishBatch(
                [new TransportBatchItem(CreateEnvelope("queued-b-0"), Destination: null), new TransportBatchItem(CreateEnvelope("queued-b-1"), Destination: null)]);

            await Task.Delay(30);

            var sw = Stopwatch.StartNew();
            await transport.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            sw.Stop();
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"DisposeAsync took too long: {sw.Elapsed}.");

            foreach (var queuedTask in queuedPublishes)
            {
                var ex = await Assert.ThrowsAnyAsync<Exception>(() => queuedTask).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(ex is TimeoutException or ObjectDisposedException, $"Unexpected exception type: {ex.GetType().FullName}");
            }

            var batchResults = await queuedBatchTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.All(batchResults, r =>
            {
                Assert.NotNull(r.Error);
                Assert.False(r.Error is TimeoutException or ObjectDisposedException,
                    $"Unexpected batch exception type: {r.Error?.GetType().FullName}");
            });

            foreach (var h in holdingTasks)
            {
                var ex = await Assert.ThrowsAnyAsync<Exception>(() => h).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(ex is TimeoutException or ObjectDisposedException, $"Unexpected holding exception type: {ex.GetType().FullName}");
            }
        }
        finally
        {
            holdConfirm.TrySetResult();
            await transport.DisposeAsync();
        }
    }

    [Fact]
    public async Task ConsumerPauseAndImmediateResume_WhileInFlightHandlersRunning_DrainsHandlersBeforeBatcherStopZeroDuplicates()
    {
        var broker = new FakeRabbitMqBroker();
        var created = new List<(ConnectionFactory Factory, FakeRabbitMqConnection Connection)>();
        var hooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                lock (created)
                {
                    created.Add((factory, conn));
                }

                return Task.FromResult<IConnection>(conn);
            },
        };

        const int messageCount = 4;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandlers = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelRaced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = 0;
        var deliveryCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        FakeRabbitMqConnection? pubConn = null;

        broker.BeforeBasicCancelAsync = async (_, _) =>
        {
            // Simulate publish connection recovering BEFORE BasicCancelAsync returns (races CancelBrokerSubscriptionForPauseAsync + WaitForInFlightDrainForPauseAsync).
            if (pubConn is not null)
            {
                await pubConn.SimulateRecoverySucceededAsync().ConfigureAwait(false);
                cancelRaced.TrySetResult();
            }
        };

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "pause-race",
            SeparateConsumerConnection = true,
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 8,
            ConsumerAckBatchSize = 16,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        pubConn = created.Single(c => c.Factory.ClientProvidedName == "pause-race-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "pause-race-consume").Connection;

        var ep = new EndpointDefinition(
            "orders-pause",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            deliveryCounts.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
            if (Interlocked.Increment(ref entered) == messageCount)
            {
                allEntered.TrySetResult();
            }

            await releaseHandlers.Task.WaitAsync(ct).ConfigureAwait(false);
        });

        try
        {
            await consumer.Start();
            var firstConsumeChannel = conConn.LatestConsumerChannel!;

            for (var i = 1; i <= messageCount; i++)
            {
                var env = CreateEnvelope($"pr-{i}", "orders.created");
                broker.Enqueue("orders-pause", new BrokerQueuedMessage(
                    env.MessageId,
                    env.MessageType,
                    env.SchemaVersion,
                    env.Body.ToArray(),
                    RabbitMqEnvelopeMapper.ToBasicProperties(env)));
            }

            await allEntered.Task.WaitAsync(SafetyTimeout);

            await pubConn.SimulatePeerShutdownAsync();
            await cancelRaced.Task.WaitAsync(SafetyTimeout);

            // DetachAndCloseChannelAsync must still wait for in-flight handlers before closing batcher/channel.
            await Task.Delay(50);
            Assert.True(firstConsumeChannel.IsOpen, "Consumer channel closed prematurely before in-flight handlers drained.");

            releaseHandlers.TrySetResult();

            var deadline = DateTime.UtcNow + SafetyTimeout;
            while ((firstConsumeChannel.IsOpen || firstConsumeChannel.UnackedCount > 0) && DateTime.UtcNow < deadline)
            {
                await Task.Delay(15);
            }

            Assert.False(firstConsumeChannel.IsOpen);
            Assert.Equal(0, firstConsumeChannel.UnackedCount);
            Assert.Equal(0, broker.QueueDepth("orders-pause"));

            for (var i = 1; i <= messageCount; i++)
            {
                var id = $"pr-{i}";
                Assert.True(deliveryCounts.TryGetValue(id, out var count) && count == 1,
                    $"Expected single delivery for '{id}', observed {count}.");
            }
        }
        finally
        {
            releaseHandlers.TrySetResult();
            await consumer.Stop();
            await transport.Stop();
        }
    }

    [Fact]
    public async Task Stop_WithInFlightPipelinedPublishesAndDlqCopiesDuringStopping_DrainsCleanlyWithoutPrematureAbort()
    {
        const int publishCount = 4;
        var (broker, _, hooks) = CreateHarness();
        var enteredPublishes = 0;
        var allPublishesEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dlqHandlerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseDlqHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BasicPublishConfirmAsync = async (exchange, _, _, _, ct) =>
        {
            if (exchange != RabbitMqEnvelopeMapper.DeadLetterExchangeName
                && Interlocked.Increment(ref enteredPublishes) == publishCount)
            {
                allPublishesEntered.TrySetResult();
            }

            await releaseConfirms.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 8,
            SeparateConsumerConnection = false,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var ep = new EndpointDefinition("orders-stop", "rmq", [new MessageContractId("orders.pipelined", 1)], PrefetchCount: 8, ConcurrentMessageLimit: 2, Durable: true);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, async (_, _) =>
        {
            dlqHandlerStarted.TrySetResult();
            await releaseDlqHandler.Task.WaitAsync(TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
            throw new InvalidOperationException("poison-during-stop");
        });

        try
        {
            await consumer.Start();
            var poisonEnv = CreateEnvelope("dlq-during-stop");
            broker.Enqueue("orders-stop", new BrokerQueuedMessage(
                poisonEnv.MessageId,
                poisonEnv.MessageType,
                poisonEnv.SchemaVersion,
                poisonEnv.Body.ToArray(),
                RabbitMqEnvelopeMapper.ToBasicProperties(poisonEnv)));

            var publishTasks = Enumerable.Range(0, publishCount)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"stop-drain-{i}")))
                .ToArray();

            await Task.WhenAll(allPublishesEntered.Task, dlqHandlerStarted.Task).WaitAsync(SafetyTimeout);

            var stopTask = transport.Stop();
            await Task.Delay(50);
            Assert.False(stopTask.IsCompleted);

            // Release both handler failure (invoking PublishConfirmedCopyAsync with allowWhenStopping: true)
            // and pending confirms DURING Stop() draining.
            releaseDlqHandler.TrySetResult();
            releaseConfirms.TrySetResult();

            await stopTask.WaitAsync(SafetyTimeout);
            var publishResults = await Task.WhenAll(publishTasks).WaitAsync(SafetyTimeout);
            Assert.All(publishResults, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Single(broker.DeadLetters);
            Assert.Equal("dlq-during-stop", broker.DeadLetters[0].Properties.MessageId);
        }
        finally
        {
            releaseDlqHandler.TrySetResult();
            releaseConfirms.TrySetResult();
        }
    }

    [Fact]
    public async Task Publish_WhenChannelShutdownOrphansBrokerConfirmTcs_UnblocksViaChannelShutdownTokenWithoutConfirmTimeout()
    {
        const int total = 4;
        var (broker, created, hooks) = CreateHarness();
        var entered = 0;
        var allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdConfirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var phase = 0;

        broker.BasicPublishConfirmAsync = async (_, _, _, _, ct) =>
        {
            if (Volatile.Read(ref phase) == 0)
            {
                if (Interlocked.Increment(ref entered) == total)
                {
                    allEntered.TrySetResult();
                }

                await holdConfirm.Task.WaitAsync(TimeSpan.FromSeconds(15), ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = total,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(10),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        try
        {
            var tasks504 = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"orphan-504-{i}")))
                .ToArray();
            await allEntered.Task.WaitAsync(SafetyTimeout);

            var ch1 = Assert.Single(pubConn.Channels);
            ch1.SimulateOrphanedConfirmOnClose = true;

            var sw = Stopwatch.StartNew();
            await ch1.SimulateChannelShutdownAsync(504, "simulated-orphaned-tcs-504");

            for (var i = 0; i < total; i++)
            {
                await Assert.ThrowsAsync<TransportUnavailableException>(() => tasks504[i]).WaitAsync(TimeSpan.FromSeconds(3));
            }

            sw.Stop();
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), $"Expected fast fail on channel shutdown, took {sw.Elapsed}.");
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(total, transport.AvailablePublisherInFlightPermitsForTesting);

            // Also verify 404 out-of-band orphaned-TCS recovery retries cleanly on a fresh channel.
            Volatile.Write(ref entered, 0);
            allEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var tasks404 = Enumerable.Range(0, total)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"orphan-404-{i}")))
                .ToArray();
            await allEntered.Task.WaitAsync(SafetyTimeout);

            var ch2 = pubConn.Channels[^1];
            ch2.SimulateOrphanedConfirmOnClose = true;
            Volatile.Write(ref phase, 1);
            await ch2.SimulateChannelShutdownAsync(Constants.NotFound, "NOT_FOUND - orphaned 404");

            var results404 = await Task.WhenAll(tasks404).WaitAsync(TimeSpan.FromSeconds(3));
            Assert.All(results404, r => Assert.True(r is { Confirmed: true, Routed: true }));
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(total, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            holdConfirm.TrySetResult();
            await transport.Stop();
        }
    }

    [Fact]
    public async Task PublishBatch_WhenDisposedDuringExchangeDeclare_FailsWithStoppingUnavailableNotTimeout()
    {
        var (broker, _, hooks) = CreateHarness();
        var declareEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.BeforeExchangeDeclareAsync = async (_, ct) =>
        {
            declareEntered.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(15), ct).ConfigureAwait(false);
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 4,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(10),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var batchTask = batchPublisher.PublishBatch(
            [new TransportBatchItem(CreateEnvelope("dispose-during-declare"), Destination: null)]);

        await declareEntered.Task.WaitAsync(SafetyTimeout);
        var disposeSw = Stopwatch.StartNew();
        await transport.DisposeAsync();
        disposeSw.Stop();
        Assert.True(disposeSw.Elapsed < TimeSpan.FromMilliseconds(1500), $"Expected DisposeAsync to acquire WriteGate fast without ChannelCloseTimeout stall, took {disposeSw.Elapsed}.");

        Exception? capturedError;
        try
        {
            var results = await batchTask.WaitAsync(SafetyTimeout);
            var single = Assert.Single(results);
            Assert.Null(single.Result);
            capturedError = single.Error;
        }
        catch (TransportUnavailableException unavailable)
        {
            capturedError = unavailable;
        }

        var ex = Assert.IsType<TransportUnavailableException>(capturedError);
        Assert.IsNotType<TimeoutException>(ex.InnerException);
        Assert.Contains("stopping or stopped", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
    }

    [Fact]
    public async Task Send_WhenChannelClosedUnexpectedlyBeforeShutdownEventFires_ClearsDeclaredExchangesCache()
    {
        var (broker, created, hooks) = CreateHarness();

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 8,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        // 1. Seed _declaredExchanges via an initial Publish.
        var seed = await transport.Publisher.Publish(CreateEnvelope("seed-evict"));
        Assert.True(seed is { Confirmed: true, Routed: true });
        var ch1 = Assert.Single(pubConn.Channels);
        Assert.Equal(1, ch1.ExchangeDeclareCount);

        // 2. Simulate an unexpected peer channel close (504) during Send BEFORE ChannelShutdownAsync event fires:
        //    SendCore calls ResetChannelCoreAsync / ResetChannelIfCurrentAsync, which unsubscribes ChannelShutdownAsync.
        var closedOnce = 0;
        hooks.BeforeBasicPublish = async _ =>
        {
            if (Interlocked.Exchange(ref closedOnce, 1) == 0)
            {
                await ch1.SimulatePeerShutdownBeforeEventDispatchedAsync(504, "pre-event peer channel close").ConfigureAwait(false);
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 504, "pre-event peer channel close"));
            }
        };

        var sendResult = await transport.Publisher.Send(CreateEnvelope("trigger-send"), "orders").WaitAsync(SafetyTimeout);
        Assert.True(sendResult is { Confirmed: true, Routed: true });
        Assert.Equal(2, pubConn.Channels.Count);
        var ch2 = pubConn.Channels[1];

        // 3. Subsequent Publish must re-declare the exchange because ch1 closed unexpectedly.
        hooks.BeforeBasicPublish = null;
        var afterPublish = await transport.Publisher.Publish(CreateEnvelope("after-evict")).WaitAsync(SafetyTimeout);
        Assert.True(afterPublish is { Confirmed: true, Routed: true });
        Assert.True(ch2.ExchangeDeclareCount >= 1, $"Expected _declaredExchanges eviction on unexpected channel close before shutdown event, ch2.ExchangeDeclareCount={ch2.ExchangeDeclareCount}.");

        // 4. Also verify post-dispatch unexpected 504 shutdown during Send (before ChannelShutdownAsync fires) clears _declaredExchanges.
        var postDispatchOnce = 0;
        broker.BeforeBasicPublishAsync = async (_, _, _) =>
        {
            if (Interlocked.Exchange(ref postDispatchOnce, 1) == 0)
            {
                await ch2.SimulatePeerShutdownBeforeEventDispatchedAsync(504, "post-dispatch pre-event peer close").ConfigureAwait(false);
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 504, "post-dispatch pre-event peer close"));
            }
        };

        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Send(CreateEnvelope("trigger-send-post"), "orders")).WaitAsync(SafetyTimeout);
        broker.BeforeBasicPublishAsync = null;

        var afterPostDispatch = await transport.Publisher.Publish(CreateEnvelope("after-post-evict")).WaitAsync(SafetyTimeout);
        Assert.True(afterPostDispatch is { Confirmed: true, Routed: true });
        Assert.Equal(3, pubConn.Channels.Count);
        var ch3 = pubConn.Channels[2];
        Assert.True(ch3.ExchangeDeclareCount >= 1, $"Expected _declaredExchanges eviction after post-dispatch unexpected channel close, ch3.ExchangeDeclareCount={ch3.ExchangeDeclareCount}.");

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_MultiChunk_Chunk2TimesOutWaitingForInFlightGate_DoesNotRecordConfirmTimeoutOrResetChannel()
    {
        var (broker, created, hooks) = CreateHarness();
        const int maxInFlight = 2;
        var b0InFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var b1InBeforePublish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseB1BeforePublish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseChunk1Confirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hogEnteredCount = 0;
        var bothHogsInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHogs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var b1Seen = 0;

        hooks.BeforeBasicPublish = async ct =>
        {
            // b-1 is the 2nd item of Chunk 1 (after warm): hold WriteGate here briefly so hog-1/hog-2 queue on InFlightGate AHEAD of Chunk 2.
            if (Interlocked.Increment(ref b1Seen) == 3) // 1=warm, 2=b-0, 3=b-1
            {
                b1InBeforePublish.TrySetResult();
                await releaseB1BeforePublish.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
        };

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId == "b-0")
            {
                b0InFlight.TrySetResult();
                await releaseChunk1Confirms.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
            else if (props.MessageId == "b-1")
            {
                await releaseChunk1Confirms.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
            else if (props.MessageId is "hog-1" or "hog-2")
            {
                if (Interlocked.Increment(ref hogEnteredCount) == 2)
                {
                    bothHogsInFlight.TrySetResult();
                }

                await releaseHogs.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = maxInFlight,
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromMilliseconds(600),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var conConn = created.Single(c => c.Factory.ClientProvidedName?.EndsWith("-consume", StringComparison.Ordinal) == true).Connection;
        var ep = new EndpointDefinition("orders", "rmq", [new MessageContractId("orders.pipelined", 1)], PrefetchCount: 16, ConcurrentMessageLimit: 1, Durable: true);
        await transport.Provisioner.Provision(ep);
        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();
        var conCh = conConn.LatestConsumerChannel!;

        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm"))).Confirmed);
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        try
        {
            var batchItems = new[]
            {
                new TransportBatchItem(CreateEnvelope("b-0"), Destination: null),
                new TransportBatchItem(CreateEnvelope("b-1"), Destination: null),
                new TransportBatchItem(CreateEnvelope("b-2"), Destination: null),
            };

            var batchTask = batchPublisher.PublishBatch(batchItems);
            await Task.WhenAll(b0InFlight.Task, b1InBeforePublish.Task).WaitAsync(SafetyTimeout);
            await Task.Delay(200);

            // Launch hog-1 & hog-2 while b-1 holds WriteGate (so InFlightGate permits == 0 and Chunk 2 hasn't called InFlightGate.WaitAsync yet).
            var hog1 = transport.Publisher.Publish(CreateEnvelope("hog-1"));
            var hog2 = transport.Publisher.Publish(CreateEnvelope("hog-2"));
            await Task.Delay(30);

            // Release b-1 from BeforeBasicPublish -> Chunk 1 finishes emitting b-1, releases WriteGate, then Chunk 2 queues behind hog-1/hog-2.
            releaseB1BeforePublish.TrySetResult();
            await Task.Delay(20);

            // Release Chunk 1 confirms -> b-0 and b-1 confirm; hog-1 & hog-2 acquire both InFlightGate permits ahead of Chunk 2.
            releaseChunk1Confirms.TrySetResult();
            await bothHogsInFlight.Task.WaitAsync(SafetyTimeout);

            var results = await batchTask.WaitAsync(SafetyTimeout);
            Assert.Equal(3, results.Count);
            Assert.True(results[0].Result is { Confirmed: true, Routed: true });
            Assert.True(results[1].Result is { Confirmed: true, Routed: true });
            var b2Err = Assert.IsType<TransportUnavailableException>(results[2].Error);
            Assert.IsType<TimeoutException>(b2Err.InnerException);

            // Chunk 2 timed out waiting on client InFlightGate (NOT broker confirm): must NOT record confirm timeout, pause consumer, or reset healthy channel!
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(0L, transport.PublisherChannelResetCount);
            Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
            Assert.True(conCh.IsOpen);

            releaseHogs.TrySetResult();
            var h1 = await hog1.WaitAsync(SafetyTimeout);
            var h2 = await hog2.WaitAsync(SafetyTimeout);
            Assert.True(h1.Confirmed && h2.Confirmed);
            Assert.Equal(maxInFlight, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            releaseB1BeforePublish.TrySetResult();
            releaseChunk1Confirms.TrySetResult();
            releaseHogs.TrySetResult();
        }

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_WhenChannelDisposedBeforeInnerLoopCloseReasonRead_MapsToTransportUnavailableNotObjectDisposedException()
    {
        var (broker, created, hooks) = CreateHarness();
        var emitIndex = 0;

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 8,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        // Warm up ch1 and configure CloseReason to throw ObjectDisposedException once disposed (mirrors RabbitMQ.Client AutorecoveringChannel).
        Assert.True((await transport.Publisher.Send(CreateEnvelope("warm-dispose"), "orders")).Confirmed);
        var ch1 = Assert.Single(pubConn.Channels);
        ch1.ThrowObjectDisposedOnCloseReasonAfterDispose = true;

        hooks.BeforeBasicPublish = async _ =>
        {
            if (Interlocked.Increment(ref emitIndex) == 2)
            {
                await ch1.SimulateChannelShutdownAsync(320, "CONNECTION_FORCED").ConfigureAwait(false);
            }
        };

        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(CreateEnvelope("d-0"), Destination: "orders"),
            new TransportBatchItem(CreateEnvelope("d-1"), Destination: "orders"),
            new TransportBatchItem(CreateEnvelope("d-2"), Destination: "orders"),
            new TransportBatchItem(CreateEnvelope("d-3"), Destination: "orders"),
        ]).WaitAsync(SafetyTimeout);

        Assert.Equal(4, results.Count);
        Assert.IsType<TransportUnavailableException>(results[1].Error);
        Assert.IsType<TransportUnavailableException>(results[2].Error);
        Assert.IsType<TransportUnavailableException>(results[3].Error);
        Assert.Equal(8, transport.AvailablePublisherInFlightPermitsForTesting);

        await transport.Stop();
    }
}
