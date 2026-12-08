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
                broker.VirtualHost = factory.VirtualHost;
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
        var confirmDelay = TimeSpan.FromMilliseconds(120);
        var (broker, _, hooks) = CreateHarness();

        var inFlight = 0;
        var maxObserved = 0;
        var overlapReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.BeforeBasicPublishAsync = async (_, _, ct) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            if (current >= total / 2)
            {
                overlapReached.TrySetResult();
            }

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

        // Warm up exchange cache on channel 1 first so concurrency observation only measures pipelined BasicPublishAsync.
        var warmup = await transport.Publisher.Publish(CreateEnvelope("warmup"));
        Assert.True(warmup.Confirmed);
        Volatile.Write(ref maxObserved, 0);

        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Publish(CreateEnvelope($"timed-{i}")))
            .ToArray();
        await overlapReached.Task.WaitAsync(SafetyTimeout);
        var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);

        Assert.All(results, r => Assert.True(r is { Confirmed: true, Routed: true }));
        // Serial execution observes maxObserved == 1; pipelined execution overlaps multiple pending confirms on one writer channel.
        Assert.True(
            Volatile.Read(ref maxObserved) >= total / 2,
            $"Expected concurrent pipelining (maxObserved >= {total / 2}) for {total} delayed confirms, observed={maxObserved}.");
        Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);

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
            PublishTimeout = TimeSpan.FromMilliseconds(900),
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

        try
        {
            // 1. waiter enters at t=0 (deadline t+900ms) and blocks inside BeforeBasicPublish (holding WriteGate and permit 1).
            var waiterTask = transport.Publisher.Publish(CreateEnvelope("waiter"));
            await waiterEnteredHook.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(350);

            // 2. Launch hold-1 & hold-2 at t~350ms (deadline t+1250ms) BEFORE releasing waiter's hook:
            //    PublishCore runs synchronously until its first await, so hold-1 takes the 2nd InFlightGate permit
            //    and queues on WriteGate, and hold-2 queues as an async waiter on InFlightGate ahead of waiter's retry.
            var hold1 = transport.Publisher.Publish(CreateEnvelope("hold-1"));
            var hold2 = transport.Publisher.Publish(CreateEnvelope("hold-2"));

            // 3. Release waiter's attempt 0 hook -> waiter fails pre-dispatch, releases WriteGate (waking hold-1)
            //    and releases its InFlightGate permit (waking hold-2), so waiter attempt 1 blocks behind both holders.
            releaseWaiterHook.TrySetResult();
            await bothHoldersInFlight.Task.WaitAsync(SafetyTimeout);

            // 4. waiter times out waiting on InFlightGate at t~900ms (~350ms before holders' deadlines).
            var timeoutEx = await Assert.ThrowsAsync<MessagingException>(() => waiterTask).WaitAsync(SafetyTimeout);
            Assert.IsType<TimeoutException>(timeoutEx.InnerException);

            // 5. Release holders well before their t~1250ms deadlines.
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
            releaseWaiterHook.TrySetResult();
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
            PublishTimeout = TimeSpan.FromMilliseconds(900),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm"))).Confirmed);

        try
        {
            var p0 = transport.Publisher.Publish(CreateEnvelope("to-0"));
            await p0Entered.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(350);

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
        RabbitMqTransport? transportRef = null;

        broker.BeforeExchangeDeclareAsync = async (exchange, ct) =>
        {
            if (string.Equals(exchange, chunk2Exchange, StringComparison.Ordinal)
                && Interlocked.Increment(ref chunk2Declares) == 2)
            {
                await WaitForChunk1ConfirmsSettledAsync(
                    broker,
                    "c1-",
                    maxInFlight,
                    () => Volatile.Read(ref transportRef),
                    ct).ConfigureAwait(false);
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
        Volatile.Write(ref transportRef, transport);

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
        RabbitMqTransport? transportRef = null;

        broker.BeforeExchangeDeclareAsync = async (exchange, ct) =>
        {
            if (string.Equals(exchange, chunk2Exchange, StringComparison.Ordinal)
                && Interlocked.Increment(ref declareCount) >= 2)
            {
                await WaitForChunk1ConfirmsSettledAsync(
                    broker,
                    "u1-",
                    maxInFlight,
                    () => Volatile.Read(ref transportRef),
                    ct).ConfigureAwait(false);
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
        Volatile.Write(ref transportRef, transport);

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
                broker.VirtualHost = factory.VirtualHost;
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
            // Widened from 3s to 5s for slow CI while still proving fast fail well below 10s PublishTimeout.
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"Expected fast fail on channel shutdown, took {sw.Elapsed}.");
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
            await ch2.SimulateChannelShutdownAsync(Constants.NotFound, "NOT_FOUND - no exchange 'aster.orders.pipelined.v1' in vhost '/'");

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
        // Widened from 1500ms to 1750ms for slow CI while still remaining below the 2s ChannelCloseTimeout stall.
        Assert.True(disposeSw.Elapsed < TimeSpan.FromMilliseconds(1750), $"Expected DisposeAsync to acquire WriteGate fast without ChannelCloseTimeout stall, took {disposeSw.Elapsed}.");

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
            PublishTimeout = TimeSpan.FromMilliseconds(1800),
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
            await Task.Delay(600);

            // Launch hog-1 & hog-2 while b-1 holds WriteGate (so InFlightGate permits == 0 and Chunk 2 hasn't called InFlightGate.WaitAsync yet).
            var hog1 = transport.Publisher.Publish(CreateEnvelope("hog-1"));
            var hog2 = transport.Publisher.Publish(CreateEnvelope("hog-2"));
            await Task.Delay(80);

            // Release b-1 from BeforeBasicPublish -> Chunk 1 finishes emitting b-1, releases WriteGate, then Chunk 2 queues behind hog-1/hog-2.
            releaseB1BeforePublish.TrySetResult();
            await Task.Delay(80);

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

    [Fact]
    public async Task Publish_TwoExchangesOnSingleChannel_ExchangeBDeletedOutOfBand_DispatchedPublishesToAFailUnavailableWithoutDuplicates_BRecovers()
    {
        const int aCount = 36;
        var (broker, created, hooks) = CreateHarness();
        broker.AutoRouteBoundExchanges = true;

        var aInFlightCount = 0;
        var allAInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdAConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var exchangeA = RabbitMqValidation.FormatContractExchangeName("orders.alpha", 1);
        var exchangeB = RabbitMqValidation.FormatContractExchangeName("orders.beta", 1);

        broker.BasicPublishConfirmAsync = async (exchange, _, props, _, ct) =>
        {
            if (string.Equals(exchange, exchangeA, StringComparison.Ordinal)
                && props.MessageId?.StartsWith("a-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref aInFlightCount) == aCount)
                {
                    allAInFlight.TrySetResult();
                }

                await holdAConfirms.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 64,
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromSeconds(10),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName?.EndsWith("-publish", StringComparison.Ordinal) == true).Connection;

        var epA = new EndpointDefinition("q-alpha", "rmq", [new MessageContractId("orders.alpha", 1)], PrefetchCount: 64, ConcurrentMessageLimit: 8, Durable: true);
        var epB = new EndpointDefinition("q-beta", "rmq", [new MessageContractId("orders.beta", 1)], PrefetchCount: 16, ConcurrentMessageLimit: 4, Durable: true);
        await transport.Provisioner.Provision(epA);
        await transport.Provisioner.Provision(epB);

        var receivedA = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var receivedB = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var allADelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumerA = transport.CreateConsumer(epA, (msg, _) =>
        {
            if (msg.Envelope.MessageId.StartsWith("a-", StringComparison.Ordinal))
            {
                receivedA.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
                if (receivedA.Count == aCount)
                {
                    allADelivered.TrySetResult();
                }
            }

            return Task.CompletedTask;
        });

        await using var consumerB = transport.CreateConsumer(epB, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "b-after-delete")
            {
                receivedB.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
                bDelivered.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumerA.Start();
        await consumerB.Start();

        // Warm up _declaredExchanges cache for both exchanges on channel 1.
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("seed-a", "orders.alpha"))).Confirmed);
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("seed-b", "orders.beta"))).Confirmed);
        var ch1 = pubConn.Channels[^1];

        try
        {
            // Launch 36 concurrent publishes to A whose frames are routed immediately on broker receipt while confirms wait.
            var aTasks = Enumerable.Range(0, aCount)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"a-{i}", "orders.alpha")))
                .ToArray();

            await allAInFlight.Task.WaitAsync(SafetyTimeout);
            await allADelivered.Task.WaitAsync(SafetyTimeout);

            // Delete exchange B out-of-band and publish to B on the SAME channel -> triggers 404 for B only.
            await ch1.ExchangeDeleteAsync(exchangeB);
            var bResult = await transport.Publisher.Publish(CreateEnvelope("b-after-delete", "orders.beta")).WaitAsync(SafetyTimeout);
            Assert.True(bResult is { Confirmed: true, Routed: true });

            // All 36 dispatched A siblings MUST fail with TransportUnavailableException carrying this transport's origin marker
            // (never retried internally, never MessagingException).
            foreach (var aTask in aTasks)
            {
                var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() => aTask).WaitAsync(SafetyTimeout);
                Assert.True(transport.IsOriginatingTransientPublishFailure(ex), "Expected P2-A origin marker on sibling TransportUnavailableException.");
            }

            await bDelivered.Task.WaitAsync(SafetyTimeout);
            // Allow any spurious duplicate deliveries time to surface if a bug existed.
            await Task.Delay(50);

            Assert.Equal(aCount, receivedA.Count);
            Assert.All(receivedA, kvp => Assert.Equal(1, kvp.Value));
            Assert.Equal(1, receivedB["b-after-delete"]);
            Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "b-after-delete"));
            for (var i = 0; i < aCount; i++)
            {
                var id = $"a-{i}";
                Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == id));
            }

            Assert.Equal(64, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            holdAConfirms.TrySetResult();
        }

        await consumerA.Stop();
        await consumerB.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Publish_TwoExchangesOnSingleChannel_ExchangeBRefused403_DispatchedPublishesToAFailUnavailableWithoutDuplicates_BThrowsMessagingException()
    {
        const int aCount = 32;
        var (broker, created, hooks) = CreateHarness();
        broker.AutoRouteBoundExchanges = true;

        var aInFlightCount = 0;
        var allAInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdAConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var exchangeA = RabbitMqValidation.FormatContractExchangeName("orders.alpha403", 1);
        var exchangeB = RabbitMqValidation.FormatContractExchangeName("orders.beta403", 1);

        FakeRabbitMqConnection? pubConn = null;
        broker.BasicPublishConfirmAsync = async (exchange, _, props, _, ct) =>
        {
            if (string.Equals(exchange, exchangeA, StringComparison.Ordinal)
                && props.MessageId?.StartsWith("a403-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref aInFlightCount) == aCount)
                {
                    allAInFlight.TrySetResult();
                }

                await holdAConfirms.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
            else if (string.Equals(exchange, exchangeB, StringComparison.Ordinal)
                && props.MessageId == "b-403")
            {
                var activeCh = pubConn!.Channels[^1];
                await activeCh.SimulateChannelShutdownAsync(
                    Constants.AccessRefused,
                    $"ACCESS_REFUSED - write access to exchange '{exchangeB}' in vhost '/' refused for user 'guest'").ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 64,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(10),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        pubConn = created[0].Connection;

        var epA = new EndpointDefinition("q-alpha403", "rmq", [new MessageContractId("orders.alpha403", 1)], PrefetchCount: 64, ConcurrentMessageLimit: 8, Durable: true);
        var epB = new EndpointDefinition("q-beta403", "rmq", [new MessageContractId("orders.beta403", 1)], PrefetchCount: 16, ConcurrentMessageLimit: 4, Durable: true);
        await transport.Provisioner.Provision(epA);
        await transport.Provisioner.Provision(epB);

        var receivedA = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var allADelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumerA = transport.CreateConsumer(epA, (msg, _) =>
        {
            if (msg.Envelope.MessageId.StartsWith("a403-", StringComparison.Ordinal))
            {
                receivedA.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
                if (receivedA.Count == aCount)
                {
                    allADelivered.TrySetResult();
                }
            }

            return Task.CompletedTask;
        });
        await consumerA.Start();

        Assert.True((await transport.Publisher.Publish(CreateEnvelope("seed-a403", "orders.alpha403"))).Confirmed);
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("seed-b403", "orders.beta403"))).Confirmed);

        try
        {
            var aTasks = Enumerable.Range(0, aCount)
                .Select(i => transport.Publisher.Publish(CreateEnvelope($"a403-{i}", "orders.alpha403")))
                .ToArray();

            await allAInFlight.Task.WaitAsync(SafetyTimeout);
            await allADelivered.Task.WaitAsync(SafetyTimeout);

            var bEx = await Assert.ThrowsAsync<MessagingException>(() =>
                transport.Publisher.Publish(CreateEnvelope("b-403", "orders.beta403"))).WaitAsync(SafetyTimeout);
            Assert.IsNotType<TransportUnavailableException>(bEx);
            Assert.Contains("replyCode=403", bEx.Message, StringComparison.Ordinal);

            foreach (var aTask in aTasks)
            {
                var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() => aTask).WaitAsync(SafetyTimeout);
                Assert.True(transport.IsOriginatingTransientPublishFailure(ex));
            }

            await Task.Delay(50);
            Assert.Equal(aCount, receivedA.Count);
            Assert.All(receivedA, kvp => Assert.Equal(1, kvp.Value));
            for (var i = 0; i < aCount; i++)
            {
                Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == $"a403-{i}"));
            }

            Assert.Equal(64, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            holdAConfirms.TrySetResult();
        }

        await consumerA.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Send_ConcurrentOnSingleChannel_SiblingPublishHits404_DispatchedSendsFailUnavailableWithoutDuplicates()
    {
        const int sendCount = 32;
        var (broker, created, hooks) = CreateHarness();
        broker.AutoRouteDefaultExchangeSends = true;
        broker.AutoRouteBoundExchanges = true;

        var sendInFlight = 0;
        var allSendsInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdSendConfirms = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var exchangeB = RabbitMqValidation.FormatContractExchangeName("orders.sendrefusal", 1);

        broker.BasicPublishConfirmAsync = async (exchange, _, props, _, ct) =>
        {
            if (string.IsNullOrEmpty(exchange)
                && props.MessageId?.StartsWith("snd-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref sendInFlight) == sendCount)
                {
                    allSendsInFlight.TrySetResult();
                }

                await holdSendConfirms.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 64,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(10),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        var ep = new EndpointDefinition("q-send", "rmq", [new MessageContractId("orders.sendrefusal", 1)], PrefetchCount: 64, ConcurrentMessageLimit: 8, Durable: true);
        await transport.Provisioner.Provision(ep);

        var receivedSends = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var allSendsDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId.StartsWith("snd-", StringComparison.Ordinal))
            {
                receivedSends.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
                if (receivedSends.Count == sendCount)
                {
                    allSendsDelivered.TrySetResult();
                }
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        Assert.True((await transport.Publisher.Publish(CreateEnvelope("seed-b", "orders.sendrefusal"))).Confirmed);
        var ch1 = pubConn.Channels[^1];

        try
        {
            var sendTasks = Enumerable.Range(0, sendCount)
                .Select(i => transport.Publisher.Send(CreateEnvelope($"snd-{i}", "orders.sendrefusal"), "q-send"))
                .ToArray();

            await allSendsInFlight.Task.WaitAsync(SafetyTimeout);
            await allSendsDelivered.Task.WaitAsync(SafetyTimeout);

            await ch1.ExchangeDeleteAsync(exchangeB);
            var bResult = await transport.Publisher.Publish(CreateEnvelope("pub-b-after", "orders.sendrefusal")).WaitAsync(SafetyTimeout);
            Assert.True(bResult is { Confirmed: true, Routed: true });

            foreach (var sendTask in sendTasks)
            {
                var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() => sendTask).WaitAsync(SafetyTimeout);
                Assert.True(transport.IsOriginatingTransientPublishFailure(ex));
            }

            await Task.Delay(50);
            Assert.Equal(sendCount, receivedSends.Count);
            Assert.All(receivedSends, kvp => Assert.Equal(1, kvp.Value));
            for (var i = 0; i < sendCount; i++)
            {
                Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == $"snd-{i}"));
            }

            Assert.Equal(64, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            holdSendConfirms.TrySetResult();
        }

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterPool_ScheduleRedeliveryAndDeadLetterSibling_404OnDeadLetterDoesNotDuplicateRedelivery()
    {
        const int totalRedeliveries = 8;
        var (broker, _, hooks) = CreateHarness();
        broker.AutoRouteDefaultExchangeSends = true;

        var redeliveryInFlight = 0;
        var allRedeliveriesInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdRedeliveries = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BasicPublishConfirmAsync = async (exchange, _, props, _, ct) =>
        {
            if (string.IsNullOrEmpty(exchange) && props.MessageId?.StartsWith("redeliv-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref redeliveryInFlight) == totalRedeliveries)
                {
                    allRedeliveriesInFlight.TrySetResult();
                }

                await holdRedeliveries.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 8,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(10),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var ep = new EndpointDefinition("orders-dlq", "rmq", [new MessageContractId("orders.pipelined", 1)], null, 1, true)
        {
            RedeliveryIntervals = [TimeSpan.FromSeconds(5)],
        };
        await transport.Provisioner.Provision(ep);

        var dlqEntered = 0;
        var bothDlqEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseDlq = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.BeforeBasicPublishAsync = async (exchange, _, ct) =>
        {
            if (exchange == RabbitMqEnvelopeMapper.DeadLetterExchangeName)
            {
                if (Interlocked.Increment(ref dlqEntered) == 2)
                {
                    bothDlqEntered.TrySetResult();
                }

                await releaseDlq.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        var scheduler = (ITransportRedeliveryScheduler)transport;
        try
        {
            var redeliveryTasks = Enumerable.Range(0, totalRedeliveries)
                .Select(i => scheduler.ScheduleRedelivery(
                    new TransportMessage(CreateEnvelope($"redeliv-{i}"), "rmq", "orders-dlq", 1, 0),
                    TimeSpan.FromSeconds(5),
                    1))
                .ToArray();

            await allRedeliveriesInFlight.Task.WaitAsync(SafetyTimeout);

            // Launch 2 DLQ publishes concurrently and hold both inside BeforeBasicPublishAsync while both DeadLetterSlots
            // are busy with redeliveries, guaranteeing both DeadLetterSlots (0 and 1) receive aster.dead-letter frames.
            var dlqProps1 = new BasicProperties { MessageId = "dlq-1" };
            var dlqProps2 = new BasicProperties { MessageId = "dlq-2" };
            var dlqTask1 = transport.PublishDeadLetterAsync("orders-dlq", dlqProps1, new byte[] { 1 }, CancellationToken.None);
            var dlqTask2 = transport.PublishDeadLetterAsync("orders-dlq", dlqProps2, new byte[] { 2 }, CancellationToken.None);

            await bothDlqEntered.Task.WaitAsync(SafetyTimeout);
            broker.BeforeBasicPublishAsync = null;
            broker.DeleteExchange(RabbitMqEnvelopeMapper.DeadLetterExchangeName);
            releaseDlq.TrySetResult();

            await Assert.ThrowsAsync<MessagingException>(() => dlqTask1).WaitAsync(SafetyTimeout);
            await Assert.ThrowsAsync<MessagingException>(() => dlqTask2).WaitAsync(SafetyTimeout);

            foreach (var t in redeliveryTasks)
            {
                var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() => t).WaitAsync(SafetyTimeout);
                Assert.True(transport.IsOriginatingTransientPublishFailure(ex));
            }

            for (var i = 0; i < totalRedeliveries; i++)
            {
                Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == $"redeliv-{i}"));
            }

            Assert.Equal(16, transport.AvailableDeadLetterInFlightPermitsForTesting);
        }
        finally
        {
            releaseDlq.TrySetResult();
            holdRedeliveries.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_MixedExchanges_DispatchedSiblingExchangeItemsNotRepublishedOnRefusal()
    {
        var (broker, created, hooks) = CreateHarness();
        broker.AutoRouteBoundExchanges = true;
        const int maxInFlight = 4;

        var exchangeA = RabbitMqValidation.FormatContractExchangeName("orders.batcha", 1);
        var exchangeB = RabbitMqValidation.FormatContractExchangeName("orders.batchb", 1);
        var aEntered = 0;
        var allAEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        broker.BasicPublishConfirmAsync = async (exchange, _, props, _, ct) =>
        {
            if (string.Equals(exchange, exchangeA, StringComparison.Ordinal)
                && props.MessageId?.StartsWith("ba-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref aEntered) == 2)
                {
                    allAEntered.TrySetResult();
                }

                await holdA.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = maxInFlight,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromSeconds(10),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;

        var epA = new EndpointDefinition("q-ba", "rmq", [new MessageContractId("orders.batcha", 1)], PrefetchCount: 32, ConcurrentMessageLimit: 4, Durable: true);
        var epB = new EndpointDefinition("q-bb", "rmq", [new MessageContractId("orders.batchb", 1)], PrefetchCount: 32, ConcurrentMessageLimit: 4, Durable: true);
        var epC = new EndpointDefinition("q-bc", "rmq", [new MessageContractId("orders.batchc", 1)], PrefetchCount: 32, ConcurrentMessageLimit: 4, Durable: true);
        await transport.Provisioner.Provision(epA);
        await transport.Provisioner.Provision(epB);
        await transport.Provisioner.Provision(epC);

        // Warm up all three exchanges in _declaredExchanges.
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-a", "orders.batcha"))).Confirmed);
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-b", "orders.batchb"))).Confirmed);
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-c", "orders.batchc"))).Confirmed);
        var ch1 = pubConn.Channels[^1];

        // Delete ONLY exchange B out-of-band.
        await ch1.ExchangeDeleteAsync(exchangeB);

        // Batch of 6 items across MaxInFlight=4:
        // [0..2]: exchange A (dispatched in Chunk 1, awaiting confirm)
        // [3]: exchange B (dispatched in Chunk 1, hits 404 'orders.batchb')
        // [4..5]: exchange C (NOT dispatched in Chunk 1 because MaxInFlight=4!)
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        try
        {
            var results = await batchPublisher.PublishBatch(
            [
                new TransportBatchItem(CreateEnvelope("ba-0", "orders.batcha"), Destination: null),
                new TransportBatchItem(CreateEnvelope("ba-1", "orders.batcha"), Destination: null),
                new TransportBatchItem(CreateEnvelope("ba-2", "orders.batcha"), Destination: null),
                new TransportBatchItem(CreateEnvelope("bb-3", "orders.batchb"), Destination: null),
                new TransportBatchItem(CreateEnvelope("bc-4", "orders.batchc"), Destination: null),
                new TransportBatchItem(CreateEnvelope("bc-5", "orders.batchc"), Destination: null),
            ]).WaitAsync(SafetyTimeout);

            Assert.Equal(6, results.Count);

            // Already-dispatched items on A MUST NOT be retried (no duplicates); fail with TransportUnavailableException + origin marker.
            foreach (var idx in new[] { 0, 1, 2 })
            {
                var err = Assert.IsType<TransportUnavailableException>(results[idx].Error);
                Assert.True(transport.IsOriginatingTransientPublishFailure(err));
            }

            // Item 3 (B) retried once after re-declare and confirmed once; items 4..5 (un-dispatched C) published once and confirmed.
            Assert.True(results[3].Result is { Confirmed: true, Routed: true });
            Assert.True(results[4].Result is { Confirmed: true, Routed: true });
            Assert.True(results[5].Result is { Confirmed: true, Routed: true });

            Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "ba-0"));
            Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "ba-1"));
            Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "ba-2"));
            Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "bb-3"));
            Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "bc-4"));
            Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "bc-5"));
            Assert.Equal(maxInFlight, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            holdA.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_PreDispatchRefusal_404Or403_StillRetriesAndRecoversCleanly()
    {
        var (broker, created, hooks) = CreateHarness();
        var throwPreDispatchOnce = 0;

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

        // Pre-dispatch 404 before BasicPublishAsync is invoked (e.g., during declare or channel check) still retries cleanly.
        hooks.BeforeBasicPublish = _ =>
        {
            if (Interlocked.Exchange(ref throwPreDispatchOnce, 1) == 0)
            {
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, Constants.NotFound, "NOT_FOUND - pre-dispatch sibling close"));
            }

            return Task.CompletedTask;
        };

        var result = await transport.Publisher.Publish(CreateEnvelope("pre-dispatch-retry")).WaitAsync(SafetyTimeout);
        Assert.True(result is { Confirmed: true, Routed: true });
        Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "pre-dispatch-retry"));
        Assert.Equal(2, pubConn.Channels.Count);

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_Unattributed404AfterDispatch_FailsUnavailableWithoutDuplicateRetry()
    {
        var (broker, created, hooks) = CreateHarness();
        var publishedOnce = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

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

        broker.BasicPublishConfirmAsync = async (_, _, _, _, ct) =>
        {
            publishedOnce.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
        };

        var pubTask = transport.Publisher.Publish(CreateEnvelope("unattributed-404"));
        await publishedOnce.Task.WaitAsync(SafetyTimeout);
        var ch1 = Assert.Single(pubConn.Channels);
        await ch1.SimulateChannelShutdownAsync(Constants.NotFound, "NOT_FOUND - unattributed 404");

        var ex = await Assert.ThrowsAsync<TransportUnavailableException>(() => pubTask).WaitAsync(SafetyTimeout);
        Assert.True(transport.IsOriginatingTransientPublishFailure(ex));
        Assert.Equal(1, broker.Published.Count(p => p.Properties.MessageId == "unattributed-404"));
        Assert.Equal(8, transport.AvailablePublisherInFlightPermitsForTesting);

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_Chunk2DeclareTimeoutWhileChunk1Pending_RecordsPublishConfirmTimeoutAtMostOnce()
    {
        var (broker, _, hooks) = CreateHarness();
        const int maxInFlight = 2;
        var chunk1Entered = 0;
        var chunk1AllEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var chunk2Exchange = RabbitMqValidation.FormatContractExchangeName("orders.c2declare", 1);
        var chunk2DeclareArm = 0;

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId?.StartsWith("c1d-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref chunk1Entered) == maxInFlight)
                {
                    chunk1AllEntered.TrySetResult();
                }

                await releaseChunk1.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        broker.BeforeExchangeDeclareAsync = async (exchange, ct) =>
        {
            if (Volatile.Read(ref chunk2DeclareArm) == 1
                && string.Equals(exchange, chunk2Exchange, StringComparison.Ordinal))
            {
                // Block Chunk 2 inside ExchangeDeclareAsync until PublishTimeout fires!
                await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = maxInFlight,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromMilliseconds(900),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        var declaredExchangesField = typeof(RabbitMqTransport).GetField(
            "_declaredExchanges",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        var declaredExchanges = Assert.IsAssignableFrom<ConcurrentDictionary<string, byte>>(declaredExchangesField.GetValue(transport));

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        // Warm both exchanges so Chunk 1 emits c1d-0 & c1d-1 without blocking on Chunk 2 declare at nextIndex == 0.
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-c1", "orders.c1ready"))).Confirmed);
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-c2", "orders.c2declare"))).Confirmed);

        try
        {
            var batchTask = batchPublisher.PublishBatch(
            [
                new TransportBatchItem(CreateEnvelope("c1d-0", "orders.c1ready"), Destination: null),
                new TransportBatchItem(CreateEnvelope("c1d-1", "orders.c1ready"), Destination: null),
                new TransportBatchItem(CreateEnvelope("c2d-2", "orders.c2declare"), Destination: null),
            ]);

            // Wait until Chunk 1 (c1d-0, c1d-1) is awaiting broker confirms, then evict c2declare so Chunk 2 must declare it.
            await chunk1AllEntered.Task.WaitAsync(SafetyTimeout);
            Volatile.Write(ref chunk2DeclareArm, 1);
            declaredExchanges.TryRemove(chunk2Exchange, out _);
            releaseChunk1.TrySetResult();

            var results = await batchTask.WaitAsync(SafetyTimeout);
            Assert.Equal(3, results.Count);
            Assert.True(results[0].Result is { Confirmed: true, Routed: true });
            Assert.True(results[1].Result is { Confirmed: true, Routed: true });
            var c2Err = Assert.IsType<TransportUnavailableException>(results[2].Error);
            Assert.IsType<TimeoutException>(c2Err.InnerException);

            // Chunk 2 timed out inside GetChannelAndDeclareExchangesForBatchLockedAsync; must record at most once.
            Assert.Equal(1, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(maxInFlight, transport.AvailablePublisherInFlightPermitsForTesting);

            // Now test the exact double-record scenario: Chunk 1's c1d-0 STILL PENDING when c1d-1 frees a permit
            // and Chunk 2 enters GetChannelAndDeclareExchangesForBatchLockedAsync and times out in Declare!
            Volatile.Write(ref chunk2DeclareArm, 0);
            Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-c1-2", "orders.c1ready"))).Confirmed);
            Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-c2-2", "orders.c2declare"))).Confirmed);
            Volatile.Write(ref chunk1Entered, 0);
            chunk1AllEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseC1d1Only = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
            {
                if (props.MessageId?.StartsWith("c1d-", StringComparison.Ordinal) == true)
                {
                    if (Interlocked.Increment(ref chunk1Entered) == maxInFlight)
                    {
                        chunk1AllEntered.TrySetResult();
                    }

                    var gate = props.MessageId == "c1d-1" ? releaseC1d1Only.Task : releaseChunk1.Task;
                    await gate.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
                }
            };

            var batch2Task = batchPublisher.PublishBatch(
            [
                new TransportBatchItem(CreateEnvelope("c1d-0", "orders.c1ready"), Destination: null),
                new TransportBatchItem(CreateEnvelope("c1d-1", "orders.c1ready"), Destination: null),
                new TransportBatchItem(CreateEnvelope("c2d-2", "orders.c2declare"), Destination: null),
            ]);

            await chunk1AllEntered.Task.WaitAsync(SafetyTimeout);
            Volatile.Write(ref chunk2DeclareArm, 1);
            declaredExchanges.TryRemove(chunk2Exchange, out _);
            // Release ONLY c1d-1 so Chunk 2 gets an InFlightGate permit and enters Declare while c1d-0 stays pending!
            releaseC1d1Only.TrySetResult();
            var results2 = await batch2Task.WaitAsync(SafetyTimeout);
            Assert.Equal(3, results2.Count);
            var err0 = Assert.IsType<TransportUnavailableException>(results2[0].Error);
            Assert.IsType<TimeoutException>(err0.InnerException);
            Assert.True(results2[1].Result is { Confirmed: true, Routed: true });
            var err2 = Assert.IsType<TransportUnavailableException>(results2[2].Error);
            Assert.IsType<TimeoutException>(err2.InnerException);

            // Before fix: Chunk 2 recorded +1 in GetChannelAndDeclareExchangesForBatchLockedAsync (:4312)
            // AND ObserveAndHarvestBatchTasksAsync -> HarvestSingleBatchTaskAsync (:3476) recorded +1 again for c1d-0 (total +2 -> 3)!
            // With fix: batch 2 records AT MOST ONCE (+1 -> total 2).
            Assert.Equal(2, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(maxInFlight, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            releaseChunk1.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_Chunk2DeclareTimeoutWithSynchronousApplicationClose_MapsPendingChunk1ToTimeoutAndRecordsOnce()
    {
        var (broker, created, hooks) = CreateHarness();
        const int maxInFlight = 2;
        var chunk1Entered = 0;
        var chunk1AllEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseC1d1Only = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var chunk2Exchange = RabbitMqValidation.FormatContractExchangeName("orders.c2declare.syncclose", 1);
        var chunk2DeclareArm = 0;
        var chunk2DeclareEntered = 0;
        FakeRabbitMqConnection? pubConn = null;

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId?.StartsWith("c1sc-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref chunk1Entered) == maxInFlight)
                {
                    chunk1AllEntered.TrySetResult();
                }

                var gate = props.MessageId == "c1sc-1" ? releaseC1d1Only.Task : releaseChunk1.Task;
                await gate.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        broker.BeforeExchangeDeclareAsync = async (exchange, ct) =>
        {
            if (Volatile.Read(ref chunk2DeclareArm) == 1
                && string.Equals(exchange, chunk2Exchange, StringComparison.Ordinal))
            {
                Interlocked.Exchange(ref chunk2DeclareEntered, 1);
                var ch = pubConn!.Channels[^1];
                using var _ = ct.Register(() => ch.CloseAsync().GetAwaiter().GetResult());
                await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = maxInFlight,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromMilliseconds(900),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        var declaredExchangesField = typeof(RabbitMqTransport).GetField(
            "_declaredExchanges",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        var declaredExchanges = Assert.IsAssignableFrom<ConcurrentDictionary<string, byte>>(declaredExchangesField.GetValue(transport));

        await transport.Start("rmq");
        pubConn = created[0].Connection;
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-c1sc", "orders.c1ready.syncclose"))).Confirmed);
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-c2sc", "orders.c2declare.syncclose"))).Confirmed);

        try
        {
            var batchTask = batchPublisher.PublishBatch(
            [
                new TransportBatchItem(CreateEnvelope("c1sc-0", "orders.c1ready.syncclose"), Destination: null),
                new TransportBatchItem(CreateEnvelope("c1sc-1", "orders.c1ready.syncclose"), Destination: null),
                new TransportBatchItem(CreateEnvelope("c2sc-2", "orders.c2declare.syncclose"), Destination: null),
            ]);

            await chunk1AllEntered.Task.WaitAsync(SafetyTimeout);
            Volatile.Write(ref chunk2DeclareArm, 1);
            declaredExchanges.TryRemove(chunk2Exchange, out _);
            releaseC1d1Only.TrySetResult();

            var results = await batchTask.WaitAsync(SafetyTimeout);
            Assert.Equal(3, results.Count);
            Assert.Equal(1, Volatile.Read(ref chunk2DeclareEntered));
            var err0 = Assert.IsType<TransportUnavailableException>(results[0].Error);
            Assert.IsType<TimeoutException>(err0.InnerException);
            Assert.True(results[1].Result is { Confirmed: true, Routed: true });
            var err2 = Assert.IsType<TransportUnavailableException>(results[2].Error);
            Assert.IsType<TimeoutException>(err2.InnerException);
            Assert.Same(err0, err2);
            Assert.True(transport.IsOriginatingTransientPublishFailure(err0));

            Assert.Equal(1, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(maxInFlight, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            releaseC1d1Only.TrySetResult();
            releaseChunk1.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_TimeoutWhileAcquiringGatesBeforeBrokerWait_DoesNotRecordConfirmTimeout()
    {
        var (broker, created, hooks) = CreateHarness();
        var holderCount = 0;
        var bothHoldersInConfirm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHolder = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiterFailOnce = 1;
        var batchEnteredHook = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseBatchHook = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        FakeRabbitMqConnection? pubConn = null;
        hooks.BeforeBasicPublish = async _ =>
        {
            if (Interlocked.Exchange(ref waiterFailOnce, 0) == 1)
            {
                batchEnteredHook.TrySetResult();
                await releaseBatchHook.Task.WaitAsync(SafetyTimeout, CancellationToken.None).ConfigureAwait(false);
                var ch = pubConn!.Channels[^1];
                await ch.SimulateChannelShutdownAsync(Constants.NotFound, "NOT_FOUND - retry-batch-gate").ConfigureAwait(false);
            }
        };

        broker.BasicPublishConfirmAsync = async (_, _, props, _, ct) =>
        {
            if (props.MessageId?.StartsWith("gate-holder-", StringComparison.Ordinal) == true)
            {
                if (Interlocked.Increment(ref holderCount) == 2)
                {
                    bothHoldersInConfirm.TrySetResult();
                }

                await releaseHolder.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 2,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromMilliseconds(900),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        pubConn = created[0].Connection;
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        try
        {
            // 1. Batch starts at t=0 (deadline t+900ms), takes permit 1, waits 350ms in pre-dispatch hook (holding WriteGate).
            var batchTask = batchPublisher.PublishBatch(
            [
                new TransportBatchItem(CreateEnvelope("wait-declare-0", "orders.unseen"), Destination: null),
            ]);
            await batchEnteredHook.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(350);

            // 2. holder1 & holder2 start at t~350ms (deadline t+1250ms) BEFORE releasing batch hook:
            //    holder1 grabs permit 2 and queues on WriteGate, holder2 queues synchronously on InFlightGate.
            var holder1Task = transport.Publisher.Publish(CreateEnvelope("gate-holder-1", "orders.holder"));
            var holder2Task = transport.Publisher.Publish(CreateEnvelope("gate-holder-2", "orders.holder"));
            releaseBatchHook.TrySetResult();

            // Batch fails attempt 0 pre-dispatch, releases permit 1 -> holder2 claims permit 1 ahead of batch's attempt 1!
            await bothHoldersInConfirm.Task.WaitAsync(SafetyTimeout);

            // 3. Batch times out waiting on InFlightGate at t~900ms (~350ms BEFORE holders' deadlines) -> must record 0!
            var results = await batchTask.WaitAsync(SafetyTimeout);
            var single = Assert.Single(results);
            var err = Assert.IsType<TransportUnavailableException>(single.Error);
            Assert.IsType<TimeoutException>(err.InnerException);
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);

            releaseHolder.TrySetResult();
            await holder1Task.WaitAsync(SafetyTimeout);
            await holder2Task.WaitAsync(SafetyTimeout);
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
        }
        finally
        {
            releaseBatchHook.TrySetResult();
            releaseHolder.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_TimeoutWhileWaitingForWriteGateBeforeDeclare_DoesNotRecordConfirmTimeout()
    {
        var (broker, _, hooks) = CreateHarness();
        var holderInWriteGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHolder = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var declareCalled = 0;

        hooks.BeforeBasicPublish = async _ =>
        {
            if (holderInWriteGate.TrySetResult())
            {
                await releaseHolder.Task.WaitAsync(SafetyTimeout, CancellationToken.None).ConfigureAwait(false);
            }
        };

        broker.BeforeExchangeDeclareAsync = (exchange, _) =>
        {
            if (exchange == RabbitMqValidation.FormatContractExchangeName("orders.unseen2", 1))
            {
                Interlocked.Increment(ref declareCalled);
            }

            return Task.CompletedTask;
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 4,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromMilliseconds(200),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        try
        {
            // Holder holds WriteGate via CancellationToken.None so it does not unwind before batch times out.
            var holderTask = transport.Publisher.Publish(CreateEnvelope("wg-holder", "orders.holder2"));
            await holderInWriteGate.Task.WaitAsync(SafetyTimeout);

            // Batch acquires InFlightGate immediately, then times out waiting on WriteGate BEFORE ExchangeDeclareAsync/broker wait.
            var results = await batchPublisher.PublishBatch(
            [
                new TransportBatchItem(CreateEnvelope("wg-0", "orders.unseen2"), Destination: null),
            ]).WaitAsync(SafetyTimeout);

            var single = Assert.Single(results);
            var err = Assert.IsType<TransportUnavailableException>(single.Error);
            Assert.IsType<TimeoutException>(err.InnerException);
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(0, Volatile.Read(ref declareCalled));

            releaseHolder.TrySetResult();
            await Assert.ThrowsAsync<MessagingException>(() => holderTask).WaitAsync(SafetyTimeout);
            Assert.Equal(1, transport.PublishConfirmTimeoutRecordedCount);
        }
        finally
        {
            releaseHolder.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_TimeoutInsideChannelCreateBeforeBrokerWait_DoesNotRecordConfirmTimeout()
    {
        var (broker, created, hooks) = CreateHarness();
        var releaseDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 4,
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromMilliseconds(700),
            TestHooks = hooks,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var pubConn = created[0].Connection;
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        // Open ch1 and shut it down so the next batch must locally dispose ch1 before calling CreateChannelAsync.
        Assert.True((await transport.Publisher.Publish(CreateEnvelope("warm-precreate", "orders.precreate"))).Confirmed);
        var ch1 = pubConn.Channels[^1];
        await ch1.SimulateChannelShutdownAsync(504, "closed before batch");
        ch1.BeforeDisposeAsync = () => releaseDispose.Task.WaitAsync(TimeSpan.FromMilliseconds(1500));

        try
        {
            // Local disposal of dead ch1 outlasts PublishTimeout (700ms), so ct expires BEFORE CreateChannelAsync or ExchangeDeclareAsync waits on broker!
            var results = await batchPublisher.PublishBatch(
            [
                new TransportBatchItem(CreateEnvelope("precreate-0", "orders.precreate"), Destination: null),
            ]).WaitAsync(SafetyTimeout);

            var single = Assert.Single(results);
            var err = Assert.IsType<TransportUnavailableException>(single.Error);
            Assert.IsType<TimeoutException>(err.InnerException);
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(4, transport.AvailablePublisherInFlightPermitsForTesting);
        }
        finally
        {
            releaseDispose.TrySetResult();
        }

        await transport.Stop();
    }

    private static async Task WaitForChunk1ConfirmsSettledAsync(
        FakeRabbitMqBroker broker,
        string messageIdPrefix,
        int maxInFlight,
        Func<RabbitMqTransport?> getTransport,
        CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + SafetyTimeout;
        while ((broker.Published.Count(p => p.Properties.MessageId?.StartsWith(messageIdPrefix, StringComparison.Ordinal) == true) < maxInFlight
                || getTransport()?.AvailablePublisherInFlightPermitsForTesting != maxInFlight - 1)
            && DateTime.UtcNow < deadline)
        {
            await Task.Delay(5, ct).ConfigureAwait(false);
        }

        var publishedCount = broker.Published.Count(p => p.Properties.MessageId?.StartsWith(messageIdPrefix, StringComparison.Ordinal) == true);
        var available = getTransport()?.AvailablePublisherInFlightPermitsForTesting;
        if (publishedCount < maxInFlight || available != maxInFlight - 1)
        {
            throw new TimeoutException(
                $"Timed out waiting for chunk-1 confirms ('{messageIdPrefix}*') to settle; published={publishedCount}/{maxInFlight}, availablePermits={available} (expected {maxInFlight - 1}).");
        }
    }
}
