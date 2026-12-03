using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.RabbitMQ;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqBatchTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    private static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static MessageEnvelope Envelope(string id, string messageType, int seq) =>
        new(
            MessageId: id,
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
            Body: Encoding.UTF8.GetBytes(seq.ToString(CultureInfo.InvariantCulture)));

    [Fact]
    public async Task RabbitMq_PublishBatch_AllConfirmed_QueueOrderPreserved()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.batchorder");
        var contract = new MessageContractId(contractName, 1);
        var queueName = UniqueName("batch-order-q");
        var ep = new EndpointDefinition(queueName, "rmq", [contract], null, ConcurrentMessageLimit: 1, Durable: true);
        await transport.Provisioner.Provision(ep);

        var received = new ConcurrentQueue<int>();
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            received.Enqueue(int.Parse(Encoding.UTF8.GetString(msg.Envelope.Body.Span), CultureInfo.InvariantCulture));
            if (received.Count == 25)
            {
                allDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var items = Enumerable.Range(0, 25)
            .Select(i => new TransportBatchItem(Envelope($"rmq-b-{i}", contractName, i), Destination: null))
            .ToArray();

        var results = await batchPublisher.PublishBatch(items);

        Assert.Equal(25, results.Count);
        Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await allDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(Enumerable.Range(0, 25).ToArray(), received.ToArray());

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_SendUnroutable_ItemRoutedFalse()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.unroutable");
        var okQueue = UniqueName("batch-ok-q");
        var ep = new EndpointDefinition(okQueue, "rmq", [new MessageContractId(contractName, 1)], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var missingDest = UniqueName("no-such-queue");

        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("u-0", contractName, 0), Destination: okQueue),
            new TransportBatchItem(Envelope("u-1", contractName, 1), Destination: missingDest),
            new TransportBatchItem(Envelope("u-2", contractName, 2), Destination: null),
        ]);

        Assert.Equal(3, results.Count);
        Assert.True(results[0].Result is { Confirmed: true, Routed: true });
        Assert.NotNull(results[1].Result);
        Assert.False(results[1].Result!.Routed);
        Assert.True(results[2].Result is { Confirmed: true, Routed: true });

        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_ConfirmsDisabled_AllNotConfirmed()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherConfirms = false;
        await transport.Start("rmq");

        var contractName = UniqueName("evt.noconfirm");
        var queueName = UniqueName("batch-nc-q");
        var ep = new EndpointDefinition(queueName, "rmq", [new MessageContractId(contractName, 1)], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var items = Enumerable.Range(0, 5)
            .Select(i => new TransportBatchItem(Envelope($"nc-{i}", contractName, i), Destination: queueName))
            .ToArray();

        var results = await batchPublisher.PublishBatch(items);

        Assert.Equal(5, results.Count);
        Assert.All(results, r =>
        {
            Assert.Null(r.Error);
            Assert.NotNull(r.Result);
            Assert.False(r.Result!.Confirmed);
            Assert.True(r.Result.Routed);
        });

        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_NackAndReturnAtKnownIndexes_Exact()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var okQueue = UniqueName("ok-q");
        var fullQueue = UniqueName("full-reject-q");
        var missingQueue = UniqueName("missing-q");

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.QueueDeclareAsync(okQueue, durable: true, exclusive: false, autoDelete: false);
            await ch.QueueDeclareAsync(
                fullQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: new Dictionary<string, object?>
                {
                    ["x-max-length"] = 0,
                    ["x-overflow"] = "reject-publish",
                });
        }

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("cmd.mix");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("m-0", contractName, 0), okQueue),
            new TransportBatchItem(Envelope("m-1", contractName, 1), fullQueue),
            new TransportBatchItem(Envelope("m-2", contractName, 2), missingQueue),
            new TransportBatchItem(Envelope("m-3", contractName, 3), okQueue),
            new TransportBatchItem(Envelope("m-4", contractName, 4), fullQueue),
            new TransportBatchItem(Envelope("m-5", contractName, 5), missingQueue),
        ]);

        Assert.Equal(6, results.Count);

        // Indexes 0, 3 -> okQueue (Confirmed && Routed)
        Assert.True(results[0].Result is { Confirmed: true, Routed: true });
        Assert.True(results[3].Result is { Confirmed: true, Routed: true });

        // Indexes 1, 4 -> fullQueue x-overflow=reject-publish (Confirmed=false, Routed=true)
        Assert.True(results[1].Result is { Confirmed: false, Routed: true });
        Assert.True(results[4].Result is { Confirmed: false, Routed: true });

        // Indexes 2, 5 -> missingQueue basic.return (Routed=false)
        Assert.NotNull(results[2].Result);
        Assert.False(results[2].Result!.Routed);
        Assert.NotNull(results[5].Result);
        Assert.False(results[5].Result!.Routed);

        // Verify okQueue actually holds only messages 0 and 3.
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            var g1 = await ch.BasicGetAsync(okQueue, true);
            var g2 = await ch.BasicGetAsync(okQueue, true);
            var g3 = await ch.BasicGetAsync(okQueue, true);
            Assert.NotNull(g1);
            Assert.NotNull(g2);
            Assert.Null(g3);
            Assert.Equal("m-0", g1!.BasicProperties.MessageId);
            Assert.Equal("m-3", g2!.BasicProperties.MessageId);
        }

        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_Timeout_ChannelResetBeforeGateRelease()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var okQueue = UniqueName("timeout-ok-q");
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.QueueDeclareAsync(okQueue, durable: true, exclusive: false, autoDelete: false);
        }

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        transport.PublishTimeout = TimeSpan.FromMilliseconds(1000);

        var secondItemTimedOut = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var callCount = 0;
        long? resetCountBeforeTimeout = null;
        long? resetCountOnNextPublish = null;

        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeBasicPublish = async ct =>
            {
                var idx = Interlocked.Increment(ref callCount);
                if (idx == 2)
                {
                    resetCountBeforeTimeout = transport.PublisherChannelResetCount;
                    try
                    {
                        await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                    }
                    finally
                    {
                        // Fires right when PublishBatch hits PublishTimeout, while slot.Gate is still held for observation & ResetChannelAsync.
                        secondItemTimedOut.TrySetResult();
                    }
                }
                else if (idx > 2)
                {
                    resetCountOnNextPublish = transport.PublisherChannelResetCount;
                }
            },
        };

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var contractName = UniqueName("evt.timeout");

        var batchTask = batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("to-0", contractName, 0), okQueue),
            new TransportBatchItem(Envelope("to-1", contractName, 1), okQueue),
            new TransportBatchItem(Envelope("to-2", contractName, 2), okQueue),
        ]);

        // Wait until batchTask actually hits timeout while holding slot.Gate, so nextSendTask receives a fresh full timeout budget.
        await secondItemTimedOut.Task.WaitAsync(SafetyTimeout);

        var nextSendTask = transport.Publisher.Send(Envelope("after-timeout", contractName, 99), okQueue);

        var batchResults = await batchTask.WaitAsync(SafetyTimeout);
        Assert.Equal(3, batchResults.Count);

        // Timed-out unfinished items map to TransportUnavailableException wrapping TimeoutException (R10-6).
        Assert.Contains(batchResults, r => r.Error is TransportUnavailableException { InnerException: TimeoutException });

        var nextSendResult = await nextSendTask.WaitAsync(SafetyTimeout);
        Assert.True(nextSendResult.Confirmed && nextSendResult.Routed);

        Assert.NotNull(resetCountBeforeTimeout);
        Assert.NotNull(resetCountOnNextPublish);
        Assert.True(
            resetCountOnNextPublish > resetCountBeforeTimeout,
            $"Expected channel reset before slot.Gate release (before={resetCountBeforeTimeout}, next={resetCountOnNextPublish}).");

        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_ExchangeDeletedOutOfBand_NoFalseConfirmAndRecovers()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        await transport.Start("rmq");

        var contractXName = UniqueName("evt.exx");
        var contractYName = UniqueName("evt.exy");
        var exchangeX = $"aster.{contractXName}.v1";
        var queueX = UniqueName("exx-q");
        var queueY = UniqueName("exy-q");

        var epX = new EndpointDefinition(queueX, "rmq", [new MessageContractId(contractXName, 1)], null, 1, true);
        var epY = new EndpointDefinition(queueY, "rmq", [new MessageContractId(contractYName, 1)], null, 1, true);
        await transport.Provisioner.Provision(epX);
        await transport.Provisioner.Provision(epY);

        var receivedX = new ConcurrentQueue<string>();
        var receivedY = new ConcurrentQueue<string>();
        var xBatch1Received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var xBatch3Received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumerX = transport.CreateConsumer(epX, (m, _) =>
        {
            receivedX.Enqueue(m.Envelope.MessageId);
            if (m.Envelope.MessageId == "x-1")
            {
                xBatch1Received.TrySetResult();
            }
            else if (m.Envelope.MessageId == "x-3")
            {
                xBatch3Received.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await using var consumerY = transport.CreateConsumer(epY, (m, _) =>
        {
            receivedY.Enqueue(m.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumerX.Start();
        await consumerY.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        // 1. Batch 1 declares and caches exchange X.
        var batch1 = await batchPublisher.PublishBatch([new TransportBatchItem(Envelope("x-1", contractXName, 1), Destination: null)]);
        Assert.True(Assert.Single(batch1).Result is { Confirmed: true, Routed: true });
        await xBatch1Received.Task.WaitAsync(SafetyTimeout);

        // 2. Delete exchange X out-of-band via a separate channel.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.ExchangeDeleteAsync(exchangeX);
        }

        // 3. Batch 2 contains items targeting deleted exchange X and healthy exchange Y.
        //    No item may report Confirmed unless actually delivered; single-path recovery re-declares X and retries once.
        var batch2 = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("x-2", contractXName, 2), Destination: null),
            new TransportBatchItem(Envelope("y-2", contractYName, 3), Destination: null),
        ]);

        Assert.Equal(2, batch2.Count);
        foreach (var r in batch2)
        {
            Assert.Null(r.Error);
            Assert.True(r.Result is { Confirmed: true, Routed: true });
        }

        // 4. Batch 3 targeting X succeeds (X is re-declared and rebound).
        var batch3 = await batchPublisher.PublishBatch([new TransportBatchItem(Envelope("x-3", contractXName, 4), Destination: null)]);
        Assert.True(Assert.Single(batch3).Result is { Confirmed: true, Routed: true });

        await xBatch3Received.Task.WaitAsync(SafetyTimeout);
        var waitDeadline = DateTime.UtcNow + SafetyTimeout;
        while ((!receivedX.Contains("x-2") || !receivedY.Contains("y-2")) && DateTime.UtcNow < waitDeadline)
        {
            await Task.Delay(25);
        }

        Assert.Contains("x-2", receivedX);
        Assert.Contains("x-3", receivedX);
        Assert.Contains("y-2", receivedY);

        await consumerX.Stop();
        await consumerY.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_TimeoutDuringGateAcquire_MapsTimeoutWithoutRawOperationCanceled()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var okQueue = UniqueName("acq-ok-q");
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.QueueDeclareAsync(okQueue, durable: true, exclusive: false, autoDelete: false);
        }

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        transport.PublishTimeout = TimeSpan.FromMilliseconds(400);

        var holderEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHolder = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeBasicPublish = async _ =>
            {
                if (holderEntered.TrySetResult())
                {
                    await releaseHolder.Task.WaitAsync(SafetyTimeout, CancellationToken.None).ConfigureAwait(false);
                }
            },
        };

        await transport.Start("rmq");
        var contractName = UniqueName("evt.acqto");
        var holderTask = transport.Publisher.Send(Envelope("hold-0", contractName, 0), okQueue);
        await holderEntered.Task.WaitAsync(SafetyTimeout);

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var batchResults = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("wait-1", contractName, 1), okQueue),
            new TransportBatchItem(Envelope("wait-2", contractName, 2), okQueue),
        ]);

        Assert.Equal(2, batchResults.Count);
        Assert.All(batchResults, r => Assert.IsType<TransportUnavailableException>(r.Error));
        Assert.All(batchResults, r => Assert.IsType<TimeoutException>(r.Error!.InnerException));

        releaseHolder.TrySetResult();
        await Assert.ThrowsAnyAsync<Exception>(() => holderTask);
        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_RefusalAndTimeoutSameAttempt_NoNullResults_ConfirmedPreserved()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        transport.PublishTimeout = TimeSpan.FromMilliseconds(1500);

        var okQueue = UniqueName("refto-ok-q");
        var contractDeletedName = UniqueName("evt.reftodel");
        var exchangeDeleted = $"aster.{contractDeletedName}.v1";
        var deletedQueue = UniqueName("refto-del-q");

        var okEp = new EndpointDefinition(okQueue, "rmq", [new MessageContractId(UniqueName("evt.reftook"), 1)], null, 1, true);
        var delEp = new EndpointDefinition(deletedQueue, "rmq", [new MessageContractId(contractDeletedName, 1)], null, 1, true);

        var item0ConfirmedByBroker = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hookActive = 0;
        var emitCall = 0;

        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeBasicPublish = async ct =>
            {
                if (Volatile.Read(ref hookActive) == 0)
                {
                    return;
                }

                var current = Interlocked.Increment(ref emitCall);
                if (current == 2)
                {
                    // Ensure item 0 has been confirmed by the broker before item 1 publishes to the deleted exchange.
                    await item0ConfirmedByBroker.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
                    await Task.Delay(50, ct).ConfigureAwait(false);
                }
                else if (current == 3)
                {
                    // Hold item 2 until PublishTimeout expires so attempt 0 cannot retry the refusal.
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                }
            },
        };

        await transport.Start("rmq");
        await transport.Provisioner.Provision(okEp);
        await transport.Provisioner.Provision(delEp);

        await using var okConsumer = transport.CreateConsumer(okEp, (m, _) =>
        {
            if (m.Envelope.MessageId == "rt-ok-0")
            {
                item0ConfirmedByBroker.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await okConsumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        // 1. Seed and cache exchangeDeleted, then delete it out-of-band.
        var seed = await batchPublisher.PublishBatch([new TransportBatchItem(Envelope("rt-seed", contractDeletedName, 0), Destination: null)]);
        Assert.True(Assert.Single(seed).Result is { Confirmed: true, Routed: true });

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.ExchangeDeleteAsync(exchangeDeleted);
        }

        // 2. Run batch with item 0 confirmed, item 1 hitting 404 channel refusal, item 2 timing out, and item 3 unstarted.
        Volatile.Write(ref hookActive, 1);
        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("rt-ok-0", contractDeletedName, 0), okQueue),
            new TransportBatchItem(Envelope("rt-del-1", contractDeletedName, 1), Destination: null),
            new TransportBatchItem(Envelope("rt-to-2", contractDeletedName, 2), okQueue),
            new TransportBatchItem(Envelope("rt-unstarted-3", contractDeletedName, 3), okQueue),
        ]).WaitAsync(SafetyTimeout);
        Volatile.Write(ref hookActive, 0);

        Assert.Equal(4, results.Count);
        Assert.All(results, r => Assert.NotNull(r));

        // Item 0 stays Confirmed.
        Assert.Null(results[0].Error);
        Assert.True(results[0].Result is { Confirmed: true, Routed: true });

        // Item 1's attempt-0 refusal could not retry due to timeout; falls through to timeout TransportUnavailableException and evicts exchange.
        var refusalTimeoutEx = Assert.IsType<TransportUnavailableException>(results[1].Error);
        Assert.IsType<TimeoutException>(refusalTimeoutEx.InnerException);

        // Unfinished items 2 and 3 map to timeout TransportUnavailableException.
        Assert.IsType<TransportUnavailableException>(results[2].Error);
        Assert.IsType<TimeoutException>(results[2].Error!.InnerException);
        Assert.IsType<TransportUnavailableException>(results[3].Error);
        Assert.IsType<TimeoutException>(results[3].Error!.InnerException);

        // 3. Subsequent publish re-declares evicted exchangeDeleted cleanly.
        var recovery = await batchPublisher.PublishBatch([new TransportBatchItem(Envelope("rt-recover", contractDeletedName, 4), Destination: null)]);
        Assert.True(Assert.Single(recovery).Result is { Confirmed: true, Routed: true });

        await okConsumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task RabbitMq_PublishBatch_RefusalAndStoppingSameAttempt_NoNullResults_ConfirmedPreserved()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        transport.PublishTimeout = TimeSpan.FromSeconds(10);

        var okQueue = UniqueName("refstop-ok-q");
        var contractDeletedName = UniqueName("evt.refstopdel");
        var exchangeDeleted = $"aster.{contractDeletedName}.v1";
        var deletedQueue = UniqueName("refstop-del-q");

        var okEp = new EndpointDefinition(okQueue, "rmq", [new MessageContractId(UniqueName("evt.refstopok"), 1)], null, 1, true);
        var delEp = new EndpointDefinition(deletedQueue, "rmq", [new MessageContractId(contractDeletedName, 1)], null, 1, true);

        var item0ConfirmedByBroker = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hookActive = 0;
        var emitCall = 0;
        Task? stopTask = null;

        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeBasicPublish = async ct =>
            {
                if (Volatile.Read(ref hookActive) == 0)
                {
                    return;
                }

                var current = Interlocked.Increment(ref emitCall);
                if (current == 2)
                {
                    await item0ConfirmedByBroker.Task.WaitAsync(SafetyTimeout, ct).ConfigureAwait(false);
                    await Task.Delay(50, ct).ConfigureAwait(false);
                }
                else if (current == 3)
                {
                    // Allow item 1's 404 to be emitted and observed cleanly, then initiate Stop() before attempt retry.
                    await Task.Delay(150, ct).ConfigureAwait(false);
                    stopTask = transport.Stop(CancellationToken.None);
                }
            },
        };

        await transport.Start("rmq");
        await transport.Provisioner.Provision(okEp);
        await transport.Provisioner.Provision(delEp);

        await using var okConsumer = transport.CreateConsumer(okEp, (m, _) =>
        {
            if (m.Envelope.MessageId == "rs-ok-0")
            {
                item0ConfirmedByBroker.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await okConsumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var seed = await batchPublisher.PublishBatch([new TransportBatchItem(Envelope("rs-seed", contractDeletedName, 0), Destination: null)]);
        Assert.True(Assert.Single(seed).Result is { Confirmed: true, Routed: true });

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.ExchangeDeleteAsync(exchangeDeleted);
        }

        Volatile.Write(ref hookActive, 1);
        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("rs-ok-0", contractDeletedName, 0), okQueue),
            new TransportBatchItem(Envelope("rs-del-1", contractDeletedName, 1), Destination: null),
            new TransportBatchItem(Envelope("rs-stop-2", contractDeletedName, 2), okQueue),
        ]).WaitAsync(SafetyTimeout);
        Volatile.Write(ref hookActive, 0);

        Assert.NotNull(stopTask);
        await stopTask!.WaitAsync(SafetyTimeout);

        Assert.Equal(3, results.Count);
        Assert.All(results, r => Assert.NotNull(r));

        // Item 0 stays Confirmed.
        Assert.Null(results[0].Error);
        Assert.True(results[0].Result is { Confirmed: true, Routed: true });

        // Remaining items were aborted without null entries with stopping TransportUnavailableException.
        Assert.IsAssignableFrom<TransportUnavailableException>(results[1].Error);
        Assert.IsAssignableFrom<TransportUnavailableException>(results[2].Error);
    }
}

[Collection(RabbitMqDisruptiveFixtures.Name)]
public sealed class RabbitMqBatchDisruptiveTests
{
    private static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(3);
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    private static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static MessageEnvelope Envelope(string id, string messageType, int seq) =>
        new(
            MessageId: id,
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
            Body: Encoding.UTF8.GetBytes(seq.ToString(CultureInfo.InvariantCulture)));

    [Fact]
    [Trait("Category", "Disruptive")]
    public async Task RabbitMq_PublishBatch_ConnectionDrop_UnfinishedItemsUnavailable()
    {
        using var cts = new CancellationTokenSource(StartupTimeout);
        await using var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .Build();
        await container.StartAsync(cts.Token);
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), managementClient: null, cts.Token);

        var queueName = UniqueName("drop-q");
        var factory = new ConnectionFactory { Uri = new Uri(container.GetConnectionString()) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false);
        }

        await using var transport = new RabbitMqTransport().ConnectionString(container.GetConnectionString());
        transport.PublisherChannelCount = 1;
        transport.PublishTimeout = TimeSpan.FromSeconds(10);

        var item2ReachedHook = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resumeAfterDrop = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var emitIndex = 0;

        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeBasicPublish = async ct =>
            {
                var current = Interlocked.Increment(ref emitIndex);
                if (current == 2)
                {
                    item2ReachedHook.TrySetResult();
                    await resumeAfterDrop.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            },
        };

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var contractName = UniqueName("evt.drop");

        var batchTask = batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("d-0", contractName, 0), queueName),
            new TransportBatchItem(Envelope("d-1", contractName, 1), queueName),
            new TransportBatchItem(Envelope("d-2", contractName, 2), queueName),
            new TransportBatchItem(Envelope("d-3", contractName, 3), queueName),
        ]);

        await item2ReachedHook.Task.WaitAsync(SafetyTimeout);

        // Forcibly close all broker connections while batch is mid-flight, then allow item 2+ to proceed.
        var exec = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "phase10-drop-test"]);
        Assert.Equal(0, exec.ExitCode);
        resumeAfterDrop.TrySetResult();

        var results = await batchTask.WaitAsync(SafetyTimeout);
        Assert.Equal(4, results.Count);

        // Unfinished items after the connection drop must fail as TransportUnavailableException (never silent success).
        Assert.True(results[2].Error is TransportUnavailableException || results[3].Error is TransportUnavailableException);
        Assert.All(results.Skip(2), r => Assert.IsAssignableFrom<TransportUnavailableException>(r.Error));

        await transport.Stop();
    }
}
