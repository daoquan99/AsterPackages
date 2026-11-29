using System.Collections.Concurrent;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;

namespace Aster.Messaging.Transport.ContractTests;

public abstract class TransportContractTests
{
    protected static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    protected sealed record DeadLetterRecord(TransportMessage Message, string Reason, string? ExceptionType);

    protected abstract IMessageTransport CreateTransport(int? queueCapacity = null);

    protected virtual IReadOnlyList<DeadLetterRecord>? GetDeadLetters(IMessageTransport transport, string endpointName) => null;

    /// <summary>
    /// Total number of messages the transport reported as discarded during Stop for <paramref name="endpointName"/>,
    /// or <see langword="null"/> when the transport does not expose that observation.
    /// </summary>
    protected virtual int? GetDiscardedOnStopCount(IMessageTransport transport, string endpointName) => null;

    /// <summary>
    /// <see langword="true"/> when publishers block on a bounded in-process queue (QueueCapacity backpressure) so the
    /// writer-closed-during-Stop branch can be exercised deterministically; broker transports keep the generic race.
    /// </summary>
    protected virtual bool SupportsBoundedQueueBackpressure => false;

    protected static MessageEnvelope CreateEnvelope(
        string messageType = "test.message",
        int schemaVersion = 1,
        byte[]? body = null,
        string? messageId = null,
        string? correlationId = null,
        string? causationId = null,
        string? traceParent = null,
        string? tenantId = null,
        string? partitionKey = null,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        return new MessageEnvelope(
            MessageId: messageId ?? Guid.NewGuid().ToString("N"),
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 11, 29, 12, 0, 0, TimeSpan.Zero),
            CorrelationId: correlationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"v\":1}"));
    }

    protected static TaskCompletionSource<T> NewTcs<T>() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    protected static TaskCompletionSource NewTcs() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact]
    public async Task PublishConsume_RoundTrip()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("orders.created", 1);
        var endpoint = new EndpointDefinition("orders", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(endpoint);

        var received = NewTcs<TransportMessage>();
        await using var consumer = transport.CreateConsumer(endpoint, (msg, _) =>
        {
            received.TrySetResult(msg);
            return Task.CompletedTask;
        });
        await consumer.Start();

        var body = Encoding.UTF8.GetBytes("{\"orderId\":42}");
        var sent = CreateEnvelope(contract.Name, contract.Version, body);
        var result = await transport.Publisher.Publish(sent);

        Assert.True(result.Confirmed);
        Assert.True(result.Routed);

        var delivered = await received.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(sent.MessageId, delivered.Envelope.MessageId);
        Assert.Equal("orders", delivered.EndpointName);
        Assert.Equal("default", delivered.TransportName);
        Assert.Equal(body, delivered.Envelope.Body.ToArray());

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Headers_And_EnvelopeMetadata_Preserved()
    {
        await using var transport = CreateTransport();
        await transport.Start("t1");

        var contract = new MessageContractId("meta.event", 2);
        var endpoint = new EndpointDefinition("meta-ep", "t1", [contract], null, 1, null);
        await transport.Provisioner.Provision(endpoint);

        var received = NewTcs<MessageEnvelope>();
        await using var consumer = transport.CreateConsumer(endpoint, (msg, _) =>
        {
            received.TrySetResult(msg.Envelope);
            return Task.CompletedTask;
        });
        await consumer.Start();

        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["x-one"] = "alpha",
            ["x-two"] = "beta",
        };
        var sent = CreateEnvelope(
            messageType: contract.Name,
            schemaVersion: contract.Version,
            messageId: "msg-123",
            correlationId: "corr-456",
            causationId: "cause-789",
            traceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            tenantId: "tenant-a",
            partitionKey: "pk-9",
            headers: headers);

        await transport.Publisher.Publish(sent);
        var delivered = await received.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(sent.MessageId, delivered.MessageId);
        Assert.Equal(sent.MessageType, delivered.MessageType);
        Assert.Equal(sent.SchemaVersion, delivered.SchemaVersion);
        Assert.Equal(sent.ContentType, delivered.ContentType);
        Assert.Equal(sent.CreatedAtUtc, delivered.CreatedAtUtc);
        Assert.Equal(sent.CorrelationId, delivered.CorrelationId);
        Assert.Equal(sent.CausationId, delivered.CausationId);
        Assert.Equal(sent.TraceParent, delivered.TraceParent);
        Assert.Equal(sent.TenantId, delivered.TenantId);
        Assert.Equal(sent.PartitionKey, delivered.PartitionKey);
        Assert.Equal("alpha", delivered.Headers["x-one"]);
        Assert.Equal("beta", delivered.Headers["x-two"]);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Publish_FanOut_OnlyBoundEndpoints_EachGetsOwnBodyCopy()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var boundContract = new MessageContractId("evt.a", 1);
        var otherContract = new MessageContractId("evt.b", 1);
        var v2Contract = new MessageContractId("evt.a", 2);

        var ep1 = new EndpointDefinition("ep-1", "default", [boundContract], null, 1, null);
        var ep2 = new EndpointDefinition("ep-2", "default", [boundContract], null, 1, null);
        var epOther = new EndpointDefinition("ep-other", "default", [otherContract, v2Contract], null, 1, null);

        await transport.Provisioner.Provision(ep1);
        await transport.Provisioner.Provision(ep2);
        await transport.Provisioner.Provision(epOther);

        var tcs1 = NewTcs<ReadOnlyMemory<byte>>();
        var tcs2 = NewTcs<ReadOnlyMemory<byte>>();
        var otherCount = 0;
        var sentinelOther = NewTcs();

        await using var c1 = transport.CreateConsumer(ep1, (m, _) =>
        {
            tcs1.TrySetResult(m.Envelope.Body);
            return Task.CompletedTask;
        });
        await using var c2 = transport.CreateConsumer(ep2, (m, _) =>
        {
            tcs2.TrySetResult(m.Envelope.Body);
            return Task.CompletedTask;
        });
        await using var cOther = transport.CreateConsumer(epOther, (m, _) =>
        {
            if (m.Envelope.MessageType == otherContract.Name)
            {
                sentinelOther.TrySetResult();
            }
            else
            {
                Interlocked.Increment(ref otherCount);
            }

            return Task.CompletedTask;
        });

        await c1.Start();
        await c2.Start();
        await cOther.Start();

        var original = Encoding.UTF8.GetBytes("{\"payload\":1}");
        await transport.Publisher.Publish(CreateEnvelope(boundContract.Name, boundContract.Version, original));

        var body1 = await tcs1.Task.WaitAsync(SafetyTimeout);
        var body2 = await tcs2.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(original, body1.ToArray());
        Assert.Equal(original, body2.ToArray());
        Assert.False(body1.Span.Overlaps(body2.Span));

        await transport.Publisher.Send(CreateEnvelope(otherContract.Name, otherContract.Version), "ep-other");
        await sentinelOther.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(0, Volatile.Read(ref otherCount));

        await transport.Stop();
    }

    [Fact]
    public async Task Send_TargetsExactlyOneEndpoint()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("cmd.do", 1);
        var ep1 = new EndpointDefinition("ep-1", "default", [contract], null, 1, null);
        var ep2 = new EndpointDefinition("ep-2", "default", [contract], null, 1, null);

        await transport.Provisioner.Provision(ep1);
        await transport.Provisioner.Provision(ep2);

        var ep1Received = NewTcs<string>();
        var ep2Count = 0;
        var ep2Sentinel = NewTcs();

        await using var c1 = transport.CreateConsumer(ep1, (m, _) =>
        {
            ep1Received.TrySetResult(m.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await using var c2 = transport.CreateConsumer(ep2, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                ep2Sentinel.TrySetResult();
            }
            else
            {
                Interlocked.Increment(ref ep2Count);
            }

            return Task.CompletedTask;
        });

        await c1.Start();
        await c2.Start();

        var result = await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "target-1"), "ep-1");
        Assert.True(result.Confirmed);
        Assert.True(result.Routed);
        Assert.Equal("target-1", await ep1Received.Task.WaitAsync(SafetyTimeout));

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "ep-2");
        await ep2Sentinel.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(0, Volatile.Read(ref ep2Count));

        await transport.Stop();
    }

    [Fact]
    public async Task Send_UnknownEndpoint_RoutedFalse()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var result = await transport.Publisher.Send(CreateEnvelope(), "does-not-exist");
        Assert.False(result.Routed);

        await transport.Stop();
    }

    [Fact]
    public async Task Body_MutatedByCallerAfterEnqueue_DoesNotChangeQueuedMessage()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("mut.test", 1);
        var ep = new EndpointDefinition("mut-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var buffer = Encoding.UTF8.GetBytes("{\"data\":\"original\"}");
        var expected = buffer.ToArray();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, buffer), "mut-ep");

        // Mutate caller's buffer before consumer even starts.
        Array.Fill(buffer, (byte)'X');

        var received = NewTcs<byte[]>();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m.Envelope.Body.ToArray());
            return Task.CompletedTask;
        });
        await consumer.Start();

        var delivered = await received.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(expected, delivered);

        await transport.Stop();
    }

    [Fact]
    public async Task Ack_Success_NotRedelivered()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("ack.ok", 1);
        var ep = new EndpointDefinition("ack-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var firstCount = 0;
        var sentinelDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "first")
            {
                Interlocked.Increment(ref firstCount);
            }
            else if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "first"), "ack-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "ack-ep");

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref firstCount));

        await transport.Stop();
    }

    [Fact]
    public async Task HandlerThrows_DeadLetteredOnce_NoHotLoop()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("ack.fail", 1);
        var ep = new EndpointDefinition("fail-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var failCount = 0;
        var sentinelDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "bad")
            {
                Interlocked.Increment(ref failCount);
                throw new InvalidOperationException("boom secret-payload-xyz");
            }

            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "bad"), "fail-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "fail-ep");

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref failCount));

        var deadLetters = GetDeadLetters(transport, "fail-ep");
        if (deadLetters is not null)
        {
            Assert.Single(deadLetters);
            Assert.Equal("bad", deadLetters[0].Message.Envelope.MessageId);
        }

        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetter_ReasonAndExceptionType_NoExceptionMessage()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("dlq.meta", 1);
        var ep = new EndpointDefinition("dlq-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var sentinelDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "rejected-msg")
            {
                throw new MessageRejectedException("sensitive-secret-1");
            }

            if (m.Envelope.MessageId == "faulted-msg")
            {
                throw new ApplicationException("sensitive-secret-2");
            }

            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "rejected-msg"), "dlq-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "faulted-msg"), "dlq-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "dlq-ep");

        await sentinelDone.Task.WaitAsync(SafetyTimeout);

        var deadLetters = GetDeadLetters(transport, "dlq-ep");
        if (deadLetters is not null)
        {
            Assert.Equal(2, deadLetters.Count);

            var rejected = deadLetters[0];
            Assert.Equal("rejected", rejected.Reason);
            Assert.Equal(typeof(MessageRejectedException).FullName, rejected.ExceptionType);
            Assert.DoesNotContain("sensitive-secret-1", rejected.Reason, StringComparison.Ordinal);
            Assert.DoesNotContain("sensitive-secret-1", rejected.ExceptionType ?? string.Empty, StringComparison.Ordinal);

            var faulted = deadLetters[1];
            Assert.Equal("consumer-faulted", faulted.Reason);
            Assert.Equal(typeof(ApplicationException).FullName, faulted.ExceptionType);
            Assert.DoesNotContain("sensitive-secret-2", faulted.Reason, StringComparison.Ordinal);
            Assert.DoesNotContain("sensitive-secret-2", faulted.ExceptionType ?? string.Empty, StringComparison.Ordinal);
        }

        await transport.Stop();
    }

    [Fact]
    public async Task HandlerCancelledOnStop_Abandoned_NotDeadLettered()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("stop.cancel", 1);
        var ep = new EndpointDefinition("cancel-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var entered = NewTcs();
        var cancelled = NewTcs();
        var neverReleased = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            entered.TrySetResult();
            try
            {
                await neverReleased.Task.WaitAsync(ct);
            }
            catch (OperationCanceledException)
            {
                cancelled.TrySetResult();
                throw;
            }
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "inflight"), "cancel-ep");
        await entered.Task.WaitAsync(SafetyTimeout);

        using var stopCts = new CancellationTokenSource();
        var stopTask = transport.Stop(stopCts.Token);
        stopCts.Cancel();

        await cancelled.Task.WaitAsync(SafetyTimeout);
        await stopTask.WaitAsync(SafetyTimeout);

        var deadLetters = GetDeadLetters(transport, "cancel-ep");
        if (deadLetters is not null)
        {
            Assert.Empty(deadLetters);
        }
    }

    [Fact]
    public async Task DeliveryCount_IsOne()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("dc.test", 1);
        var ep = new EndpointDefinition("dc-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var received = NewTcs<int>();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m.DeliveryCount);
            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version), "dc-ep");
        Assert.Equal(1, await received.Task.WaitAsync(SafetyTimeout));

        await transport.Stop();
    }

    [Fact]
    public async Task ConcurrencyLimit_N_ReachesAndNeverExceedsN()
    {
        const int limit = 3;
        const int totalMessages = 9;

        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("conc.test", 1);
        var ep = new EndpointDefinition("conc-ep", "default", [contract], null, limit, null);
        await transport.Provisioner.Provision(ep);

        var inFlight = 0;
        var maxObserved = 0;
        var completed = 0;
        var reachedLimit = NewTcs();
        var releaseGate = NewTcs();
        var allDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (_, _) =>
        {
            var current = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, current);
            if (current == limit)
            {
                reachedLimit.TrySetResult();
            }

            await releaseGate.Task;

            Interlocked.Decrement(ref inFlight);
            if (Interlocked.Increment(ref completed) == totalMessages)
            {
                allDone.TrySetResult();
            }
        });
        await consumer.Start();

        for (var i = 0; i < totalMessages; i++)
        {
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: $"m-{i}"), "conc-ep");
        }

        await reachedLimit.Task.WaitAsync(SafetyTimeout);
        releaseGate.TrySetResult();
        await allDone.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(limit, Volatile.Read(ref maxObserved));

        await transport.Stop();
    }

    [Fact]
    public async Task Ordering_Limit1_PreservesFifo()
    {
        const int count = 25;

        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("fifo.test", 1);
        var ep = new EndpointDefinition("fifo-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var received = new List<string>(count);
        var allDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.Add(m.Envelope.MessageId);
            if (received.Count == count)
            {
                allDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        var expected = new List<string>(count);
        for (var i = 0; i < count; i++)
        {
            var id = $"seq-{i:D3}";
            expected.Add(id);
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: id), "fifo-ep");
        }

        await consumer.Start();
        await allDone.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(expected, received);

        await transport.Stop();
    }

    [Fact]
    public async Task Queue_Full_PublishWaits_ResumesAfterConsume()
    {
        await using var transport = CreateTransport(queueCapacity: 1);
        await transport.Start("default");

        var contract = new MessageContractId("bp.resume", 1);
        var ep = new EndpointDefinition("bp-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var firstEntered = NewTcs();
        var releaseFirst = NewTcs();
        var thirdReceived = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (m, _) =>
        {
            if (m.Envelope.MessageId == "m1")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task;
            }
            else if (m.Envelope.MessageId == "m3")
            {
                thirdReceived.TrySetResult();
            }
        });
        await consumer.Start();

        // m1 is dequeued and held in-flight.
        await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "m1"));
        await firstEntered.Task.WaitAsync(SafetyTimeout);

        // m2 fills the bounded queue (capacity = 1).
        await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "m2"));

        // m3 must wait because queue is full.
        var thirdPublish = transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "m3"));
        Assert.False(thirdPublish.IsCompleted);

        releaseFirst.TrySetResult();

        var thirdResult = await thirdPublish.WaitAsync(SafetyTimeout);
        Assert.True(thirdResult.Confirmed);
        await thirdReceived.Task.WaitAsync(SafetyTimeout);

        await transport.Stop();
    }

    [Fact]
    public async Task Queue_Full_PublishWaits_CancellationUnblocks()
    {
        await using var transport = CreateTransport(queueCapacity: 1);
        await transport.Start("default");

        var contract = new MessageContractId("bp.cancel", 1);
        var ep = new EndpointDefinition("bp-cancel-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        // Fill queue without starting consumer.
        await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "m1"));

        using var cts = new CancellationTokenSource();
        var blockedPublish = transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "m2"), cts.Token);
        Assert.False(blockedPublish.IsCompleted);

        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => blockedPublish.WaitAsync(SafetyTimeout));

        await transport.Stop();
    }

    [Fact]
    public async Task Provision_Idempotent_SameSet_NoDuplicateBindings()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var c1 = new MessageContractId("idem.a", 1);
        var c2 = new MessageContractId("idem.b", 1);
        var ep1 = new EndpointDefinition("idem-ep", "default", [c1, c2], null, 1, null);
        var ep2 = new EndpointDefinition("idem-ep", "default", [c2, c1], null, 1, null);

        await transport.Provisioner.Provision(ep1);
        await transport.Provisioner.Provision(ep2);

        var count = 0;
        var sentinelDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep1, (m, _) =>
        {
            if (m.Envelope.MessageId == "target")
            {
                Interlocked.Increment(ref count);
            }
            else if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Publish(CreateEnvelope(c1.Name, c1.Version, messageId: "target"));
        await transport.Publisher.Publish(CreateEnvelope(c2.Name, c2.Version, messageId: "sentinel"));

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref count));

        await transport.Stop();
    }

    [Fact]
    public async Task Provision_SameNameDifferentSet_Throws()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var ep1 = new EndpointDefinition("same-ep", "default", [new MessageContractId("a.one", 1)], null, 1, null);
        var ep2 = new EndpointDefinition("same-ep", "default", [new MessageContractId("a.one", 2)], null, 1, null);

        await transport.Provisioner.Provision(ep1);
        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.Provisioner.Provision(ep2));

        await transport.Stop();
    }

    [Fact]
    public async Task UseBeforeStart_Throws()
    {
        await using var transport = CreateTransport();

        var ep = new EndpointDefinition("ep", "default", [new MessageContractId("m.a", 1)], null, 1, null);

        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.Provisioner.Provision(ep));
        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.Publisher.Publish(CreateEnvelope()));
        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.Publisher.Send(CreateEnvelope(), "ep"));
        Assert.Throws<InvalidOperationException>(() => transport.CreateConsumer(ep, (_, _) => Task.CompletedTask));
    }

    [Fact]
    public async Task Start_Twice_Throws()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.Start("default"));

        await transport.Stop();
        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.Start("default"));
    }

    [Fact]
    public async Task Stop_Idempotent()
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        await transport.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Dispose_WhileInFlight_DoesNotHang()
    {
        var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("disp.hang", 1);
        var ep = new EndpointDefinition("disp-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var entered = NewTcs();
        var neverDone = NewTcs();

        var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            entered.TrySetResult();
            await neverDone.Task.WaitAsync(ct);
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version), "disp-ep");
        await entered.Task.WaitAsync(SafetyTimeout);

        await transport.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
        await consumer.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task DisposeAsync_WaitsForHandlerAsyncFinallyCleanup()
    {
        var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("disp.cleanup", 1);
        var ep = new EndpointDefinition("disp-cleanup-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var entered = NewTcs();
        var neverDone = NewTcs();
        var cleanupCanFinish = NewTcs();
        var cleanupStarted = NewTcs();
        var cleanupCompleted = 0;

        var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            entered.TrySetResult();
            try
            {
                await neverDone.Task.WaitAsync(ct);
            }
            finally
            {
                cleanupStarted.TrySetResult();
                await cleanupCanFinish.Task;
                Volatile.Write(ref cleanupCompleted, 1);
            }
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version), "disp-cleanup-ep");
        await entered.Task.WaitAsync(SafetyTimeout);

        var disposeTask = transport.DisposeAsync().AsTask();
        await cleanupStarted.Task.WaitAsync(SafetyTimeout);
        Assert.False(disposeTask.IsCompleted);

        cleanupCanFinish.TrySetResult();
        await disposeTask.WaitAsync(SafetyTimeout);

        Assert.Equal(1, Volatile.Read(ref cleanupCompleted));
    }

    [Fact]
    public async Task Stop_QueuedNotStarted_Discarded()
    {
        await using var transport = CreateTransport(queueCapacity: 10);
        await transport.Start("default");

        var contract = new MessageContractId("stop.discard", 1);
        var ep = new EndpointDefinition("discard-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var firstEntered = NewTcs();
        var releaseFirst = NewTcs();
        var processedIds = new ConcurrentQueue<string>();

        await using var consumer = transport.CreateConsumer(ep, async (m, _) =>
        {
            processedIds.Enqueue(m.Envelope.MessageId);
            if (m.Envelope.MessageId == "inflight-1")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task;
            }
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "inflight-1"), "discard-ep");
        await firstEntered.Task.WaitAsync(SafetyTimeout);

        // Queue 3 messages that have not started yet.
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-1"), "discard-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-2"), "discard-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-3"), "discard-ep");

        var stopTask = transport.Stop();
        Assert.False(stopTask.IsCompleted);

        releaseFirst.TrySetResult();
        await stopTask.WaitAsync(SafetyTimeout);

        Assert.Equal(["inflight-1"], processedIds.ToArray());

        var deadLetters = GetDeadLetters(transport, "discard-ep");
        if (deadLetters is not null)
        {
            Assert.Empty(deadLetters);
        }
    }

    [Fact]
    public async Task PublishRacingStop_EitherDeliveredDiscardedOrThrows_NoDeadLetter()
    {
        const int iterations = 20;

        for (var iteration = 0; iteration < iterations; iteration++)
        {
            if (SupportsBoundedQueueBackpressure)
            {
                await RunBlockedPublisherRacingStopIterationAsync(iteration);
            }
            else
            {
                await RunPublisherRacingStopIterationAsync(iteration);
            }
        }
    }

    /// <summary>
    /// Deterministic writer-closed race for transports with bounded in-process queues: a publisher is confirmed
    /// started while the transport is Started and parked on a full queue (consumer handler blocked), and only THEN
    /// Stop is called. The blocked publish must complete without exception (accept-and-discard), be counted as
    /// discarded, and never reach the dead-letter queue.
    /// </summary>
    private async Task RunBlockedPublisherRacingStopIterationAsync(int iteration)
    {
        await using var transport = CreateTransport(queueCapacity: 1);
        await transport.Start("default");

        var contract = new MessageContractId($"race.stop.{iteration}", 1);
        var endpointName = $"race-ep-{iteration}";
        var ep = new EndpointDefinition(endpointName, "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var holdEntered = NewTcs();
        var releaseHold = NewTcs();
        var handledIds = new ConcurrentQueue<string>();

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            handledIds.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "hold")
            {
                holdEntered.TrySetResult();

                // Deliberately ignores the delivery token so Stop stays in Stopping until the test releases it.
                await releaseHold.Task;
            }
        });
        await consumer.Start();

        // Barrier 1: the single worker (limit 1, no read-ahead) is parked inside the "hold" handler.
        var holdResult = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "hold"));
        Assert.True(holdResult.Confirmed);
        Assert.True(holdResult.Routed);
        await holdEntered.Task.WaitAsync(SafetyTimeout);

        // Barrier 2: "fill" occupies the only slot of the bounded queue (capacity = 1).
        var fillResult = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "fill"));
        Assert.True(fillResult.Confirmed);

        // Barrier 3: while still Started, this publish passes the state check and parks on the full queue.
        var blockedPublish = transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "blocked"));
        Assert.False(blockedPublish.IsCompleted, $"Iteration {iteration}: publish must be blocked on the full queue before Stop.");

        // Only now begin Stop: it closes the queue writer underneath the blocked publisher (writer-closed branch).
        var stopTask = transport.Stop();

        var blockedResult = await blockedPublish.WaitAsync(SafetyTimeout);
        Assert.True(blockedResult.Confirmed, $"Iteration {iteration}: blocked publish must be accepted (confirmed) during Stop.");
        Assert.False(stopTask.IsCompleted, $"Iteration {iteration}: Stop must still be waiting on the in-flight handler.");

        releaseHold.TrySetResult();
        await stopTask.WaitAsync(SafetyTimeout);

        // Neither the queued nor the blocked message was handed to the consumer.
        Assert.Equal(["hold"], handledIds.ToArray());

        var discarded = GetDiscardedOnStopCount(transport, endpointName);
        if (discarded is not null)
        {
            Assert.Equal(2, discarded.Value);
        }

        var deadLetters = GetDeadLetters(transport, endpointName);
        if (deadLetters is not null)
        {
            Assert.Empty(deadLetters);
        }

        // After Stop completes the transport rejects new publishes.
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: $"after-{iteration}")));
    }

    /// <summary>
    /// Generic race for transports without bounded in-process backpressure (e.g. broker transports): publishes
    /// overlap Stop and each one is either confirmed or rejected with <see cref="InvalidOperationException"/>.
    /// </summary>
    private async Task RunPublisherRacingStopIterationAsync(int iteration)
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId($"race.stop.{iteration}", 1);
        var endpointName = $"race-ep-{iteration}";
        var ep = new EndpointDefinition(endpointName, "default", [contract], null, 2, null);
        await transport.Provisioner.Provision(ep);

        var holdEntered = NewTcs();
        var releaseHold = NewTcs();
        var stopInitiated = NewTcs();
        var stopCompleted = NewTcs();
        var overlapAttempted = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "hold")
            {
                holdEntered.TrySetResult();
                await releaseHold.Task.WaitAsync(ct);
            }
        });
        await consumer.Start();

        // Hold one handler in-flight so Stop is guaranteed to stay in Stopping while the publisher races it.
        var holdResult = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "hold"));
        Assert.True(holdResult.Confirmed);
        Assert.True(holdResult.Routed);
        await holdEntered.Task.WaitAsync(SafetyTimeout);

        var confirmedCount = 1;
        var rejectedByStopCount = 0;
        var unexpectedErrors = new ConcurrentBag<Exception>();

        var publisherTask = Task.Run(async () =>
        {
            // Handshake: wait until Stop has actually begun before racing publishes against Stop.
            await stopInitiated.Task.WaitAsync(SafetyTimeout);

            for (var i = 0; i < 64 && Volatile.Read(ref rejectedByStopCount) == 0; i++)
            {
                var id = $"race-{iteration}-{i}";
                try
                {
                    var res = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: id));
                    if (!res.Confirmed)
                    {
                        unexpectedErrors.Add(new InvalidOperationException("Publish returned Confirmed=false during stop race."));
                        break;
                    }

                    Interlocked.Increment(ref confirmedCount);
                }
                catch (InvalidOperationException)
                {
                    Interlocked.Increment(ref rejectedByStopCount);
                }
                catch (Exception ex)
                {
                    unexpectedErrors.Add(ex);
                    break;
                }
                finally
                {
                    overlapAttempted.TrySetResult();
                }
            }

            // Wait for Stop to finish and guarantee post-stop rejection is also verified deterministically.
            await stopCompleted.Task.WaitAsync(SafetyTimeout);
            if (Volatile.Read(ref rejectedByStopCount) == 0)
            {
                try
                {
                    await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: $"after-{iteration}"));
                    unexpectedErrors.Add(new InvalidOperationException("Publish succeeded after transport stopped."));
                }
                catch (InvalidOperationException)
                {
                    Interlocked.Increment(ref rejectedByStopCount);
                }
                catch (Exception ex)
                {
                    unexpectedErrors.Add(ex);
                }
            }
        });

        var stopTask = transport.Stop();
        stopInitiated.TrySetResult();

        await overlapAttempted.Task.WaitAsync(SafetyTimeout);
        releaseHold.TrySetResult();
        await stopTask.WaitAsync(SafetyTimeout);
        stopCompleted.TrySetResult();
        await publisherTask.WaitAsync(SafetyTimeout);

        Assert.Empty(unexpectedErrors);
        Assert.True(Volatile.Read(ref confirmedCount) >= 1, $"Iteration {iteration}: expected at least one confirmed publish before Stop.");
        Assert.True(Volatile.Read(ref rejectedByStopCount) >= 1, $"Iteration {iteration}: expected at least one InvalidOperationException during/after Stop.");

        var deadLetters = GetDeadLetters(transport, endpointName);
        if (deadLetters is not null)
        {
            Assert.Empty(deadLetters);
        }
    }

    [Theory]
    [InlineData("aster-custom")]
    [InlineData("ASTER-UPPER")]
    [InlineData("Aster-Schema-Version")]
    [InlineData("traceparent")]
    [InlineData("TraceParent")]
    public async Task Publish_ReservedHeaderPrefix_Throws(string reservedKey)
    {
        await using var transport = CreateTransport();
        await transport.Start("default");

        var contract = new MessageContractId("hdr.reserved", 1);
        var ep = new EndpointDefinition("hdr-reserved-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var env = CreateEnvelope(
            contract.Name,
            contract.Version,
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [reservedKey] = "forbidden",
            });

        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(env));
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(env, "hdr-reserved-ep"));

        await transport.Stop();
    }

    private static void UpdateMax(ref int location, int value)
    {
        int current;
        while ((current = Volatile.Read(ref location)) < value)
        {
            if (Interlocked.CompareExchange(ref location, value, current) == current)
            {
                break;
            }
        }
    }
}
