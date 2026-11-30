using System.Collections.Concurrent;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.ContractTests;

public sealed class InMemoryTransportPhase6ContractTests
{
    private const string PrivacySentinel = "ASTER-SECRET-SENTINEL";
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static TaskCompletionSource NewTcs() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static TaskCompletionSource<T> NewTcs<T>() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static MessageEnvelope CreateEnvelope(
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
            CreatedAtUtc: new DateTimeOffset(2026, 11, 30, 12, 0, 0, TimeSpan.Zero),
            CorrelationId: correlationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"v\":1}"));
    }

    [Fact]
    public void TransportCapabilities_NewMembers_DefaultToFalseAndNull()
    {
        var defaults = new TransportCapabilities();

        Assert.False(defaults.DelayedRedelivery);
        Assert.False(defaults.TemporaryEndpoints);
        Assert.Null(defaults.MessagingSystem);
    }

    [Fact]
    public async Task Capabilities_InMemory_DelayedRedelivery_TemporaryEndpoints_MessagingSystem()
    {
        await using var transport = new InMemoryTransport();
        var caps = transport.Capabilities;

        Assert.True(caps.DelayedRedelivery);
        Assert.True(caps.TemporaryEndpoints);
        Assert.Equal("aster_inmemory", caps.MessagingSystem);
    }

    [Fact]
    public async Task TimeProvider_SetBeforeStart_Works_NullOrAfterStart_Throws()
    {
        await using var transport = new InMemoryTransport();
        var customTime = new ManualTimeProvider();

        Assert.Same(TimeProvider.System, transport.TimeProvider);
        Assert.Throws<ArgumentNullException>(() => transport.TimeProvider = null!);

        transport.TimeProvider = customTime;
        Assert.Same(customTime, transport.TimeProvider);

        await transport.Start("default");

        Assert.Throws<InvalidOperationException>(() => transport.TimeProvider = TimeProvider.System);
        await transport.Stop();
    }

    [Fact]
    public async Task HealthProbe_InMemory_ReflectsLifecycleState()
    {
        var transport = new InMemoryTransport();
        var probe = Assert.IsAssignableFrom<ITransportHealthProbe>(transport);

        Assert.Equal(new TransportHealth(TransportHealthStatus.Unhealthy, "transport-not-started"), probe.GetHealth());

        await transport.Start("default");
        Assert.Equal(new TransportHealth(TransportHealthStatus.Healthy, "healthy"), probe.GetHealth());

        await transport.Stop();
        Assert.Equal(new TransportHealth(TransportHealthStatus.Unhealthy, "transport-stopped"), probe.GetHealth());

        await transport.DisposeAsync();
        Assert.Equal(new TransportHealth(TransportHealthStatus.Unhealthy, "transport-stopped"), probe.GetHealth());
    }

    [Fact]
    public async Task ScheduleRedelivery_DeliversCopyAfterTimerFires_WithIncrementedCountAndIsolatedBody()
    {
        var time = new ManualTimeProvider();
        await using var transport = new InMemoryTransport { TimeProvider = time };
        var armedDelays = new ConcurrentQueue<TimeSpan>();
        var timerArmed = NewTcs();
        transport.TestHooks = new InMemoryTestHooks
        {
            OnRedeliveryTimerArmed = d =>
            {
                armedDelays.Enqueue(d);
                timerArmed.TrySetResult();
            },
        };

        await transport.Start("default");

        var contract = new MessageContractId("redeliver.contract", 1);
        var ep = new EndpointDefinition("redeliver-ep", "default", [contract], null, 1, null)
        {
            RedeliveryIntervals = [TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5)],
        };
        await transport.Provisioner.Provision(ep);

        var firstHandled = NewTcs();
        var redeliveredTcs = NewTcs<TransportMessage>();
        var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);

        var sourceBody = Encoding.UTF8.GetBytes("{\"order\":99}");
        var expectedBody = sourceBody.ToArray();

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.RedeliveryCount == 0)
            {
                await scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(2), 1, ct);
                firstHandled.TrySetResult();
                return;
            }

            redeliveredTcs.TrySetResult(msg);
        });
        await consumer.Start();

        var sent = CreateEnvelope(
            contract.Name,
            contract.Version,
            body: sourceBody,
            messageId: "msg-r1",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [AsterHeaders.ReplyTo] = "aster.reply.0123456789abcdef0123456789abcdef",
                [AsterHeaders.InReplyTo] = "req-001",
                ["x-user"] = "keep",
            });

        await transport.Publisher.Send(sent, "redeliver-ep");
        await timerArmed.Task.WaitAsync(SafetyTimeout);
        await firstHandled.Task.WaitAsync(SafetyTimeout);

        // Mutate original caller buffer after scheduling to verify isolated copy.
        Array.Fill(sourceBody, (byte)'X');

        Assert.Equal([TimeSpan.FromSeconds(2)], armedDelays.ToArray());
        Assert.False(redeliveredTcs.Task.IsCompleted);

        time.Advance(TimeSpan.FromSeconds(2) - TimeSpan.FromMilliseconds(1));
        Assert.False(redeliveredTcs.Task.IsCompleted);

        time.Advance(TimeSpan.FromMilliseconds(1));
        var redelivered = await redeliveredTcs.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(1, redelivered.DeliveryCount);
        Assert.Equal(1, redelivered.RedeliveryCount);
        Assert.Equal("msg-r1", redelivered.Envelope.MessageId);
        Assert.Equal(expectedBody, redelivered.Envelope.Body.ToArray());
        Assert.Equal("aster.reply.0123456789abcdef0123456789abcdef", redelivered.ReplyTo);
        Assert.Equal("req-001", redelivered.InReplyTo);
        Assert.Equal("keep", redelivered.Envelope.Headers["x-user"]);
        Assert.False(redelivered.Envelope.Headers.ContainsKey(AsterHeaders.ReplyTo));
        Assert.False(redelivered.Envelope.Headers.ContainsKey(AsterHeaders.InReplyTo));

        await transport.Stop();
    }

    [Fact]
    public async Task ScheduleRedelivery_StopCancelsPendingTimers()
    {
        var time = new ManualTimeProvider();
        await using var transport = new InMemoryTransport { TimeProvider = time };
        var armed = NewTcs();
        transport.TestHooks = new InMemoryTestHooks
        {
            OnRedeliveryTimerArmed = _ => armed.TrySetResult(),
        };

        await transport.Start("default");

        var contract = new MessageContractId("redeliver.stop", 1);
        var ep = new EndpointDefinition("redeliver-stop-ep", "default", [contract], null, 1, null)
        {
            RedeliveryIntervals = [TimeSpan.FromSeconds(2)],
        };
        await transport.Provisioner.Provision(ep);

        var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
        var deliveryCount = 0;

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var count = Interlocked.Increment(ref deliveryCount);
            if (count == 1)
            {
                await scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(2), 1, ct);
            }
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "msg-stop"), "redeliver-stop-ep");
        await armed.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(1, time.ActiveTimerCount);

        await transport.Stop();

        Assert.Equal(0, time.ActiveTimerCount);
        Assert.True(time.DisposedTimerCount >= 1);

        // Advancing past the original interval after Stop must never fire or deliver.
        time.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal(1, Volatile.Read(ref deliveryCount));
        Assert.Empty(transport.GetDeadLetters("redeliver-stop-ep"));
    }

    [Fact]
    public async Task ScheduleRedelivery_QueueFull_UsesThreadPoolBackpressure_ResumesAfterDrain_AndCancelsOnStop()
    {
        // Case 1: full queue unblocks on drain and delivers scheduled redelivery.
        var time1 = new ManualTimeProvider();
        await using (var transport = new InMemoryTransport { QueueCapacity = 1, TimeProvider = time1 })
        {
            await transport.Start("default");
            var contract = new MessageContractId("bp.redeliver", 1);
            var ep = new EndpointDefinition("bp-redel-ep", "default", [contract], null, 1, null)
            {
                RedeliveryIntervals = [TimeSpan.FromSeconds(2)],
            };
            await transport.Provisioner.Provision(ep);

            var holdEntered = NewTcs();
            var releaseHold = NewTcs();
            var redeliveryReceived = NewTcs<TransportMessage>();

            await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
            {
                if (msg.Envelope.MessageId == "hold")
                {
                    holdEntered.TrySetResult();
                    await releaseHold.Task;
                }
                else if (msg.Envelope.MessageId == "target" && msg.RedeliveryCount == 1)
                {
                    redeliveryReceived.TrySetResult(msg);
                }
            });
            await consumer.Start();

            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "hold"), "bp-redel-ep");
            await holdEntered.Task.WaitAsync(SafetyTimeout);

            // Occupy the single queue slot so TryWrite from timer callback returns false.
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "filler"), "bp-redel-ep");

            var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
            var targetMsg = new TransportMessage(
                CreateEnvelope(contract.Name, contract.Version, messageId: "target"),
                "default",
                "bp-redel-ep",
                1);
            await scheduler.ScheduleRedelivery(targetMsg, TimeSpan.FromSeconds(2), 1);

            // Advance fires the timer synchronously without deadlocking; thread pool write waits on full channel.
            time1.Advance(TimeSpan.FromSeconds(2));
            Assert.False(redeliveryReceived.Task.IsCompleted);

            releaseHold.TrySetResult();
            var delivered = await redeliveryReceived.Task.WaitAsync(SafetyTimeout);
            Assert.Equal(1, delivered.RedeliveryCount);

            await transport.Stop();
        }

        // Case 2: full queue when timer fires is cancelled cleanly by Stop without hanging or dead-lettering.
        var time2 = new ManualTimeProvider();
        var logger2 = new EventCapturingLogger();
        await using (var transport = new InMemoryTransport(logger2) { QueueCapacity = 1, TimeProvider = time2 })
        {
            await transport.Start("default");
            var contract = new MessageContractId("bp.redeliver.stop", 1);
            var ep = new EndpointDefinition("bp-redel-stop-ep", "default", [contract], null, 1, null)
            {
                RedeliveryIntervals = [TimeSpan.FromSeconds(2)],
            };
            await transport.Provisioner.Provision(ep);

            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "filler"), "bp-redel-stop-ep");

            var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
            var targetMsg = new TransportMessage(
                CreateEnvelope(contract.Name, contract.Version, messageId: "blocked-redel"),
                "default",
                "bp-redel-stop-ep",
                1);
            await scheduler.ScheduleRedelivery(targetMsg, TimeSpan.FromSeconds(2), 1);

            Assert.Empty(transport.GetPendingBackpressureWritesSnapshot());

            // Timer fires synchronously inside Advance; TryWrite fails on the full queue, so exactly one
            // backpressure write task must be registered and still pending (no reader drains the queue).
            time2.Advance(TimeSpan.FromSeconds(2));
            var backpressureWrite = Assert.Single(transport.GetPendingBackpressureWritesSnapshot());
            Assert.False(backpressureWrite.IsCompleted);

            await transport.Stop().WaitAsync(SafetyTimeout);

            // Stop awaited the cancelled write: it completed without faulting and never wrote the redelivery,
            // so only the original filler is discarded from the queue.
            Assert.True(backpressureWrite.IsCompletedSuccessfully);
            var discarded = Assert.Single(logger2.Entries, e => e.EventId.Id == 1004);
            Assert.Contains("Discarded 1 queued message(s)", discarded.Message, StringComparison.Ordinal);
            Assert.Empty(transport.GetDeadLetters("bp-redel-stop-ep"));
        }
    }

    [Fact]
    public async Task ScheduleRedelivery_InvalidArgumentsOrLifecycleState_Throws()
    {
        await using var transport = new InMemoryTransport();
        var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
        var msg = new TransportMessage(CreateEnvelope(), "default", "ep", 1);

        await Assert.ThrowsAsync<ArgumentNullException>(() => scheduler.ScheduleRedelivery(null!, TimeSpan.FromSeconds(1), 1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(-1), 1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), -1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), 1_001));

        // Before Start
        await Assert.ThrowsAsync<InvalidOperationException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), 1));

        await transport.Start("default");

        // Unprovisioned endpoint
        await Assert.ThrowsAsync<InvalidOperationException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), 1));

        // Pre-cancelled token surfaces OCE (NIT1)
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), 1, cts.Token));

        await transport.Stop();

        // After Stop
        await Assert.ThrowsAsync<InvalidOperationException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), 1));
    }

    [Fact]
    public async Task ScheduleRedelivery_TooLargeDelay_OrCreateTimerThrows_DoesNotLeakPendingEntry()
    {
        var logger = new EventCapturingLogger();
        var throwingTime = new ThrowingTimerTimeProvider();
        await using var transport = new InMemoryTransport(logger) { TimeProvider = throwingTime };
        await transport.Start("default");

        var contract = new MessageContractId("redeliver.timerfail", 1);
        var ep = new EndpointDefinition("timerfail-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
        var msg = new TransportMessage(CreateEnvelope(contract.Name, contract.Version), "default", "timerfail-ep", 1);

        // Exceeds System.Threading.Timer maximum dueTime -> ArgumentOutOfRangeException before registration.
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.MaxValue, 1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromMilliseconds((double)uint.MaxValue), 1));

        // Custom TimeProvider throwing inside CreateTimer must also clean up any pending entry.
        throwingTime.ThrowOnCreateTimer = true;
        await Assert.ThrowsAsync<InvalidOperationException>(() => scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), 1));

        await transport.Stop();
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 2601);
    }

    [Fact]
    public async Task ScheduleRedelivery_WrongTransportName_OrTemporaryEndpoint_ThrowsArgumentException()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("mem-a");

        var contract = new MessageContractId("redeliver.mismatch", 1);
        var ep = new EndpointDefinition("ep-a", "mem-a", [contract], null, 1, null);
        var tempEp = new EndpointDefinition("aster.reply.0123456789abcdef0123456789abcdef", "mem-a", [contract], null, 1, false)
        {
            Temporary = true,
        };
        await transport.Provisioner.Provision(ep);
        await transport.Provisioner.Provision(tempEp);

        var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);

        var wrongTransportMsg = new TransportMessage(CreateEnvelope(contract.Name, contract.Version), "mem-b", "ep-a", 1);
        await Assert.ThrowsAsync<ArgumentException>(() => scheduler.ScheduleRedelivery(wrongTransportMsg, TimeSpan.FromSeconds(1), 1));

        var tempMsg = new TransportMessage(CreateEnvelope(contract.Name, contract.Version), "mem-a", tempEp.Name, 1);
        await Assert.ThrowsAsync<ArgumentException>(() => scheduler.ScheduleRedelivery(tempMsg, TimeSpan.FromSeconds(1), 1));

        await transport.Stop();
    }

    [Fact]
    public async Task DisposeAsync_WithoutStop_CancelsPendingTimers_NoCallbackOrException()
    {
        var time = new ManualTimeProvider();
        var transport = new InMemoryTransport { TimeProvider = time };
        var armed = NewTcs();
        transport.TestHooks = new InMemoryTestHooks
        {
            OnRedeliveryTimerArmed = _ => armed.TrySetResult(),
        };

        await transport.Start("default");

        var contract = new MessageContractId("redeliver.dispose", 1);
        var ep = new EndpointDefinition("dispose-timer-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
        var callbackCount = 0;

        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (Interlocked.Increment(ref callbackCount) == 1)
            {
                await scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(2), 1, ct);
            }
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "disp-msg"), "dispose-timer-ep");
        await armed.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1, time.ActiveTimerCount);

        // DisposeAsync directly without calling Stop() first.
        await transport.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.True(time.DisposedTimerCount >= 1);

        // Advancing past the timer due time must never invoke the callback or throw.
        time.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal(1, Volatile.Read(ref callbackCount));
    }

    [Fact]
    public async Task DeadLetterQueueAdmin_Inspect_And_Requeue_InMemory_Behavior()
    {
        var time = new ManualTimeProvider();
        await using var transport = new InMemoryTransport { TimeProvider = time };
        var admin = Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        await transport.Start("default");

        var contract = new MessageContractId("dlq.admin", 1);
        var ep = new EndpointDefinition("dlq-admin-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var failMode = true;
        var sentinel1 = NewTcs();
        var requeuedMessages = new ConcurrentQueue<TransportMessage>();
        var allRequeuedDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel-1")
            {
                sentinel1.TrySetResult();
                return Task.CompletedTask;
            }

            if (Volatile.Read(ref failMode))
            {
                throw new InvalidOperationException("failure-with-secret " + PrivacySentinel);
            }

            requeuedMessages.Enqueue(m);
            if (requeuedMessages.Count == 2)
            {
                allRequeuedDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        // Seed dead letters with non-zero RedeliveryCount via ScheduleRedelivery so Requeue proves Reset to 0.
        var scheduler = Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
        for (var i = 1; i <= 3; i++)
        {
            var headers = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-secret"] = PrivacySentinel,
            };
            var env = CreateEnvelope(
                contract.Name,
                contract.Version,
                body: Encoding.UTF8.GetBytes($"{{\"secret\":\"{PrivacySentinel}\",\"i\":{i}}}"),
                messageId: $"dlq-{i}",
                correlationId: $"corr-{i}",
                tenantId: PrivacySentinel,
                partitionKey: PrivacySentinel,
                headers: headers);

            var msg = new TransportMessage(env, "default", "dlq-admin-ep", 1, redeliveryCount: 2)
            {
                ReplyTo = "aster.reply.0123456789abcdef0123456789abcdef",
                InReplyTo = $"req-{i}",
            };
            await scheduler.ScheduleRedelivery(msg, TimeSpan.FromSeconds(1), redeliveryCount: 2);
        }

        // Advance ManualTimeProvider synchronously so all 3 redeliveries enqueue into the channel in order before sentinel-1.
        time.Advance(TimeSpan.FromSeconds(1));

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel-1"), "dlq-admin-ep");
        await sentinel1.Task.WaitAsync(SafetyTimeout);

        // Inspect returns oldest N without mutating DLQ state and exposes no payload or sentinel.
        var inspected = await admin.Inspect("dlq-admin-ep", 2);
        Assert.Equal(2, inspected.Count);
        Assert.Equal("dlq-1", inspected[0].MessageId);
        Assert.Equal("dlq-2", inspected[1].MessageId);
        Assert.Equal("consumer-faulted", inspected[0].Reason);
        Assert.Equal(typeof(InvalidOperationException).FullName, inspected[0].ExceptionType);
        Assert.Equal("corr-1", inspected[0].CorrelationId);
        Assert.Equal(3, transport.GetDeadLetters("dlq-admin-ep").Count);

        foreach (var info in inspected)
        {
            Assert.DoesNotContain(PrivacySentinel, info.ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain(PrivacySentinel, info.ExceptionType ?? string.Empty, StringComparison.Ordinal);
        }

        // Requeue oldest 2 back to endpoint with RedeliveryCount=0 and DeliveryCount=1.
        Volatile.Write(ref failMode, false);
        var moved = await admin.Requeue("dlq-admin-ep", 2);
        Assert.Equal(2, moved);

        var remaining = Assert.Single(transport.GetDeadLetters("dlq-admin-ep"));
        Assert.Equal("dlq-3", remaining.Message.Envelope.MessageId);

        await allRequeuedDone.Task.WaitAsync(SafetyTimeout);
        var delivered = requeuedMessages.ToArray();
        Assert.Equal(["dlq-1", "dlq-2"], delivered.Select(m => m.Envelope.MessageId).ToArray());
        Assert.All(delivered, m =>
        {
            Assert.Equal(0, m.RedeliveryCount);
            Assert.Equal(1, m.DeliveryCount);
            Assert.Equal("aster.reply.0123456789abcdef0123456789abcdef", m.ReplyTo);
            Assert.StartsWith("req-", m.InReplyTo, StringComparison.Ordinal);
        });

        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterQueueAdmin_Requeue_CancelledOnFullQueue_PreservesDeadLetter()
    {
        await using var transport = new InMemoryTransport { QueueCapacity = 1 };
        var admin = Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        await transport.Start("default");

        var contract = new MessageContractId("dlq.cancel", 1);
        var ep = new EndpointDefinition("dlq-cancel-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var sentinel = NewTcs();
        var holdEntered = NewTcs();
        var releaseHold = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, async (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinel.TrySetResult();
                return;
            }

            if (m.Envelope.MessageId == "hold")
            {
                holdEntered.TrySetResult();
                await releaseHold.Task;
                return;
            }

            throw new InvalidOperationException("fail");
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m1"), "dlq-cancel-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m2"), "dlq-cancel-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "dlq-cancel-ep");
        await sentinel.Task.WaitAsync(SafetyTimeout);

        // Hold the single worker in-flight and fill the 1-slot bounded queue without closing the writer.
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "hold"), "dlq-cancel-ep");
        await holdEntered.Task.WaitAsync(SafetyTimeout);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queue-blocker"), "dlq-cancel-ep");

        using var cts = new CancellationTokenSource();
        var requeueTask = admin.Requeue("dlq-cancel-ep", 2, cts.Token);
        Assert.False(requeueTask.IsCompleted);
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => requeueTask.WaitAsync(SafetyTimeout));
        Assert.Equal(["m1", "m2"], transport.GetDeadLetters("dlq-cancel-ep").Select(d => d.Message.Envelope.MessageId).ToArray());

        releaseHold.TrySetResult();
        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterQueueAdmin_Requeue_PoisonMessage_RunsHandlerOnce_ReturnsOne_AndRemainsInDlq()
    {
        await using var transport = new InMemoryTransport();
        var admin = Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        await transport.Start("default");

        var contract = new MessageContractId("dlq.poison", 1);
        var ep = new EndpointDefinition("dlq-poison-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var poisonHandlerCalls = 0;
        var initialSentinel = NewTcs();
        var postRequeueSentinel = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel-initial")
            {
                initialSentinel.TrySetResult();
                return Task.CompletedTask;
            }

            if (m.Envelope.MessageId == "sentinel-after")
            {
                postRequeueSentinel.TrySetResult();
                return Task.CompletedTask;
            }

            Interlocked.Increment(ref poisonHandlerCalls);
            throw new InvalidOperationException("always-poison");
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "poison-1"), "dlq-poison-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel-initial"), "dlq-poison-ep");
        await initialSentinel.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(1, Volatile.Read(ref poisonHandlerCalls));
        Assert.Single(transport.GetDeadLetters("dlq-poison-ep"));

        // Reset counter, requeue with maxMessages = 10_000 while consumer keeps failing fast.
        Volatile.Write(ref poisonHandlerCalls, 0);
        var requeuedCount = await admin.Requeue("dlq-poison-ep", 10_000);
        Assert.Equal(1, requeuedCount);

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel-after"), "dlq-poison-ep");
        await postRequeueSentinel.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(1, Volatile.Read(ref poisonHandlerCalls));
        var remaining = Assert.Single(transport.GetDeadLetters("dlq-poison-ep"));
        Assert.Equal("poison-1", remaining.Message.Envelope.MessageId);

        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterQueueAdmin_Requeue_CancelledWhenDlqRefilledToCapacity_DropsOldestNotNewest()
    {
        using var cts = new CancellationTokenSource();
        var logger = new EventCapturingLogger(onEntry: entry =>
        {
            if (entry.EventId.Id == 1002 && entry.Message.Contains("'m3'", StringComparison.Ordinal))
            {
                // Cancel Requeue synchronously the instant m3 is dead-lettered (DLQ has [m2, m3] at capacity 2)
                // before worker 2 returns to read queue-blocker.
                cts.Cancel();
            }
        });

        await using var transport = new InMemoryTransport(logger)
        {
            QueueCapacity = 1,
            DeadLetterCapacity = 2,
        };
        var admin = Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        await transport.Start("default");

        var contract = new MessageContractId("dlq.n4", 1);
        var ep = new EndpointDefinition("dlq-n4-ep", "default", [contract], null, 2, null);
        await transport.Provisioner.Provision(ep);

        var m1Dlq = NewTcs();
        var m2Dlq = NewTcs();
        var holdEntered = NewTcs();
        var releaseHold = NewTcs();
        var m3Entered = NewTcs();
        var releaseM3 = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (m, _) =>
        {
            switch (m.Envelope.MessageId)
            {
                case "m1":
                    m1Dlq.TrySetResult();
                    throw new InvalidOperationException("fail-1");
                case "m2":
                    m2Dlq.TrySetResult();
                    throw new InvalidOperationException("fail-2");
                case "hold-1":
                    holdEntered.TrySetResult();
                    await releaseHold.Task;
                    return;
                case "m3":
                    m3Entered.TrySetResult();
                    await releaseM3.Task;
                    throw new InvalidOperationException("fail-3");
            }
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m1"), "dlq-n4-ep");
        await m1Dlq.Task.WaitAsync(SafetyTimeout);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m2"), "dlq-n4-ep");
        await m2Dlq.Task.WaitAsync(SafetyTimeout);

        // Wait until m2 is stored in DLQ by sending hold-1 on worker 1 after both m1/m2 are processed.
        // Use a temporary sentinel before hold-1 to guarantee both m1 and m2 have reached DLQ.
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel-before-hold"), "dlq-n4-ep");

        // Now occupy both workers (limit=2) and fill the 1-slot bounded queue.
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "hold-1"), "dlq-n4-ep");
        await holdEntered.Task.WaitAsync(SafetyTimeout);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m3"), "dlq-n4-ep");
        await m3Entered.Task.WaitAsync(SafetyTimeout);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queue-blocker"), "dlq-n4-ep");

        // Requeue pops m1 (DLQ=[m2]) and blocks on full queue.
        var requeueTask = admin.Requeue("dlq-n4-ep", 1, cts.Token);
        Assert.False(requeueTask.IsCompleted);

        // Release m3 to fail into DLQ (DLQ=[m2, m3], count=2 == capacity), triggering cts.Cancel() synchronously.
        releaseM3.TrySetResult();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => requeueTask.WaitAsync(SafetyTimeout));

        // Dropping oldest must preserve newest entries [m2, m3] and drop oldest m1.
        Assert.Equal(["m2", "m3"], transport.GetDeadLetters("dlq-n4-ep").Select(d => d.Message.Envelope.MessageId).ToArray());

        releaseHold.TrySetResult();
        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterQueueAdmin_InvalidArgsOrLifecycleState_Throws()
    {
        await using var transport = new InMemoryTransport();
        var admin = Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);

        await Assert.ThrowsAsync<InvalidOperationException>(() => admin.Inspect("ep", 1));
        await Assert.ThrowsAsync<InvalidOperationException>(() => admin.Requeue("ep", 1));

        await transport.Start("default");

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Inspect("ep", 0));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Inspect("ep", 10_001));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Requeue("ep", 0));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Requeue("ep", 10_001));
        await Assert.ThrowsAsync<ArgumentException>(() => admin.Inspect("", 1));
        await Assert.ThrowsAsync<ArgumentException>(() => admin.Inspect("missing-ep", 1));
        await Assert.ThrowsAsync<ArgumentException>(() => admin.Requeue("missing-ep", 1));

        await transport.Stop();

        await Assert.ThrowsAsync<InvalidOperationException>(() => admin.Inspect("ep", 1));
        await Assert.ThrowsAsync<InvalidOperationException>(() => admin.Requeue("ep", 1));
    }

    [Fact]
    public async Task TemporaryEndpoint_SendExclusive_NoPublishFanOut_NoDlq_RemovedOnStop()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var replyContract = new MessageContractId("reply.msg", 1);
        var durableTemp = new EndpointDefinition("aster.reply.0123456789abcdef0123456789abcdef", "default", [replyContract], null, 4, true)
        {
            Temporary = true,
        };
        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.Provisioner.Provision(durableTemp));

        var tempEp = new EndpointDefinition("aster.reply.0123456789abcdef0123456789abcdef", "default", [replyContract], null, 4, false)
        {
            Temporary = true,
        };
        var regularEp = new EndpointDefinition("regular-ep", "default", [replyContract], null, 1, null);

        await transport.Provisioner.Provision(tempEp);
        // Re-provisioning identical temporary endpoint is idempotent.
        await transport.Provisioner.Provision(tempEp);
        await transport.Provisioner.Provision(regularEp);

        var tempReceived = new ConcurrentQueue<TransportMessage>();
        var tempSentinel = NewTcs();
        var regularReceived = new ConcurrentQueue<TransportMessage>();
        var regularDone = NewTcs();

        await using var tempConsumer = transport.CreateConsumer(tempEp, (m, _) =>
        {
            if (m.Envelope.MessageId == "temp-fault")
            {
                throw new InvalidOperationException("reply-parse-error");
            }

            if (m.Envelope.MessageId == "temp-reject")
            {
                throw new MessageRejectedException("bad-reply");
            }

            if (m.Envelope.MessageId == "temp-sentinel")
            {
                tempSentinel.TrySetResult();
                return Task.CompletedTask;
            }

            tempReceived.Enqueue(m);
            return Task.CompletedTask;
        });

        // Exclusive: a second consumer on the same temporary endpoint is rejected.
        Assert.Throws<InvalidOperationException>(() => transport.CreateConsumer(tempEp, (_, _) => Task.CompletedTask));

        await using var regularConsumer = transport.CreateConsumer(regularEp, (m, _) =>
        {
            regularReceived.Enqueue(m);
            regularDone.TrySetResult();
            return Task.CompletedTask;
        });

        await tempConsumer.Start();
        await regularConsumer.Start();

        // Publish must NOT fan-out to temporary endpoints (exclusive Send-only target).
        await transport.Publisher.Publish(CreateEnvelope(replyContract.Name, replyContract.Version, messageId: "pub-1"));
        await regularDone.Task.WaitAsync(SafetyTimeout);

        // Send directly to temporary endpoint delivers normally, and failures are NOT dead-lettered.
        var sendOk = await transport.Publisher.Send(CreateEnvelope(replyContract.Name, replyContract.Version, messageId: "send-1"), tempEp.Name);
        Assert.True(sendOk.Confirmed);
        Assert.True(sendOk.Routed);

        await transport.Publisher.Send(CreateEnvelope(replyContract.Name, replyContract.Version, messageId: "temp-fault"), tempEp.Name);
        await transport.Publisher.Send(CreateEnvelope(replyContract.Name, replyContract.Version, messageId: "temp-reject"), tempEp.Name);
        await transport.Publisher.Send(CreateEnvelope(replyContract.Name, replyContract.Version, messageId: "temp-sentinel"), tempEp.Name);
        await tempSentinel.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(["pub-1"], regularReceived.Select(m => m.Envelope.MessageId).ToArray());
        Assert.Equal(["send-1"], tempReceived.Select(m => m.Envelope.MessageId).ToArray());
        Assert.Empty(transport.GetDeadLetters(tempEp.Name));

        var admin = Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        await Assert.ThrowsAsync<ArgumentException>(() => admin.Inspect(tempEp.Name, 1));

        await transport.Stop();
        Assert.False(transport.HasEndpoint(tempEp.Name));
        Assert.Empty(transport.GetDeadLetters(tempEp.Name));
    }

    [Fact]
    public async Task ReplyHeaders_MovedToTransportMessage_NotInEnvelopeHeaders()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var contract = new MessageContractId("nit8.msg", 1);
        var ep = new EndpointDefinition("nit8-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var deliveredMessages = new ConcurrentQueue<TransportMessage>();
        var done = NewTcs();
        var crashOnce = true;

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "crash-reply" && Volatile.Read(ref crashOnce))
            {
                Volatile.Write(ref crashOnce, false);
                throw new SimulatedCrashException();
            }

            deliveredMessages.Enqueue(m);
            if (deliveredMessages.Count == 3)
            {
                done.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        const string replyAddr = "aster.reply.0123456789abcdef0123456789abcdef";

        await transport.Publisher.Send(
            CreateEnvelope(
                contract.Name,
                contract.Version,
                messageId: "send-reply",
                headers: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    [AsterHeaders.ReplyTo] = replyAddr,
                    [AsterHeaders.InReplyTo] = "req-1",
                    ["x-user"] = "u1",
                }),
            "nit8-ep");

        await transport.Publisher.Publish(
            CreateEnvelope(
                contract.Name,
                contract.Version,
                messageId: "pub-reply",
                headers: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    [AsterHeaders.ReplyTo] = replyAddr,
                    [AsterHeaders.InReplyTo] = "req-2",
                    ["x-user"] = "u2",
                }));

        await transport.Publisher.Send(
            CreateEnvelope(
                contract.Name,
                contract.Version,
                messageId: "crash-reply",
                headers: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    [AsterHeaders.ReplyTo] = replyAddr,
                    [AsterHeaders.InReplyTo] = "req-3",
                }),
            "nit8-ep");

        await done.Task.WaitAsync(SafetyTimeout);

        var msgs = deliveredMessages.ToDictionary(m => m.Envelope.MessageId, StringComparer.Ordinal);
        Assert.Equal(replyAddr, msgs["send-reply"].ReplyTo);
        Assert.Equal("req-1", msgs["send-reply"].InReplyTo);
        Assert.Equal("u1", msgs["send-reply"].Envelope.Headers["x-user"]);
        Assert.False(msgs["send-reply"].Envelope.Headers.ContainsKey(AsterHeaders.ReplyTo));
        Assert.False(msgs["send-reply"].Envelope.Headers.ContainsKey(AsterHeaders.InReplyTo));

        Assert.Equal(replyAddr, msgs["pub-reply"].ReplyTo);
        Assert.Equal("req-2", msgs["pub-reply"].InReplyTo);
        Assert.Equal("u2", msgs["pub-reply"].Envelope.Headers["x-user"]);
        Assert.False(msgs["pub-reply"].Envelope.Headers.ContainsKey(AsterHeaders.ReplyTo));
        Assert.False(msgs["pub-reply"].Envelope.Headers.ContainsKey(AsterHeaders.InReplyTo));

        Assert.Equal(2, msgs["crash-reply"].DeliveryCount);
        Assert.Equal(replyAddr, msgs["crash-reply"].ReplyTo);
        Assert.Equal("req-3", msgs["crash-reply"].InReplyTo);
        Assert.False(msgs["crash-reply"].Envelope.Headers.ContainsKey(AsterHeaders.ReplyTo));
        Assert.False(msgs["crash-reply"].Envelope.Headers.ContainsKey(AsterHeaders.InReplyTo));

        // Non-canonical case variants remain forbidden reserved headers.
        var badCase = CreateEnvelope(
            contract.Name,
            contract.Version,
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["Aster-Reply-To"] = replyAddr,
            });
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(badCase, "nit8-ep"));

        await transport.Stop();
    }

    private sealed class ManualTimeProvider : TimeProvider
    {
        private readonly object _lock = new();
        private readonly List<ManualTimer> _timers = [];
        private DateTimeOffset _utcNow = new(2026, 11, 30, 0, 0, 0, TimeSpan.Zero);
        private long _timestamp;

        public int ActiveTimerCount
        {
            get
            {
                lock (_lock)
                {
                    return _timers.Count(t => !t.Disposed && t.DueAtTicks >= 0);
                }
            }
        }

        public int DisposedTimerCount { get; private set; }

        public override DateTimeOffset GetUtcNow()
        {
            lock (_lock)
            {
                return _utcNow;
            }
        }

        public override long GetTimestamp() => Volatile.Read(ref _timestamp);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            lock (_lock)
            {
                var dueAt = dueTime == Timeout.InfiniteTimeSpan ? -1L : _utcNow.UtcTicks + dueTime.Ticks;
                var timer = new ManualTimer(this, callback, state, dueAt, period);
                _timers.Add(timer);
                return timer;
            }
        }

        public void Advance(TimeSpan delta)
        {
            List<(TimerCallback Callback, object? State)> due = [];
            lock (_lock)
            {
                _utcNow += delta;
                Interlocked.Add(ref _timestamp, delta.Ticks);
                var nowTicks = _utcNow.UtcTicks;

                foreach (var timer in _timers)
                {
                    if (!timer.Disposed && timer.DueAtTicks >= 0 && timer.DueAtTicks <= nowTicks)
                    {
                        timer.DueAtTicks = timer.Period == Timeout.InfiniteTimeSpan || timer.Period <= TimeSpan.Zero
                            ? -1L
                            : nowTicks + timer.Period.Ticks;
                        due.Add((timer.Callback, timer.State));
                    }
                }
            }

            foreach (var item in due)
            {
                item.Callback(item.State);
            }
        }

        private void OnTimerDisposed()
        {
            lock (_lock)
            {
                DisposedTimerCount++;
            }
        }

        private sealed class ManualTimer(
            ManualTimeProvider owner,
            TimerCallback callback,
            object? state,
            long dueAtTicks,
            TimeSpan period) : ITimer
        {
            public TimerCallback Callback { get; } = callback;
            public object? State { get; } = state;
            public long DueAtTicks { get; set; } = dueAtTicks;
            public TimeSpan Period { get; private set; } = period;
            public bool Disposed { get; private set; }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner._lock)
                {
                    if (Disposed)
                    {
                        return false;
                    }

                    DueAtTicks = dueTime == Timeout.InfiniteTimeSpan ? -1L : owner._utcNow.UtcTicks + dueTime.Ticks;
                    Period = period;
                    return true;
                }
            }

            public void Dispose()
            {
                lock (owner._lock)
                {
                    if (Disposed)
                    {
                        return;
                    }

                    Disposed = true;
                    DueAtTicks = -1L;
                    owner.OnTimerDisposed();
                }
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class ThrowingTimerTimeProvider : TimeProvider
    {
        public bool ThrowOnCreateTimer { get; set; }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            if (ThrowOnCreateTimer)
            {
                throw new InvalidOperationException("simulated-create-timer-failure");
            }

            return System.CreateTimer(callback, state, dueTime, period);
        }
    }

    private sealed class EventCapturingLogger(Action<(LogLevel Level, EventId EventId, string Message)>? onEntry = null)
        : ILogger<InMemoryTransport>
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var entry = (logLevel, eventId, formatter(state, exception));
            Entries.Enqueue(entry);
            onEntry?.Invoke(entry);
        }
    }
}
