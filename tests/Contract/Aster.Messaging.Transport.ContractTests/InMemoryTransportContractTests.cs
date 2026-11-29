using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.ContractTests;

public sealed class InMemoryTransportContractTests : TransportContractTests
{
    private readonly ConditionalWeakTable<IMessageTransport, DiscardCapturingLogger> _discardLoggers = new();

    protected override IMessageTransport CreateTransport(int? queueCapacity = null)
    {
        var logger = new DiscardCapturingLogger();
        var transport = new InMemoryTransport(logger);
        if (queueCapacity.HasValue)
        {
            transport.QueueCapacity = queueCapacity.Value;
        }

        _discardLoggers.AddOrUpdate(transport, logger);
        return transport;
    }

    protected override bool SupportsBoundedQueueBackpressure => true;

    protected override int? GetDiscardedOnStopCount(IMessageTransport transport, string endpointName) =>
        _discardLoggers.TryGetValue(transport, out var logger) ? logger.GetDiscardedCount(endpointName) : null;

    protected override IReadOnlyList<DeadLetterRecord>? GetDeadLetters(IMessageTransport transport, string endpointName)
    {
        var inMemory = (InMemoryTransport)transport;
        return inMemory.GetDeadLetters(endpointName)
            .Select(d => new DeadLetterRecord(d.Message, d.Reason, d.ExceptionType))
            .ToArray();
    }

    [Fact]
    public async Task GetDeadLetters_Snapshot_CapacityBounded_UnknownEndpointEmpty()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        // Unknown endpoint returns empty list.
        Assert.Empty(transport.GetDeadLetters("unknown-endpoint"));

        var contract = new MessageContractId("dlq.cap", 1);
        var ep = new EndpointDefinition("dlq-cap-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        const int totalFailures = 1005;
        var sentinel1Done = NewTcs();
        var sentinel2Done = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel-1")
            {
                sentinel1Done.TrySetResult();
                return Task.CompletedTask;
            }

            if (m.Envelope.MessageId == "sentinel-2")
            {
                sentinel2Done.TrySetResult();
                return Task.CompletedTask;
            }

            throw new InvalidOperationException("fail");
        });
        await consumer.Start();

        for (var i = 0; i < totalFailures; i++)
        {
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: $"fail-{i}"), "dlq-cap-ep");
        }

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel-1"), "dlq-cap-ep");
        await sentinel1Done.Task.WaitAsync(SafetyTimeout);

        var snapshot1 = transport.GetDeadLetters("dlq-cap-ep");
        Assert.Equal(1000, snapshot1.Count);
        // Oldest 5 (fail-0..fail-4) dropped; oldest remaining is fail-5, newest is fail-1004.
        Assert.Equal("fail-5", snapshot1[0].Message.Envelope.MessageId);
        Assert.Equal("fail-1004", snapshot1[^1].Message.Envelope.MessageId);

        // Add one more dead letter and verify snapshot1 is immutable and unaffected.
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "fail-1005"), "dlq-cap-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel-2"), "dlq-cap-ep");
        await sentinel2Done.Task.WaitAsync(SafetyTimeout);

        Assert.Equal("fail-5", snapshot1[0].Message.Envelope.MessageId);
        Assert.Equal("fail-1004", snapshot1[^1].Message.Envelope.MessageId);

        var snapshot2 = transport.GetDeadLetters("dlq-cap-ep");
        Assert.Equal(1000, snapshot2.Count);
        Assert.Equal("fail-6", snapshot2[0].Message.Envelope.MessageId);
        Assert.Equal("fail-1005", snapshot2[^1].Message.Envelope.MessageId);

        await transport.Stop();
    }

    [Fact]
    public async Task QueueCapacity_SetAfterStart_Throws()
    {
        await using var transport = new InMemoryTransport();
        transport.QueueCapacity = 50;
        Assert.Equal(50, transport.QueueCapacity);

        await transport.Start("default");

        Assert.Throws<InvalidOperationException>(() => transport.QueueCapacity = 100);

        await transport.Stop();
    }

    [Fact]
    public async Task Capabilities_InMemory_MatchDocumentedValues()
    {
        await using var transport = new InMemoryTransport();
        var caps = transport.Capabilities;

        Assert.True(caps.PublisherConfirms);
        Assert.False(caps.DelayedDelivery);
        Assert.True(caps.NativeDeadLettering);
        Assert.False(caps.Ordering);
        Assert.False(caps.Partitioning);
        Assert.False(caps.Transactions);
        Assert.False(caps.Durable);
        Assert.False(caps.Prefetch);
        Assert.True(caps.ConcurrentConsumers);
        Assert.Null(caps.MaxPayloadBytes);
        Assert.Null(caps.MaxHeaderCount);
    }

    [Fact]
    public async Task DeadLetterLog_SanitizesUntrustedMessageId_NoLogForgingOrOversizedEntry()
    {
        var logger = new CapturingTransportLogger();
        await using var transport = new InMemoryTransport(logger);
        await transport.Start("default");

        var contract = new MessageContractId("log.safe", 1);
        var ep = new EndpointDefinition("log-safe-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var sentinelDone = NewTcs();
        var forgedId = "x\r\nFAKE";
        var oversizedId = new string('Z', 10_240);

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
                return Task.CompletedTask;
            }

            if (m.Envelope.MessageId == forgedId)
            {
                throw new MessageRejectedException("rejected-fixed");
            }

            throw new InvalidOperationException("faulted");
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: forgedId), "log-safe-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: oversizedId), "log-safe-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "log-safe-ep");
        await sentinelDone.Task.WaitAsync(SafetyTimeout);

        Assert.NotEmpty(logger.Entries);
        foreach (var (_, message) in logger.Entries)
        {
            Assert.DoesNotContain("\r", message, StringComparison.Ordinal);
            Assert.DoesNotContain("\n", message, StringComparison.Ordinal);
            Assert.DoesNotContain("FAKE", message, StringComparison.Ordinal);
            Assert.True(message.Length < 1024, $"Expected bounded log entry, got length {message.Length}.");
        }

        await transport.Stop();
    }

    [Fact]
    public async Task CreateConsumer_ConcurrencyAbove1024_ThrowsArgumentOutOfRange()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var contract = new MessageContractId("limit.high", 1);
        var ep = new EndpointDefinition("limit-high-ep", "default", [contract], null, 1025, null);
        await transport.Provisioner.Provision(ep);

        Assert.Throws<ArgumentOutOfRangeException>(() => transport.CreateConsumer(ep, (_, _) => Task.CompletedTask));

        await transport.Stop();
    }

    [Fact]
    public async Task Worker_LoggerThrowsDuringDeadLetter_DoesNotKillWorker()
    {
        await using var transport = new InMemoryTransport(new ThrowingTransportLogger());
        await transport.Start("default");

        var contract = new MessageContractId("log.throw", 1);
        var ep = new EndpointDefinition("log-throw-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var sentinelDone = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
                return Task.CompletedTask;
            }

            throw new InvalidOperationException("fault");
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "bad-1"), "log-throw-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "log-throw-ep");

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Single(transport.GetDeadLetters("log-throw-ep"));

        await transport.Stop();
    }

    [Fact]
    public async Task Stop_QueuedNotStarted_LogsDiscardedCountAtInformationWithoutPayload()
    {
        var logger = new CapturingTransportLogger();
        await using var transport = new InMemoryTransport(logger);
        await transport.Start("default");

        var contract = new MessageContractId("stop.log", 1);
        var ep = new EndpointDefinition("stop-log-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var entered = NewTcs();
        var release = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (m, _) =>
        {
            if (m.Envelope.MessageId == "m1")
            {
                entered.TrySetResult();
                await release.Task;
            }
        });
        await consumer.Start();

        const string secretBody = "SECRET-DISCARDED-PAYLOAD-XYZ";
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m1"), "stop-log-ep");
        await entered.Task.WaitAsync(SafetyTimeout);

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, Encoding.UTF8.GetBytes(secretBody), messageId: "m2"), "stop-log-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, Encoding.UTF8.GetBytes(secretBody), messageId: "m3"), "stop-log-ep");

        var stopTask = transport.Stop();
        release.TrySetResult();
        await stopTask.WaitAsync(SafetyTimeout);

        Assert.Contains(logger.Entries, e =>
            e.Level == LogLevel.Information
            && e.Message.Contains("stop-log-ep", StringComparison.Ordinal)
            && e.Message.Contains('2', StringComparison.Ordinal));
        Assert.All(logger.Entries, e => Assert.DoesNotContain(secretBody, e.Message, StringComparison.Ordinal));
    }

    [Fact]
    public async Task SimulatedCrash_RequeuesWithIncrementedDeliveryCount_NotDeadLettered()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var contract = new MessageContractId("crash.requeue", 1);
        var ep = new EndpointDefinition("crash-requeue-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var observedDeliveryCounts = new ConcurrentQueue<int>();
        var thirdAttemptDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            observedDeliveryCounts.Enqueue(m.DeliveryCount);
            if (m.DeliveryCount < 3)
            {
                throw new SimulatedCrashException();
            }

            thirdAttemptDone.TrySetResult();
            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "crash-msg"), "crash-requeue-ep");
        await thirdAttemptDone.Task.WaitAsync(SafetyTimeout);

        Assert.Equal([1, 2, 3], observedDeliveryCounts.ToArray());
        Assert.Empty(transport.GetDeadLetters("crash-requeue-ep"));

        await transport.Stop();
    }

    [Fact]
    public async Task SimulatedCrash_WrappedInInnerException_IsDeadLettered_NotRequeued()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var contract = new MessageContractId("crash.wrapped", 1);
        var ep = new EndpointDefinition("crash-wrapped-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var attempts = 0;
        var sentinelDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
                return Task.CompletedTask;
            }

            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("wrapped", new SimulatedCrashException());
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "wrapped-msg"), "crash-wrapped-ep");
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), "crash-wrapped-ep");
        await sentinelDone.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(1, Volatile.Read(ref attempts));
        var dl = Assert.Single(transport.GetDeadLetters("crash-wrapped-ep"));
        Assert.Equal("consumer-faulted", dl.Reason);
        Assert.Equal(typeof(InvalidOperationException).FullName, dl.ExceptionType);

        await transport.Stop();
    }

    [Fact]
    public async Task SimulatedCrash_FullBoundedQueueSingleWorker_DoesNotDeadlock()
    {
        await using var transport = new InMemoryTransport { QueueCapacity = 1 };
        await transport.Start("default");

        var contract = new MessageContractId("crash.full", 1);
        var ep = new EndpointDefinition("crash-full-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var m1Entered = NewTcs();
        var releaseM1 = NewTcs();
        var m1SecondDone = NewTcs();
        var m2Done = NewTcs();
        var m1Attempts = 0;
        var m1SecondDeliveryCount = 0;

        await using var consumer = transport.CreateConsumer(ep, async (m, _) =>
        {
            if (m.Envelope.MessageId == "m1")
            {
                var attempt = Interlocked.Increment(ref m1Attempts);
                if (attempt == 1)
                {
                    m1Entered.TrySetResult();
                    await releaseM1.Task;
                    throw new SimulatedCrashException();
                }

                Volatile.Write(ref m1SecondDeliveryCount, m.DeliveryCount);
                m1SecondDone.TrySetResult();
            }
            else if (m.Envelope.MessageId == "m2")
            {
                m2Done.TrySetResult();
            }
        });
        await consumer.Start();

        // Hold m1 in-flight on the single worker, then fill bounded queue (capacity=1) with m2.
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m1"), "crash-full-ep");
        await m1Entered.Task.WaitAsync(SafetyTimeout);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "m2"), "crash-full-ep");

        // Now let m1 throw SimulatedCrashException while channel is completely full -> must not deadlock.
        releaseM1.TrySetResult();

        await m1SecondDone.Task.WaitAsync(SafetyTimeout);
        await m2Done.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(2, Volatile.Read(ref m1SecondDeliveryCount));
        Assert.Empty(transport.GetDeadLetters("crash-full-ep"));

        await transport.Stop();
    }

    [Fact]
    public async Task ConsumerDispose_StuckWorkerExceedingTimeout_LogsWarningAndDoesNotHang()
    {
        var logger = new CapturingTransportLogger();
        var transport = new InMemoryTransport(logger)
        {
            WorkerDisposeTimeout = TimeSpan.FromMilliseconds(50),
        };
        await transport.Start("default");

        var contract = new MessageContractId("disp.timeout", 1);
        var ep = new EndpointDefinition("disp-timeout-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var entered = NewTcs();
        var unblocker = NewTcs();

        // Handler deliberately ignores CancellationToken to simulate a hung worker during DisposeAsync.
        var consumer = transport.CreateConsumer(ep, async (_, _) =>
        {
            entered.TrySetResult();
            await unblocker.Task;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "hung-1"), "disp-timeout-ep");
        await entered.Task.WaitAsync(SafetyTimeout);

        try
        {
            await transport.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);

            Assert.Contains(logger.Entries, e =>
                e.Level == LogLevel.Warning
                && e.Message.Contains("disp-timeout-ep", StringComparison.Ordinal));
        }
        finally
        {
            // Release background task so test process exits cleanly.
            unblocker.TrySetResult();
        }
    }

    private sealed class CapturingTransportLogger : ILogger<InMemoryTransport>
    {
        public ConcurrentQueue<(LogLevel Level, string Message)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue((logLevel, formatter(state, exception)));
        }
    }

    /// <summary>Captures the structured DiscardedCount of the "queued messages discarded during shutdown" event (1004) per endpoint.</summary>
    private sealed class DiscardCapturingLogger : ILogger<InMemoryTransport>
    {
        private const int QueuedMessagesDiscardedEventId = 1004;
        private readonly ConcurrentQueue<(string EndpointName, int Count)> _discards = new();

        public int GetDiscardedCount(string endpointName) =>
            _discards.Where(d => string.Equals(d.EndpointName, endpointName, StringComparison.Ordinal)).Sum(d => d.Count);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (eventId.Id != QueuedMessagesDiscardedEventId || state is not IReadOnlyList<KeyValuePair<string, object?>> values)
            {
                return;
            }

            string? endpoint = null;
            var count = 0;
            foreach (var kvp in values)
            {
                if (kvp.Key == "EndpointName")
                {
                    endpoint = kvp.Value as string;
                }
                else if (kvp.Key == "DiscardedCount" && kvp.Value is int c)
                {
                    count = c;
                }
            }

            if (endpoint is not null)
            {
                _discards.Enqueue((endpoint, count));
            }
        }
    }

    private sealed class ThrowingTransportLogger : ILogger<InMemoryTransport>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            throw new InvalidOperationException("logger-failed");
    }
}
