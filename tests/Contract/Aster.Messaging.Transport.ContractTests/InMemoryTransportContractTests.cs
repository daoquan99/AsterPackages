using System.Collections.Concurrent;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.ContractTests;

public sealed class InMemoryTransportContractTests : TransportContractTests
{
    protected override IMessageTransport CreateTransport(int? queueCapacity = null)
    {
        var transport = new InMemoryTransport();
        if (queueCapacity.HasValue)
        {
            transport.QueueCapacity = queueCapacity.Value;
        }

        return transport;
    }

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
