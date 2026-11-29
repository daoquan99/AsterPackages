using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;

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
}
