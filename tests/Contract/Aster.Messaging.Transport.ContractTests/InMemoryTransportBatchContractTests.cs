using System.Collections.Concurrent;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;

namespace Aster.Messaging.Transport.ContractTests;

public sealed class InMemoryTransportBatchContractTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static MessageEnvelope CreateEnvelope(
        string messageType = "batch.test",
        int schemaVersion = 1,
        byte[]? body = null,
        string? messageId = null,
        IReadOnlyDictionary<string, string>? headers = null) =>
        new(
            MessageId: messageId ?? Guid.NewGuid().ToString("N"),
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 3, 0, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"v\":1}"));

    [Fact]
    public async Task Publisher_ImplementsITransportBatchPublisher()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_MixedPublishAndSend_RoutesCorrectly_AndClonesBodies()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var c1 = new MessageContractId("batch.a", 1);
        var cUnbound = new MessageContractId("batch.unbound", 1);
        var ep1 = new EndpointDefinition("ep-1", "default", [c1], null, 1, null);
        var ep2 = new EndpointDefinition("ep-2", "default", [c1], null, 1, null);
        await transport.Provisioner.Provision(ep1);
        await transport.Provisioner.Provision(ep2);

        var ep1Messages = new ConcurrentQueue<TransportMessage>();
        var ep2Messages = new ConcurrentQueue<TransportMessage>();
        var ep1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ep2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer1 = transport.CreateConsumer(ep1, (m, _) =>
        {
            ep1Messages.Enqueue(m);
            if (m.Envelope.MessageId == "send-1")
            {
                ep1Done.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await using var consumer2 = transport.CreateConsumer(ep2, (m, _) =>
        {
            ep2Messages.Enqueue(m);
            if (m.Envelope.MessageId == "pub-1")
            {
                ep2Done.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer1.Start();
        await consumer2.Start();

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;
        var pubPayload = Encoding.UTF8.GetBytes("{\"kind\":\"pub\"}");
        var pubPayloadCopy = pubPayload.ToArray();

        var items = new TransportBatchItem[]
        {
            new(CreateEnvelope(c1.Name, c1.Version, pubPayload, messageId: "pub-1"), Destination: null),
            new(CreateEnvelope(cUnbound.Name, cUnbound.Version, messageId: "unrouted-pub"), Destination: null),
            new(CreateEnvelope(c1.Name, c1.Version, messageId: "unknown-send"), Destination: "missing-ep"),
            new(CreateEnvelope(c1.Name, c1.Version, messageId: "send-1", headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [AsterHeaders.ReplyTo] = "aster.reply.0123456789abcdef0123456789abcdef",
                ["x-custom"] = "val",
            }), Destination: "ep-1"),
        };

        var results = await batchPublisher.PublishBatch(items);

        // Mutate caller buffer immediately after PublishBatch returns.
        Array.Fill(pubPayload, (byte)'Z');

        Assert.Equal(4, results.Count);
        Assert.True(results[0].Result is { Confirmed: true, Routed: true });
        Assert.True(results[1].Result is { Confirmed: true, Routed: false });
        Assert.True(results[2].Result is { Confirmed: true, Routed: false });
        Assert.True(results[3].Result is { Confirmed: true, Routed: true });

        await ep1Done.Task.WaitAsync(SafetyTimeout);
        await ep2Done.Task.WaitAsync(SafetyTimeout);

        var ep1Arr = ep1Messages.ToArray();
        Assert.Equal(2, ep1Arr.Length);
        Assert.Equal("pub-1", ep1Arr[0].Envelope.MessageId);
        Assert.Equal(pubPayloadCopy, ep1Arr[0].Envelope.Body.ToArray());
        Assert.Empty(ep1Arr[0].Envelope.Headers);

        Assert.Equal("send-1", ep1Arr[1].Envelope.MessageId);
        Assert.Equal("aster.reply.0123456789abcdef0123456789abcdef", ep1Arr[1].ReplyTo);
        Assert.Equal("val", ep1Arr[1].Envelope.Headers["x-custom"]);
        Assert.False(ep1Arr[1].Envelope.Headers.ContainsKey(AsterHeaders.ReplyTo));

        var ep2Msg = Assert.Single(ep2Messages);
        Assert.Equal(pubPayloadCopy, ep2Msg.Envelope.Body.ToArray());
        Assert.False(ep1Arr[0].Envelope.Body.Span.Overlaps(ep2Msg.Envelope.Body.Span));

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_PerItemInvalidHeadersOrNullEnvelope_FailsOnlyInvalidIndexes()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var contract = new MessageContractId("batch.val", 1);
        var ep = new EndpointDefinition("val-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var delivered = new ConcurrentQueue<string>();
        var sentinelDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
            else
            {
                delivered.Enqueue(m.Envelope.MessageId);
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;
        var items = new TransportBatchItem[]
        {
            new(CreateEnvelope(contract.Name, contract.Version, messageId: "ok-0"), Destination: null),
            new(null!, Destination: null),
            new(CreateEnvelope(contract.Name, contract.Version, messageId: "bad-hdr-2", headers: new Dictionary<string, string>(StringComparer.Ordinal) { ["aster-x"] = "1" }), Destination: null),
            new(CreateEnvelope(contract.Name, contract.Version, messageId: "bad-tp-3", headers: new Dictionary<string, string>(StringComparer.Ordinal) { ["traceparent"] = "1" }), Destination: null),
            new(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), Destination: "val-ep"),
        };

        var results = await batchPublisher.PublishBatch(items);

        Assert.Equal(5, results.Count);
        Assert.True(results[0].Result is { Confirmed: true, Routed: true });
        Assert.IsType<ArgumentNullException>(results[1].Error);
        Assert.IsType<ArgumentException>(results[2].Error);
        Assert.IsType<ArgumentException>(results[3].Error);
        Assert.True(results[4].Result is { Confirmed: true, Routed: true });

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(["ok-0"], delivered.ToArray());

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_GuardClauses_AndPreCancelledToken()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;

        await Assert.ThrowsAsync<ArgumentNullException>(() => batchPublisher.PublishBatch(null!));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => batchPublisher.PublishBatch(Array.Empty<TransportBatchItem>()));

        var tooMany = Enumerable.Range(0, TransportBatch.MaxItems + 1)
            .Select(i => new TransportBatchItem(CreateEnvelope(messageId: $"m-{i}"), Destination: null))
            .ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => batchPublisher.PublishBatch(tooMany));

        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            batchPublisher.PublishBatch([new TransportBatchItem(CreateEnvelope(), Destination: null)], cts.Token));

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_Backpressure_And_StopDrain_UnblocksWithoutDeadLetter()
    {
        await using var transport = new InMemoryTransport { QueueCapacity = 1 };
        await transport.Start("default");

        var contract = new MessageContractId("batch.bp", 1);
        var ep = new EndpointDefinition("bp-batch-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var processed = new ConcurrentQueue<string>();

        await using var consumer = transport.CreateConsumer(ep, async (m, _) =>
        {
            processed.Enqueue(m.Envelope.MessageId);
            if (m.Envelope.MessageId == "b-0")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task;
            }
        });
        await consumer.Start();

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;

        // Hold b-0 in-flight so channel capacity=1 fills on b-1 and blocks on b-2.
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "b-0"), "bp-batch-ep");
        await firstEntered.Task.WaitAsync(SafetyTimeout);

        var blockedBatch = batchPublisher.PublishBatch(
        [
            new TransportBatchItem(CreateEnvelope(contract.Name, contract.Version, messageId: "b-1"), "bp-batch-ep"),
            new TransportBatchItem(CreateEnvelope(contract.Name, contract.Version, messageId: "b-2"), "bp-batch-ep"),
        ]);

        // Give the synchronous TryWrite for b-1 a moment to park on b-2.
        Assert.False(blockedBatch.IsCompleted);

        var stopTask = transport.Stop();
        var batchResults = await blockedBatch.WaitAsync(SafetyTimeout);
        Assert.Equal(2, batchResults.Count);
        Assert.All(batchResults, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        releaseFirst.TrySetResult();
        await stopTask.WaitAsync(SafetyTimeout);

        Assert.Equal(["b-0"], processed.ToArray());
        Assert.Empty(transport.GetDeadLetters("bp-batch-ep"));
    }

    [Fact]
    public async Task PublishBatch_Limit1PreservesFifo_And_ReplyOnlyHeadersProduceEmptyHeaders()
    {
        await using var transport = new InMemoryTransport();
        await transport.Start("default");

        var contract = new MessageContractId("batch.fifo", 1);
        var ep = new EndpointDefinition("fifo-batch-ep", "default", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        const int count = 50;
        var receivedIds = new List<string>(count);
        var replyTos = new List<string?>();
        var headerCounts = new List<int>();
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            receivedIds.Add(m.Envelope.MessageId);
            replyTos.Add(m.ReplyTo);
            headerCounts.Add(m.Envelope.Headers.Count);
            if (receivedIds.Count == count)
            {
                done.TrySetResult();
            }

            return Task.CompletedTask;
        });

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;
        var items = Enumerable.Range(0, count)
            .Select(i => new TransportBatchItem(
                CreateEnvelope(
                    contract.Name,
                    contract.Version,
                    messageId: $"seq-{i:D3}",
                    headers: i == 0
                        ? new Dictionary<string, string>(StringComparer.Ordinal) { [AsterHeaders.ReplyTo] = "aster.reply.0123456789abcdef0123456789abcdef" }
                        : null),
                Destination: null))
            .ToArray();

        var results = await batchPublisher.PublishBatch(items);
        Assert.Equal(count, results.Count);
        Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await consumer.Start();
        await done.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(Enumerable.Range(0, count).Select(i => $"seq-{i:D3}").ToArray(), receivedIds);
        Assert.Equal("aster.reply.0123456789abcdef0123456789abcdef", replyTos[0]);
        Assert.All(headerCounts, c => Assert.Equal(0, c));

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_NotStartedWithInvalidHeaders_StillFailsWithInvalidOperationException()
    {
        await using var transport = new InMemoryTransport();
        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;

        var items = new TransportBatchItem[]
        {
            new(CreateEnvelope(headers: new Dictionary<string, string>(StringComparer.Ordinal) { ["aster-reserved"] = "1" }), Destination: null),
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => batchPublisher.PublishBatch(items));
    }
}
