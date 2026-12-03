using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Security.Authentication;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqTransportTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan BlockedHandlerTimeout = TimeSpan.FromSeconds(45);

    private readonly RabbitMqContainerFixture _fixture;

    public RabbitMqTransportTests(RabbitMqContainerFixture fixture)
    {
        _fixture = fixture;
    }

    private static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static TaskCompletionSource<T> NewTcs<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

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
        DateTimeOffset? createdAtUtc = null,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        return new MessageEnvelope(
            MessageId: messageId ?? Guid.NewGuid().ToString("N"),
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: "application/json",
            CreatedAtUtc: createdAtUtc ?? new DateTimeOffset(2026, 11, 29, 12, 34, 56, 789, TimeSpan.Zero),
            CorrelationId: correlationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"v\":1}"));
    }

    private static string? ReadAmqpHeaderString(IDictionary<string, object?>? headers, string key)
    {
        if (headers is null || !headers.TryGetValue(key, out var raw) || raw is null)
        {
            return null;
        }

        return raw switch
        {
            string s => s,
            byte[] b => Encoding.UTF8.GetString(b),
            ReadOnlyMemory<byte> m => Encoding.UTF8.GetString(m.Span),
            _ => raw.ToString(),
        };
    }

    // --- Confirm / Route ---

    [Fact]
    public async Task Publish_PublisherConfirm_Confirmed()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.confirm"), 1);
        var ep = new EndpointDefinition(UniqueName("ep"), "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var received = NewTcs<TransportMessage>();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m);
            return Task.CompletedTask;
        });
        await consumer.Start();

        var result = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version));
        Assert.True(result.Confirmed);
        Assert.True(result.Routed);

        var delivered = await received.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(contract.Name, delivered.Envelope.MessageType);

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_NoQueueBound_ConfirmedAndCompletes()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.nobody"), 1);
        var result = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version));

        Assert.True(result.Confirmed);
        Assert.True(result.Routed);

        await transport.Stop();
    }

    [Fact]
    public async Task Send_UnknownQueue_PositiveConfirm_ButReturnedUnroutable()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        // Broker confirms basic.publish even when basic.return fires; mandatory=true must detect basic.return => Routed=false.
        var result = await transport.Publisher.Send(CreateEnvelope(), UniqueName("missing-queue"));
        Assert.False(result.Routed);

        await transport.Stop();

        // Also verify through Aster.Messaging runtime that UnroutableMessageException is thrown.
        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t => t.ConnectionString(uri));
            m.AddMessageContract<SampleOrderCreated>();
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        try
        {
            var sendProvider = provider.GetRequiredService<ISendEndpointProvider>();
            var sendEp = await sendProvider.GetSendEndpoint(new EndpointAddress(UniqueName("missing-runtime-queue")));
            await Assert.ThrowsAsync<UnroutableMessageException>(() => sendEp.Send(new SampleOrderCreated("ord-1")));
        }
        finally
        {
            foreach (var h in hosted)
            {
                await h.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task Send_ExistingQueue_Routed()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("cmd.direct"), 1);
        var epName = UniqueName("direct-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var received = NewTcs<string>();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();

        var sent = CreateEnvelope(contract.Name, contract.Version, messageId: "send-ok-1");
        var result = await transport.Publisher.Send(sent, epName);

        Assert.True(result.Confirmed);
        Assert.True(result.Routed);
        Assert.Equal("send-ok-1", await received.Task.WaitAsync(SafetyTimeout));

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_ConfirmsDisabled_ThrowsMessagingException()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();

        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(uri);
                t.PublisherConfirms = false;
            });
            m.AddMessageContract<SampleOrderCreated>();
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        try
        {
            var publisher = provider.GetRequiredService<IPublishEndpoint>();
            await Assert.ThrowsAsync<MessagingException>(() => publisher.Publish(new SampleOrderCreated("ord-unconfirmed")));
        }
        finally
        {
            foreach (var h in hosted)
            {
                await h.StopAsync(CancellationToken.None);
            }
        }

        // Also check transport capability directly.
        await using var direct = new RabbitMqTransport().ConnectionString(uri);
        direct.PublisherConfirms = false;
        Assert.False(direct.Capabilities.PublisherConfirms);
        await direct.Start("rmq");
        var res = await direct.Publisher.Publish(CreateEnvelope(UniqueName("evt.noconf"), 1));
        Assert.False(res.Confirmed);
        await direct.Stop();
    }

    // --- Envelope ---

    [Fact]
    public async Task Envelope_RoundTrip_AllMetadataAndHeaders()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.meta"), 3);
        var epName = UniqueName("meta-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var received = NewTcs<MessageEnvelope>();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m.Envelope);
            return Task.CompletedTask;
        });
        await consumer.Start();

        var createdAt = new DateTimeOffset(2026, 11, 29, 15, 42, 11, 654, TimeSpan.Zero);
        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["custom-region"] = "ap-southeast-1",
            ["custom-unicode"] = "xin-chào-🚀",
            ["tracestate"] = "vendor=val1",
        };
        var body = Encoding.UTF8.GetBytes("{\"amount\":99.5}");
        var sent = CreateEnvelope(
            messageType: contract.Name,
            schemaVersion: contract.Version,
            body: body,
            messageId: "msg-roundtrip-1",
            correlationId: "corr-roundtrip-1",
            causationId: "cause-roundtrip-1",
            traceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            tenantId: "tenant-42",
            partitionKey: "pk-7",
            createdAtUtc: createdAt,
            headers: headers);

        var pubRes = await transport.Publisher.Publish(sent);
        Assert.True(pubRes.Confirmed);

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
        Assert.Equal(body, delivered.Body.ToArray());
        Assert.Equal("ap-southeast-1", delivered.Headers["custom-region"]);
        Assert.Equal("xin-chào-🚀", delivered.Headers["custom-unicode"]);
        Assert.Equal("vendor=val1", delivered.Headers["tracestate"]);
        Assert.DoesNotContain(delivered.Headers.Keys, k => k.StartsWith("aster-", StringComparison.OrdinalIgnoreCase));

        await transport.Stop();
    }

    [Fact]
    public async Task Consume_BrokerXHeaders_Ignored()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.xheaders"), 1);
        var epName = UniqueName("xheaders-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var received = NewTcs<TransportMessage>();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m);
            return Task.CompletedTask;
        });
        await consumer.Start();

        // Publish raw AMQP message containing broker-like x-* headers (including non-string x-death / x-delivery-count)
        // and an unknown aster-* header, plus one valid user header.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();

        var props = new BasicProperties
        {
            MessageId = "raw-x-1",
            Type = contract.Name,
            ContentType = "application/json",
            DeliveryMode = DeliveryModes.Persistent,
            Headers = new Dictionary<string, object?>
            {
                ["aster-schema-version"] = "1",
                ["aster-created-at"] = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                ["aster-future-unknown"] = "should-be-ignored",
                ["x-delivery-count"] = 3L,
                ["x-death"] = new List<object> { new Dictionary<string, object> { ["reason"] = "rejected" } },
                ["x-first-death-queue"] = "some-queue",
                ["x-custom-broker-int"] = 12345,
                ["user-header"] = "kept",
            },
        };

        await ch.BasicPublishAsync(string.Empty, epName, mandatory: true, props, Encoding.UTF8.GetBytes("{}"));

        var delivered = await received.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(4, delivered.DeliveryCount);
        Assert.Single(delivered.Envelope.Headers);
        Assert.Equal("kept", delivered.Envelope.Headers["user-header"]);
        Assert.DoesNotContain(delivered.Envelope.Headers.Keys, k => k.StartsWith("x-", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(delivered.Envelope.Headers.Keys, k => k.StartsWith("aster-", StringComparison.OrdinalIgnoreCase));

        await transport.Stop();
    }

    [Fact]
    public async Task Consume_NonStringUserHeader_Rejected()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.badhdr"), 1);
        var epName = UniqueName("badhdr-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var handlerCalls = 0;
        var sentinelDone = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
            else
            {
                Interlocked.Increment(ref handlerCalls);
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();

        var badProps = new BasicProperties
        {
            MessageId = "bad-hdr-msg",
            Type = contract.Name,
            ContentType = "application/json",
            DeliveryMode = DeliveryModes.Persistent,
            Headers = new Dictionary<string, object?>
            {
                ["aster-schema-version"] = "1",
                ["aster-created-at"] = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                ["user-non-string"] = 42,
            },
        };

        await ch.BasicPublishAsync(string.Empty, epName, mandatory: true, badProps, Encoding.UTF8.GetBytes("{}"));
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(0, Volatile.Read(ref handlerCalls));

        // Verify the rejected message landed in the DLQ with reason="rejected".
        var dlqGet = await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true);
        Assert.NotNull(dlqGet);
        Assert.Equal("bad-hdr-msg", dlqGet.BasicProperties.MessageId);
        Assert.Equal("rejected", ReadAmqpHeaderString(dlqGet.BasicProperties.Headers, "aster-dead-letter-reason"));
        Assert.Equal(typeof(MessageRejectedException).FullName, ReadAmqpHeaderString(dlqGet.BasicProperties.Headers, "aster-exception-type"));
        Assert.Equal(epName, ReadAmqpHeaderString(dlqGet.BasicProperties.Headers, "aster-original-endpoint"));

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_ReservedHeaderPrefix_Throws()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var reservedCases = new[] { "aster-schema-version", "ASTER-Custom", "traceparent", "TraceParent" };
        foreach (var badKey in reservedCases)
        {
            var env = CreateEnvelope(headers: new Dictionary<string, string>(StringComparer.Ordinal) { [badKey] = "v" });
            await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(env));
            await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(env, UniqueName("ep")));
        }

        await transport.Stop();
    }

    // --- Topology ---

    [Fact]
    public async Task Provision_Idempotent_NoDuplicateBindings()
    {
        var (uri, vhost) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var c1 = new MessageContractId(UniqueName("idem.a"), 1);
        var c2 = new MessageContractId(UniqueName("idem.b"), 2);
        var epName = UniqueName("idem-ep");

        await transport.Provisioner.Provision(new EndpointDefinition(epName, "rmq", [c1, c2], null, 1, true));
        await transport.Provisioner.Provision(new EndpointDefinition(epName, "rmq", [c2, c1], null, 1, true));

        using var bindingsJson = await _fixture.GetQueueBindingsAsync(vhost, epName);
        var exchanges = bindingsJson.RootElement.EnumerateArray()
            .Select(e => e.GetProperty("source").GetString() ?? string.Empty)
            .Where(s => !string.IsNullOrEmpty(s))
            .ToArray();

        Assert.Equal(2, exchanges.Length);
        Assert.Contains($"aster.{c1.Name}.v{c1.Version}", exchanges);
        Assert.Contains($"aster.{c2.Name}.v{c2.Version}", exchanges);

        await transport.Stop();
    }

    [Fact]
    public async Task Topology_QuorumQueueWithDlxArgs()
    {
        var (uri, vhost) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.topo"), 1);
        var epName = UniqueName("topo-ep");
        await transport.Provisioner.Provision(new EndpointDefinition(epName, "rmq", [contract], null, 1, null));

        using var queueInfo = await _fixture.GetQueueInfoAsync(vhost, epName);
        var root = queueInfo.RootElement;
        Assert.Equal("quorum", root.GetProperty("type").GetString());
        Assert.True(root.GetProperty("durable").GetBoolean());

        var args = root.GetProperty("arguments");
        Assert.Equal("quorum", args.GetProperty("x-queue-type").GetString());
        Assert.Equal("aster.dead-letter", args.GetProperty("x-dead-letter-exchange").GetString());
        Assert.Equal(epName, args.GetProperty("x-dead-letter-routing-key").GetString());
        Assert.Equal("at-least-once", args.GetProperty("x-dead-letter-strategy").GetString());
        Assert.Equal("reject-publish", args.GetProperty("x-overflow").GetString());

        // Verify DLQ exists, is durable, and is bound to aster.dead-letter with routing key = epName.
        using var dlqInfo = await _fixture.GetQueueInfoAsync(vhost, $"{epName}.dead-letter");
        Assert.True(dlqInfo.RootElement.GetProperty("durable").GetBoolean());

        using var dlqBindings = await _fixture.GetQueueBindingsAsync(vhost, $"{epName}.dead-letter");
        var hasDlxBinding = dlqBindings.RootElement.EnumerateArray().Any(b =>
            b.GetProperty("source").GetString() == "aster.dead-letter"
            && b.GetProperty("routing_key").GetString() == epName);
        Assert.True(hasDlxBinding);

        await transport.Stop();
    }

    [Fact]
    public async Task Provision_SameNameDifferentContracts_Throws()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var epName = UniqueName("diff-ep");
        await transport.Provisioner.Provision(new EndpointDefinition(epName, "rmq", [new MessageContractId("c.a", 1)], null, 1, true));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition(epName, "rmq", [new MessageContractId("c.a", 2)], null, 1, true)));

        await transport.Stop();
    }

    [Fact]
    public async Task Provision_ExistingQueueDifferentArgs_ThrowsConfigurationException()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var epName = UniqueName("precond-ep");

        // Pre-declare a classic durable queue with incompatible args so quorum declare triggers 406 PRECONDITION_FAILED.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.QueueDeclareAsync(epName, durable: true, exclusive: false, autoDelete: false, arguments: null);
        }

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var ep = new EndpointDefinition(epName, "rmq", [new MessageContractId(UniqueName("evt.p"), 1)], null, 1, true);
        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Provisioner.Provision(ep));
        Assert.Contains("406", ex.Message, StringComparison.Ordinal);

        await transport.Stop();
    }

    [Fact]
    public async Task Endpoint_DurableFalse_ThrowsUnsupportedCapability()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var ep = new EndpointDefinition(UniqueName("nondurable-ep"), "rmq", [new MessageContractId("evt.nd", 1)], null, 1, Durable: false);
        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => transport.Provisioner.Provision(ep));

        await transport.Stop();
    }

    [Fact]
    public async Task Names_Over255Bytes_OrAmqPrefix_Throw()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var longName = new string('a', 256);
        var validContract = new MessageContractId("evt.ok", 1);

        // Queue name > 255 bytes (and > 243 bytes because of ".dead-letter" suffix).
        await Assert.ThrowsAsync<ArgumentException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition(longName, "rmq", [validContract], null, 1, true)));

        // Queue name starting with amq.
        await Assert.ThrowsAsync<ArgumentException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition("amq.reserved", "rmq", [validContract], null, 1, true)));

        // Contract exchange > 255 bytes.
        var longContract = new MessageContractId(new string('b', 250), 1);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition(UniqueName("ep"), "rmq", [longContract], null, 1, true)));

        // Send destination > 255 bytes or amq. prefix.
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(CreateEnvelope(), longName));
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(CreateEnvelope(), "amq.direct"));

        // MessageId / CorrelationId / MessageType > 255 bytes.
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(CreateEnvelope(messageId: longName)));
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(CreateEnvelope(correlationId: longName)));
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(CreateEnvelope(messageType: longName)));

        await transport.Stop();
    }

    // --- Ack / DLQ ---

    [Fact]
    public async Task Consume_HandlerThrows_DeadLetterWithReasonHeaders_AckedOnce_NoHotLoop()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.dlq"), 1);
        var epName = UniqueName("dlq-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var attempts = 0;
        var sentinelDone = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "fault-1")
            {
                Interlocked.Increment(ref attempts);
                throw new InvalidOperationException("SECRET_EXCEPTION_DETAIL_DO_NOT_LEAK");
            }

            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "fault-1"), epName);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref attempts));

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();

        var dlq = await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true);
        Assert.NotNull(dlq);
        Assert.Equal("fault-1", dlq.BasicProperties.MessageId);
        Assert.Equal("consumer-faulted", ReadAmqpHeaderString(dlq.BasicProperties.Headers, "aster-dead-letter-reason"));
        Assert.Equal(typeof(InvalidOperationException).FullName, ReadAmqpHeaderString(dlq.BasicProperties.Headers, "aster-exception-type"));
        Assert.Equal(epName, ReadAmqpHeaderString(dlq.BasicProperties.Headers, "aster-original-endpoint"));

        foreach (var kvp in dlq.BasicProperties.Headers ?? new Dictionary<string, object?>())
        {
            var val = ReadAmqpHeaderString(dlq.BasicProperties.Headers, kvp.Key) ?? string.Empty;
            Assert.DoesNotContain("SECRET_EXCEPTION_DETAIL_DO_NOT_LEAK", val, StringComparison.Ordinal);
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Consume_DeadLetterRepublishFails_RejectToBrokerDlx_NoHotLoop()
    {
        // Part 1: DLQ queue deleted -> republish returns unroutable -> BasicReject(requeue: false) -> no hot-loop.
        var (uri1, vhost1) = await _fixture.CreateIsolatedVhostAsync();
        await using (var transport = new RabbitMqTransport().ConnectionString(uri1))
        {
            await transport.Start("rmq");

            var contract = new MessageContractId(UniqueName("evt.dlqfail1"), 1);
            var epName = UniqueName("dlqfail1-ep");
            var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
            await transport.Provisioner.Provision(ep);

            // Delete the DLQ so mandatory republish to aster.dead-letter fails.
            var factory = new ConnectionFactory { Uri = new Uri(uri1) };
            await using (var conn = await factory.CreateConnectionAsync())
            await using (var ch = await conn.CreateChannelAsync())
            {
                await ch.QueueDeleteAsync($"{epName}.dead-letter");
            }

            var failAttempts = 0;
            var sentinelDone = NewTcs();
            await using var consumer = transport.CreateConsumer(ep, (m, _) =>
            {
                if (m.Envelope.MessageId == "fail-nodlq")
                {
                    Interlocked.Increment(ref failAttempts);
                    throw new InvalidOperationException("boom");
                }

                if (m.Envelope.MessageId == "sentinel")
                {
                    sentinelDone.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer.Start();

            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "fail-nodlq"), epName);
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);

            await sentinelDone.Task.WaitAsync(SafetyTimeout);
            Assert.Equal(1, Volatile.Read(ref failAttempts));

            // Verify broker at-least-once quorum DLX retained the rejected message while DLQ was missing (messages_dlx == 1).
            using (var info = await _fixture.WaitForQueueInfoAsync(
                vhost1,
                epName,
                root => root.TryGetProperty("messages_dlx", out var d) && d.GetInt32() == 1,
                SafetyTimeout))
            {
                Assert.Equal(1, info.RootElement.GetProperty("messages_dlx").GetInt32());
            }

            // Recreate the DLQ and binding; RabbitMQ quorum queue at-least-once DLX delivers the retained message to the DLQ.
            var dlqRedelivered = NewTcs<IReadOnlyBasicProperties>();
            await using (var conn = await factory.CreateConnectionAsync())
            await using (var ch = await conn.CreateChannelAsync())
            {
                var dlqName = $"{epName}.dead-letter";
                await ch.QueueDeclareAsync(
                    dlqName,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum" });
                await ch.QueueBindAsync(dlqName, "aster.dead-letter", epName);

                var dlqConsumer = new global::RabbitMQ.Client.Events.AsyncEventingBasicConsumer(ch);
                dlqConsumer.ReceivedAsync += async (_, ea) =>
                {
                    if (ea.BasicProperties.MessageId == "fail-nodlq")
                    {
                        dlqRedelivered.TrySetResult(ea.BasicProperties);
                    }

                    await ch.BasicAckAsync(ea.DeliveryTag, false);
                };
                await ch.BasicConsumeAsync(dlqName, autoAck: false, dlqConsumer);

                var dlqProps = await dlqRedelivered.Task.WaitAsync(SafetyTimeout);
                Assert.Equal("fail-nodlq", dlqProps.MessageId);
                Assert.NotNull(dlqProps.Headers);
                Assert.True(dlqProps.Headers.ContainsKey("x-death"));
            }

            await transport.Stop();
        }

        // Part 2: BeforeDeadLetterPublish hook fails while DLQ still exists -> BasicReject(requeue: false) -> broker DLX routes to DLQ with x-death.
        var (uri2, _) = await _fixture.CreateIsolatedVhostAsync();
        await using (var transport = new RabbitMqTransport().ConnectionString(uri2))
        {
            transport.TestHooks = new RabbitMqTestHooks
            {
                BeforeDeadLetterPublish = () => throw new IOException("simulated dlq publish failure"),
            };
            await transport.Start("rmq");

            var contract = new MessageContractId(UniqueName("evt.dlqfail2"), 1);
            var epName = UniqueName("dlqfail2-ep");
            var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
            await transport.Provisioner.Provision(ep);

            var failAttempts = 0;
            var sentinelDone = NewTcs();
            await using var consumer = transport.CreateConsumer(ep, (m, _) =>
            {
                if (m.Envelope.MessageId == "fail-hook")
                {
                    Interlocked.Increment(ref failAttempts);
                    throw new InvalidOperationException("boom");
                }

                if (m.Envelope.MessageId == "sentinel")
                {
                    sentinelDone.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer.Start();

            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "fail-hook"), epName);
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);

            await sentinelDone.Task.WaitAsync(SafetyTimeout);
            Assert.Equal(1, Volatile.Read(ref failAttempts));

            // Consume from DLQ using a consumer (event-driven, no Task.Delay oracle) to confirm broker DLX routed it with x-death.
            var dlqReceived = NewTcs<IReadOnlyBasicProperties>();
            var factory = new ConnectionFactory { Uri = new Uri(uri2) };
            await using var conn = await factory.CreateConnectionAsync();
            await using var ch = await conn.CreateChannelAsync();
            var rawConsumer = new global::RabbitMQ.Client.Events.AsyncEventingBasicConsumer(ch);
            rawConsumer.ReceivedAsync += async (_, ea) =>
            {
                dlqReceived.TrySetResult(ea.BasicProperties);
                await ch.BasicAckAsync(ea.DeliveryTag, false);
            };
            await ch.BasicConsumeAsync($"{epName}.dead-letter", autoAck: false, rawConsumer);

            var dlqProps = await dlqReceived.Task.WaitAsync(SafetyTimeout);
            Assert.Equal("fail-hook", dlqProps.MessageId);
            Assert.NotNull(dlqProps.Headers);
            Assert.True(dlqProps.Headers.ContainsKey("x-death"));

            await transport.Stop();
        }
    }

    [Fact]
    public async Task Stop_InFlight_Abandoned_Redelivered()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var contract = new MessageContractId(UniqueName("evt.abandon"), 1);
        var epName = UniqueName("abandon-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);

        await using (var transport1 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport1.Start("rmq");
            await transport1.Provisioner.Provision(ep);

            var entered = NewTcs();
            var cancelled = NewTcs();
            var neverDone = NewTcs();

            await using var consumer1 = transport1.CreateConsumer(ep, async (_, ct) =>
            {
                entered.TrySetResult();
                try
                {
                    await neverDone.Task.WaitAsync(ct);
                }
                catch (OperationCanceledException)
                {
                    cancelled.TrySetResult();
                    throw;
                }
            });
            await consumer1.Start();

            await transport1.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "abandon-1"), epName);
            await entered.Task.WaitAsync(SafetyTimeout);

            using var stopCts = new CancellationTokenSource();
            var stopTask = transport1.Stop(stopCts.Token);
            stopCts.Cancel();

            await cancelled.Task.WaitAsync(SafetyTimeout);
            await stopTask.WaitAsync(SafetyTimeout);
        }

        // Start a second transport/consumer on the same queue and verify the abandoned message is redelivered.
        await using (var transport2 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport2.Start("rmq");
            await transport2.Provisioner.Provision(ep);

            var redelivered = NewTcs<TransportMessage>();
            await using var consumer2 = transport2.CreateConsumer(ep, (m, _) =>
            {
                redelivered.TrySetResult(m);
                return Task.CompletedTask;
            });
            await consumer2.Start();

            var msg = await redelivered.Task.WaitAsync(SafetyTimeout);
            Assert.Equal("abandon-1", msg.Envelope.MessageId);
            Assert.True(msg.DeliveryCount >= 2, $"Expected DeliveryCount >= 2 after abandon, got {msg.DeliveryCount}.");

            await transport2.Stop();
        }
    }

    [Fact]
    public async Task DeliveryCount_FromXDeliveryCount()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.dc"), 1);
        var epName = UniqueName("dc-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var observed = new ConcurrentQueue<int>();
        var thirdDelivered = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            observed.Enqueue(m.DeliveryCount);
            if (observed.Count < 3)
            {
                throw new SimulatedCrashException();
            }

            thirdDelivered.TrySetResult();
            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "dc-msg"), epName);
        await thirdDelivered.Task.WaitAsync(SafetyTimeout);

        Assert.Equal([1, 2, 3], observed.ToArray());

        await transport.Stop();
    }

    [Fact]
    public async Task Consume_CrashBeforeAck_Redelivered()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var crashOnce = 0;

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.TestHooks = new RabbitMqTestHooks
        {
            AfterHandlerBeforeAck = _ =>
            {
                if (Interlocked.Increment(ref crashOnce) == 1)
                {
                    throw new SimulatedCrashException();
                }

                return Task.CompletedTask;
            },
        };
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.crash"), 1);
        var epName = UniqueName("crash-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var counts = new ConcurrentQueue<int>();
        var secondHandled = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            counts.Enqueue(m.DeliveryCount);
            if (counts.Count == 2)
            {
                secondHandled.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "crash-1"), epName);
        await secondHandled.Task.WaitAsync(SafetyTimeout);

        Assert.Equal([1, 2], counts.ToArray());

        // Ensure nothing was dead-lettered.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        var dlq = await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true);
        Assert.Null(dlq);

        await transport.Stop();
    }

    // --- Prefetch / Concurrency ---

    [Fact]
    public async Task Consume_PrefetchLimitsUnacked()
    {
        const int prefetch = 2;
        const int total = 8;

        var (uri, vhost) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.prefetch"), 1);
        var epName = UniqueName("prefetch-ep");
        // Set concurrency higher than prefetch so prefetch is the binding limit.
        var ep = new EndpointDefinition(epName, "rmq", [contract], PrefetchCount: prefetch, ConcurrentMessageLimit: 4, Durable: true);
        await transport.Provisioner.Provision(ep);

        var inFlight = 0;
        var maxObserved = 0;
        var completed = 0;
        var reachedPrefetch = NewTcs();
        var releaseGate = NewTcs();
        var allDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (_, _) =>
        {
            var cur = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, cur);
            if (cur == prefetch)
            {
                reachedPrefetch.TrySetResult();
            }

            await releaseGate.Task;

            Interlocked.Decrement(ref inFlight);
            if (Interlocked.Increment(ref completed) == total)
            {
                allDone.TrySetResult();
            }
        });

        // Pre-populate queue so all messages are immediately available when consumer starts.
        for (var i = 0; i < total; i++)
        {
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: $"pf-{i}"), epName);
        }

        await consumer.Start();
        await reachedPrefetch.Task.WaitAsync(SafetyTimeout);

        // Verify via RabbitMQ Management API that broker messages_unacknowledged equals prefetch (2).
        using (var info = await _fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() > 0,
            SafetyTimeout))
        {
            var unacked = info.RootElement.GetProperty("messages_unacknowledged").GetInt32();
            Assert.Equal(prefetch, unacked);
        }

        Assert.Equal(prefetch, Volatile.Read(ref inFlight));
        Assert.Equal(prefetch, Volatile.Read(ref maxObserved));

        releaseGate.TrySetResult();
        await allDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(prefetch, Volatile.Read(ref maxObserved));

        await transport.Stop();
    }

    [Fact]
    public async Task Consume_ConcurrencyN_ReachesAndNeverExceedsN()
    {
        const int limit = 3;
        const int total = 12;

        var (uri, vhost) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.conc"), 1);
        var epName = UniqueName("conc-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], PrefetchCount: 16, ConcurrentMessageLimit: limit, Durable: true);
        await transport.Provisioner.Provision(ep);

        var inFlight = 0;
        var maxObserved = 0;
        var completed = 0;
        var reachedLimit = NewTcs();
        var releaseGate = NewTcs();
        var allDone = NewTcs();

        await using var consumer = transport.CreateConsumer(ep, async (_, _) =>
        {
            var cur = Interlocked.Increment(ref inFlight);
            UpdateMax(ref maxObserved, cur);
            if (cur == limit)
            {
                reachedLimit.TrySetResult();
            }

            await releaseGate.Task;

            Interlocked.Decrement(ref inFlight);
            if (Interlocked.Increment(ref completed) == total)
            {
                allDone.TrySetResult();
            }
        });

        // Publish all 12 messages BEFORE starting consumer so all 12 are immediately queued and pushed to the consumer channel.
        for (var i = 0; i < total; i++)
        {
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: $"c-{i}"), epName);
        }

        await consumer.Start();
        await reachedLimit.Task.WaitAsync(SafetyTimeout);

        // Wait until broker Management API reports messages_unacknowledged >= limit (with prefetch=16, broker pushes all 12 unacked)
        // while client-side handler concurrency stays strictly capped at limit (3).
        using (var info = await _fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() >= limit,
            SafetyTimeout))
        {
            var unacked = info.RootElement.GetProperty("messages_unacknowledged").GetInt32();
            Assert.True(unacked >= limit && unacked <= total, $"Expected broker unacked in [{limit}..{total}], got {unacked}.");
        }

        Assert.Equal(limit, Volatile.Read(ref inFlight));
        Assert.Equal(limit, Volatile.Read(ref maxObserved));

        releaseGate.TrySetResult();
        await allDone.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(limit, Volatile.Read(ref maxObserved));

        await transport.Stop();
    }

    // --- Channel Guard / Pool ---

    [Fact]
    public async Task Publish_Parallel500_AllConfirmed_ChannelNeverShared()
    {
        const int total = 500;
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.par500"), 1);
        var epName = UniqueName("par500-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 4, true);
        await transport.Provisioner.Provision(ep);

        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: $"p-{i}")))
            .ToArray();

        var results = await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(60));
        Assert.All(results, r =>
        {
            Assert.True(r.Confirmed);
            Assert.True(r.Routed);
        });
        Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_PublisherChannelCount4_AllConfirmed()
    {
        const int total = 200;
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 4;
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.pool4"), 1);
        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: $"p4-{i}")))
            .ToArray();

        var results = await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(60));
        Assert.All(results, r => Assert.True(r.Confirmed));
        Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);
        Assert.True(transport.UsedPublisherChannelCount > 1, $"Expected >1 publisher channels used from pool of 4, got {transport.UsedPublisherChannelCount}.");

        await transport.Stop();
    }

    // --- Non-disruptive Recovery (queue / exchange deleted) ---

    [Fact]
    public async Task Recovery_QueueDeletedWhileConsuming_ConsumerRecreated()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();
        await using var transport = new RabbitMqTransport(logger).ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.qdel"), 1);
        var epName = UniqueName("qdel-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var firstReceived = NewTcs();
        var afterDeleteReceived = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "before-delete")
            {
                firstReceived.TrySetResult();
            }
            else if (m.Envelope.MessageId == "after-delete")
            {
                afterDeleteReceived.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "before-delete"));
        await firstReceived.Task.WaitAsync(SafetyTimeout);

        // Delete the queue on the broker while the consumer is active (triggers server basic.cancel).
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.QueueDeleteAsync(epName);
        }

        // Wait event-driven via TCS until consumer recovery logs completion (queue re-declared + consumer re-attached).
        await logger.WaitForEntryAsync(
            e => e.Message.Contains("Consumer recovered", StringComparison.Ordinal)
                && e.Message.Contains(epName, StringComparison.Ordinal),
            TimeSpan.FromSeconds(30));

        var sendRes = await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "after-delete"), epName);
        Assert.True(sendRes.Confirmed);
        Assert.True(sendRes.Routed);

        await afterDeleteReceived.Task.WaitAsync(SafetyTimeout);
        await transport.Stop();
    }

    [Fact]
    public async Task Recovery_ExchangeDeleted_PublisherChannelRecovers()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.exdel"), 1);
        var exchangeName = $"aster.{contract.Name}.v{contract.Version}";
        var epName = UniqueName("exdel-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var ex1Received = NewTcs();
        var ex2Received = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "ex-1")
            {
                ex1Received.TrySetResult();
            }
            else if (m.Envelope.MessageId == "ex-2")
            {
                ex2Received.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        // First publish declares and caches exchange, and delivers to consumer.
        var res1 = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "ex-1"));
        Assert.True(res1.Confirmed);
        await ex1Received.Task.WaitAsync(SafetyTimeout);

        // Delete the exchange out-of-band on the broker (also removes exchange->queue bindings on broker).
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.ExchangeDeleteAsync(exchangeName);
        }

        // Next publish encounters 404 channel shutdown -> clears topology cache, recreates publisher channel,
        // re-declares exchange AND re-binds provisioned endpoints so consumer receives the event.
        var res2 = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "ex-2"));
        Assert.True(res2.Confirmed);
        await ex2Received.Task.WaitAsync(SafetyTimeout);

        // And subsequent publish continues normally.
        var res3 = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "ex-3"));
        Assert.True(res3.Confirmed);

        await transport.Stop();
    }

    // --- Lifecycle / Config / Secrets / Oversized ---

    [Fact]
    public async Task Stop_Idempotent_ClosesCleanly()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        await transport.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Config_InvalidUri_Throws_MessageNoCredentials()
    {
        const string secretPass = "SuperSecretPwd_9911!";
        const string secretUser = "secretUser_8822";

        // Missing URI.
        await using (var missing = new RabbitMqTransport())
        {
            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => missing.Start("rmq"));
            Assert.NotEmpty(ex.Errors);
        }

        // Unsupported scheme with embedded credentials.
        await using (var wrongScheme = new RabbitMqTransport().ConnectionString($"https://{secretUser}:{secretPass}@example.invalid:5672/vhost"))
        {
            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => wrongScheme.Start("rmq"));
            var fullText = ex.ToString();
            Assert.DoesNotContain(secretPass, fullText, StringComparison.Ordinal);
            Assert.DoesNotContain(secretUser, fullText, StringComparison.Ordinal);
            Assert.DoesNotContain("example.invalid", fullText, StringComparison.Ordinal);
            Assert.Null(ex.InnerException);
        }

        // Malformed URI with embedded credentials.
        await using (var malformed = new RabbitMqTransport().ConnectionString($"amqp://{secretUser}:{secretPass}@:not-a-port"))
        {
            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => malformed.Start("rmq"));
            var fullText = ex.ToString();
            Assert.DoesNotContain(secretPass, fullText, StringComparison.Ordinal);
            Assert.DoesNotContain(secretUser, fullText, StringComparison.Ordinal);
            Assert.Null(ex.InnerException);
        }
    }

    [Fact]
    public async Task Start_Failure_LogsDoNotContainCredentials()
    {
        const string secretPass = "VerySecretPass_7733!";
        const string secretUser = "secretAcct_6644";
        var unusedPort = RabbitMqContainerFixture.ReserveFreePort();
        var uri = $"amqp://{secretUser}:{secretPass}@127.0.0.1:{unusedPort}/";

        var logger = new CapturingLogger<RabbitMqTransport>();
        var firstAttempt = NewTcs();

        await using var transport = new RabbitMqTransport(logger).ConnectionString(uri);
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(50);
        transport.TestHooks = new RabbitMqTestHooks
        {
            OnConnectAttempt = attempt =>
            {
                if (attempt >= 2)
                {
                    firstAttempt.TrySetResult();
                }
            },
        };

        using var cts = new CancellationTokenSource();
        var startTask = transport.Start("rmq", cts.Token);
        await firstAttempt.Task.WaitAsync(SafetyTimeout);
        cts.Cancel();

        var ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => startTask.WaitAsync(SafetyTimeout));
        Assert.DoesNotContain(secretPass, ex.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(secretUser, ex.ToString(), StringComparison.Ordinal);

        Assert.NotEmpty(logger.Entries);
        foreach (var entry in logger.Entries)
        {
            Assert.DoesNotContain(secretPass, entry.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(secretUser, entry.Message, StringComparison.Ordinal);
            if (entry.Exception is not null)
            {
                Assert.DoesNotContain(secretPass, entry.Exception.ToString(), StringComparison.Ordinal);
                Assert.DoesNotContain(secretUser, entry.Exception.ToString(), StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public async Task Config_SetterAfterStart_Throws()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        Assert.Throws<InvalidOperationException>(() => transport.ConnectionString(uri));
        Assert.Throws<InvalidOperationException>(() => transport.ConfigureTls(_ => { }));
        Assert.Throws<InvalidOperationException>(() => transport.PublisherConfirms = false);
        Assert.Throws<InvalidOperationException>(() => transport.AutomaticRecovery = false);
        Assert.Throws<InvalidOperationException>(() => transport.ClientProvidedName = "x");
        Assert.Throws<InvalidOperationException>(() => transport.InitialConnectRetryDelay = TimeSpan.FromSeconds(2));
        Assert.Throws<InvalidOperationException>(() => transport.PublishTimeout = TimeSpan.FromSeconds(10));
        Assert.Throws<InvalidOperationException>(() => transport.PublisherChannelCount = 2);
        Assert.Throws<InvalidOperationException>(() => transport.StartupConnectMode = StartupConnectMode.Background);
        Assert.Throws<InvalidOperationException>(() => transport.MaxMessageSizeBytes = 1024);

        await transport.Stop();
    }

    [Fact]
    public void Tls_NoOptionToDisableCertificateValidation()
    {
        var forbiddenTokens = new[]
        {
            "Ignore", "Skip", "Disable", "Bypass", "AllowInvalid", "Unsafe", "Insecure", "AcceptAny",
            "PolicyErrors", "ValidationCallback", "RemoteCertificate",
        };

        foreach (var type in new[] { typeof(RabbitMqTlsOptions), typeof(RabbitMqTransport) })
        {
            var members = type.GetMembers(BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static);
            foreach (var member in members)
            {
                foreach (var token in forbiddenTokens)
                {
                    Assert.DoesNotContain(token, member.Name, StringComparison.OrdinalIgnoreCase);
                }
            }
        }
    }

    [Fact]
    public async Task Consume_OversizedBody_RejectedBeforeCopy()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();
        await using var transport = new RabbitMqTransport(logger).ConnectionString(uri);
        transport.MaxMessageSizeBytes = 128;
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.oversize"), 1);
        var epName = UniqueName("oversize-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var handled = 0;
        var sentinelDone = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
            else
            {
                Interlocked.Increment(ref handled);
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        // Publish oversized message directly via raw AMQP (256 bytes > 128 limit).
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        const string rawOversizedId = "too-big-1\r\nforged";
        const string secretBodyMarker = "OVERSIZED-SECRET-PAYLOAD-DO-NOT-LOG";
        var props = new BasicProperties
        {
            MessageId = rawOversizedId,
            Type = contract.Name,
            ContentType = "application/json",
            DeliveryMode = DeliveryModes.Persistent,
            Headers = new Dictionary<string, object?>
            {
                ["aster-schema-version"] = "1",
                ["aster-created-at"] = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
            },
        };
        var originalBody = new byte[256];
        for (var i = 0; i < originalBody.Length; i++)
        {
            originalBody[i] = (byte)(i % 251);
        }

        Encoding.UTF8.GetBytes(secretBodyMarker).CopyTo(originalBody, 0);

        await ch.BasicPublishAsync(string.Empty, epName, mandatory: true, props, originalBody);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(0, Volatile.Read(ref handled));

        // Oversized message is rejected (requeue: false) so the broker DLX moves the ORIGINAL message intact to the DLQ.
        var dlqReceived = NewTcs<(IReadOnlyBasicProperties Props, byte[] Body)>();
        var rawConsumer = new global::RabbitMQ.Client.Events.AsyncEventingBasicConsumer(ch);
        rawConsumer.ReceivedAsync += async (_, ea) =>
        {
            dlqReceived.TrySetResult((ea.BasicProperties, ea.Body.ToArray()));
            await ch.BasicAckAsync(ea.DeliveryTag, false);
        };
        await ch.BasicConsumeAsync($"{epName}.dead-letter", autoAck: false, rawConsumer);

        var (dlqProps, dlqBody) = await dlqReceived.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(rawOversizedId, dlqProps.MessageId);
        Assert.Equal(originalBody, dlqBody);
        Assert.Equal("rejected", ReadFirstXDeathReason(dlqProps.Headers));

        // Warning log must include endpoint, sanitized message id and size, and must never log body content.
        var warningEntry = await logger.WaitForEntryAsync(
            e => e.Level == LogLevel.Warning && e.EventId.Id == 4015,
            SafetyTimeout);
        Assert.Contains(epName, warningEntry.Message, StringComparison.Ordinal);
        Assert.Contains("too-big-1??forged", warningEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("\r", warningEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("\n", warningEntry.Message, StringComparison.Ordinal);
        Assert.Contains("256", warningEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(secretBodyMarker, warningEntry.Message, StringComparison.Ordinal);

        await transport.Stop();
    }

    private static string? ReadFirstXDeathReason(IDictionary<string, object?>? headers)
    {
        if (headers is null || !headers.TryGetValue("x-death", out var raw) || raw is not IList<object> deaths || deaths.Count == 0)
        {
            return null;
        }

        return deaths[0] is IDictionary<string, object?> first ? ReadAmqpHeaderString(first, "reason") : null;
    }

    // --- Review Fix1 Tests (P1 + P2) ---

    [Fact]
    public async Task Stop_QueuedNotStarted_RequeuedToBroker_SecondTransportReceivesOnce_NoDlq()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var contract = new MessageContractId(UniqueName("evt.stoprequeue"), 1);
        var epName = UniqueName("stoprequeue-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);

        await using (var transport1 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport1.Start("rmq");
            await transport1.Provisioner.Provision(ep);

            var firstEntered = NewTcs();
            var releaseFirst = NewTcs();
            var processed1 = new ConcurrentQueue<string>();

            await using var consumer1 = transport1.CreateConsumer(ep, async (m, _) =>
            {
                processed1.Enqueue(m.Envelope.MessageId);
                if (m.Envelope.MessageId == "inflight-1")
                {
                    firstEntered.TrySetResult();
                    await releaseFirst.Task;
                }
            });
            await consumer1.Start();

            await transport1.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "inflight-1"), epName);
            await firstEntered.Task.WaitAsync(SafetyTimeout);

            await transport1.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-1"), epName);
            await transport1.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-2"), epName);
            await transport1.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-3"), epName);

            var stopTask = transport1.Stop();
            Assert.False(stopTask.IsCompleted);

            releaseFirst.TrySetResult();
            await stopTask.WaitAsync(SafetyTimeout);

            Assert.Equal(["inflight-1"], processed1.ToArray());
        }

        // Second transport must receive queued-1..3 exactly once each; DLQ must remain empty.
        await using (var transport2 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport2.Start("rmq");
            await transport2.Provisioner.Provision(ep);

            var processed2 = new ConcurrentQueue<string>();
            var sentinelDone = NewTcs();
            await using var consumer2 = transport2.CreateConsumer(ep, (m, _) =>
            {
                if (m.Envelope.MessageId == "sentinel")
                {
                    sentinelDone.TrySetResult();
                }
                else
                {
                    processed2.Enqueue(m.Envelope.MessageId);
                }

                return Task.CompletedTask;
            });
            await consumer2.Start();

            await transport2.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);
            await sentinelDone.Task.WaitAsync(SafetyTimeout);

            var items = processed2.ToArray();
            Assert.Equal(3, items.Length);
            Assert.Equal(["queued-1", "queued-2", "queued-3"], items.OrderBy(x => x, StringComparer.Ordinal).ToArray());

            var factory = new ConnectionFactory { Uri = new Uri(uri) };
            await using var conn = await factory.CreateConnectionAsync();
            await using var ch = await conn.CreateChannelAsync();
            Assert.Null(await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true));

            await transport2.Stop();
        }
    }

    [Fact]
    public async Task Stop_Graceful_WaitsForInFlight_AcksAndDoesNotRedeliver()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var contract = new MessageContractId(UniqueName("evt.graceful"), 1);
        var epName = UniqueName("graceful-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);

        await using (var transport1 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport1.Start("rmq");
            await transport1.Provisioner.Provision(ep);

            var entered = NewTcs();
            var release = NewTcs();
            await using var consumer1 = transport1.CreateConsumer(ep, async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task;
            });
            await consumer1.Start();

            await transport1.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "graceful-1"), epName);
            await entered.Task.WaitAsync(SafetyTimeout);

            var stopTask = transport1.Stop();
            Assert.False(stopTask.IsCompleted);

            release.TrySetResult();
            await stopTask.WaitAsync(SafetyTimeout);
        }

        // Verify graceful-1 was acked and is NOT redelivered to a new consumer.
        await using (var transport2 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport2.Start("rmq");
            await transport2.Provisioner.Provision(ep);

            var received = new ConcurrentQueue<string>();
            var sentinelDone = NewTcs();
            await using var consumer2 = transport2.CreateConsumer(ep, (m, _) =>
            {
                if (m.Envelope.MessageId == "sentinel")
                {
                    sentinelDone.TrySetResult();
                }
                else
                {
                    received.Enqueue(m.Envelope.MessageId);
                }

                return Task.CompletedTask;
            });
            await consumer2.Start();

            await transport2.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);
            await sentinelDone.Task.WaitAsync(SafetyTimeout);

            Assert.Empty(received);
            await transport2.Stop();
        }
    }

    [Fact]
    public async Task Send_NackWithoutReturn_RejectPublishOverflow_ThrowsMessagingExceptionNotUnroutable()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var fullQueue = UniqueName("full-reject-q");

        // Declare a durable queue with x-max-length=0 and x-overflow=reject-publish so broker NACKs without basic.return.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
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

        // Direct transport Send must return Confirmed=false, Routed=true.
        await using (var transport = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport.Start("rmq");
            var res = await transport.Publisher.Send(CreateEnvelope(UniqueName("cmd.nack"), 1), fullQueue);
            Assert.False(res.Confirmed);
            Assert.True(res.Routed);
            await transport.Stop();
        }

        // Runtime ISendEndpoint.Send must throw MessagingException, NOT UnroutableMessageException.
        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t => t.ConnectionString(uri));
            m.AddMessageContract<SampleOrderCreated>();
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        try
        {
            var sendProvider = provider.GetRequiredService<ISendEndpointProvider>();
            var sendEp = await sendProvider.GetSendEndpoint(new EndpointAddress(fullQueue));
            var ex = await Assert.ThrowsAsync<MessagingException>(() => sendEp.Send(new SampleOrderCreated("ord-full")));
            Assert.IsNotType<UnroutableMessageException>(ex);
        }
        finally
        {
            foreach (var h in hosted)
            {
                await h.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task Start_BackgroundMode_ConfigurePermissionMissingInitially_RetriesAndAttachesWhenGranted()
    {
        // Create vhost where configure permission is initially denied (only read/write granted -> declare gets 403 ACCESS_REFUSED).
        var (uri, vhost) = await _fixture.CreateIsolatedVhostWithPermissionsAsync(configure: "^$", write: ".*", read: ".*");
        var logger = new CapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger).ConnectionString(uri);
        transport.StartupConnectMode = StartupConnectMode.Background;
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(100);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.bgperm"), 1);
        var epName = UniqueName("bgperm-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);

        // Queue endpoint + consumer while configure is denied; background retry must keep retrying with real attempt >= 1.
        await transport.Provisioner.Provision(ep);
        var received = NewTcs<string>();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();

        // Wait until at least one provision/attach retry warning is logged (event-driven via TCS, no blind Sleep).
        var failLog = await logger.WaitForEntryAsync(
            e => e.Level == LogLevel.Warning && e.Message.Contains("attempt 1", StringComparison.OrdinalIgnoreCase),
            SafetyTimeout);
        Assert.DoesNotContain("attempt 0", failLog.Message, StringComparison.OrdinalIgnoreCase);

        // Now grant configure permission -> background retry provisions topology and attaches consumer.
        await _fixture.SetVhostPermissionsAsync(vhost, configure: ".*", write: ".*", read: ".*");

        // Wait until consumer attaches on broker, then send message.
        using (var info = await _fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("consumers", out var c) && c.GetInt32() == 1,
            TimeSpan.FromSeconds(30)))
        {
            Assert.Equal(1, info.RootElement.GetProperty("consumers").GetInt32());
        }

        var sendRes = await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "after-grant"), epName);
        Assert.True(sendRes.Confirmed);
        Assert.True(sendRes.Routed);
        Assert.Equal("after-grant", await received.Task.WaitAsync(SafetyTimeout));

        await transport.Stop();
    }

    [Fact]
    public async Task Consume_AckFailsAfterHandlerSucceeds_LogsWarning_NoDeadLetter()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();
        var failOnce = 0;

        await using var transport = new RabbitMqTransport(logger).ConnectionString(uri);
        transport.TestHooks = new RabbitMqTestHooks
        {
            AfterHandlerBeforeAck = m =>
            {
                if (m.Envelope.MessageId == "ack-fail-1" && Interlocked.Increment(ref failOnce) == 1)
                {
                    throw new IOException("simulated ack failure");
                }

                return Task.CompletedTask;
            },
        };
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.ackfail"), 1);
        var epName = UniqueName("ackfail-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var handled = 0;
        var sentinelDone = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "ack-fail-1")
            {
                Interlocked.Increment(ref handled);
            }
            else if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "ack-fail-1"), epName);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref handled));

        // Ack failure must log Warning and must NOT dead-letter.
        await logger.WaitForEntryAsync(
            e => e.Level == LogLevel.Warning && e.Message.Contains("ack-fail-1", StringComparison.Ordinal),
            SafetyTimeout);

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        Assert.Null(await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true));

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_Timeout_ThrowsMessagingExceptionWithTimeoutInner()
    {
        const string secretPass = "TimeoutSecretPass_4455!";
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var never = NewTcs();

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublishTimeout = TimeSpan.FromMilliseconds(100);
        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeBasicPublish = ct => never.Task.WaitAsync(ct),
        };
        await transport.Start("rmq");

        var pubEx = await Assert.ThrowsAsync<MessagingException>(() =>
            transport.Publisher.Publish(CreateEnvelope(UniqueName("evt.to"), 1)));
        Assert.IsType<TimeoutException>(pubEx.InnerException);
        Assert.Contains("timed out", pubEx.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(secretPass, pubEx.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("amqp://", pubEx.ToString(), StringComparison.OrdinalIgnoreCase);

        var sendEx = await Assert.ThrowsAsync<MessagingException>(() =>
            transport.Publisher.Send(CreateEnvelope(UniqueName("cmd.to"), 1), UniqueName("ep")));
        Assert.IsType<TimeoutException>(sendEx.InnerException);
        Assert.Contains("timed out", sendEx.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("amqp://", sendEx.ToString(), StringComparison.OrdinalIgnoreCase);

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_HeaderKeyOver255Utf8Bytes_Throws()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        // 128 CJK characters = 384 UTF-8 bytes (> 255 AMQP shortstr limit).
        var cjkKey = new string('\u4E2D', 128);
        var envCjk = CreateEnvelope(headers: new Dictionary<string, string>(StringComparer.Ordinal) { [cjkKey] = "v" });
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(envCjk));
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(envCjk, UniqueName("ep")));

        // "x-" + 248 ASCII chars = 250 bytes raw, 258 bytes after "aster-u-" wire prefix (> 255).
        var escapedXKey = "x-" + new string('a', 248);
        var envX = CreateEnvelope(headers: new Dictionary<string, string>(StringComparer.Ordinal) { [escapedXKey] = "v" });
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(envX));
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(envX, UniqueName("ep")));

        await transport.Stop();
    }

    [Fact]
    public async Task Tls_WeakProtocolOrNonTlsScheme_ThrowsConfigurationException()
    {
        const string secretPass = "TlsSecretPass_3344!";

        using var startTimeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        // ConfigureTls with non-TLS amqp:// URI -> MessagingConfigurationException (no credentials).
        await using (var nonTls = new RabbitMqTransport()
            .ConnectionString($"amqp://user:{secretPass}@127.0.0.1:5672/")
            .ConfigureTls(o => o.ServerName = "broker.local"))
        {
            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => nonTls.Start("rmq", startTimeoutCts.Token));
            Assert.DoesNotContain(secretPass, ex.ToString(), StringComparison.Ordinal);
            Assert.Null(ex.InnerException);
        }

        // Weak SslProtocols (< TLS 1.2) -> MessagingConfigurationException.
#pragma warning disable CS0618, SYSLIB0039, CA5397
        var weakProtocols = new[] { SslProtocols.Tls, SslProtocols.Tls11, SslProtocols.Tls12 | SslProtocols.Tls11 };
#pragma warning restore CS0618, SYSLIB0039, CA5397
        foreach (var protocol in weakProtocols)
        {
            await using var weak = new RabbitMqTransport()
                .ConnectionString($"amqps://user:{secretPass}@127.0.0.1:5671/")
                .ConfigureTls(o => o.SslProtocols = protocol);

            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => weak.Start("rmq", startTimeoutCts.Token));
            Assert.DoesNotContain(secretPass, ex.ToString(), StringComparison.Ordinal);
            Assert.Null(ex.InnerException);
        }
    }

    [Fact]
    public void Config_PublisherChannelCount_OutOfRange_Throws()
    {
        var transport = new RabbitMqTransport();
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.PublisherChannelCount = 0);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.PublisherChannelCount = 129);
        transport.PublisherChannelCount = 16;
        Assert.Equal(16, transport.PublisherChannelCount);
        transport.PublisherChannelCount = 128;
        Assert.Equal(128, transport.PublisherChannelCount);
    }

    [Fact]
    public async Task Provision_ConcurrentSameNameDifferentContracts_Throws()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        for (var i = 0; i < 5; i++)
        {
            var epName = UniqueName($"conc-prov-{i}");
            var ep1 = new EndpointDefinition(epName, "rmq", [new MessageContractId(UniqueName("c.a"), 1)], null, 1, true);
            var ep2 = new EndpointDefinition(epName, "rmq", [new MessageContractId(UniqueName("c.b"), 1)], null, 1, true);

            var t1 = transport.Provisioner.Provision(ep1);
            var t2 = transport.Provisioner.Provision(ep2);

            var outcomes = await Task.WhenAll(
                t1.ContinueWith(t => t.Exception?.InnerException, TaskScheduler.Default),
                t2.ContinueWith(t => t.Exception?.InnerException, TaskScheduler.Default));

            Assert.Single(outcomes, ex => ex is null);
            var failure = Assert.Single(outcomes, ex => ex is not null);
            Assert.IsType<InvalidOperationException>(failure);
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Publish_ExistingExchangeDifferentType_ThrowsConfigurationException()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var contract = new MessageContractId(UniqueName("evt.ex406"), 1);
        var exchangeName = $"aster.{contract.Name}.v{contract.Version}";

        // Pre-declare exchange as direct (incompatible with fanout) -> 406 PRECONDITION_FAILED on publish path.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.ExchangeDeclareAsync(exchangeName, ExchangeType.Direct, durable: true, autoDelete: false);
        }

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version)));
        Assert.Contains("406", ex.Message, StringComparison.Ordinal);

        await transport.Stop();
    }

    [Fact]
    public async Task Send_Concurrent100RoutableAnd100Unroutable_SingleChannel_CorrelatesReturns()
    {
        const int countPerGroup = 100;
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.PublisherChannelCount = 1;
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("cmd.corr"), 1);
        var existingEpName = UniqueName("existing-ep");
        var missingEpName = UniqueName("missing-ep");
        var ep = new EndpointDefinition(existingEpName, "rmq", [contract], null, 4, true);
        await transport.Provisioner.Provision(ep);

        var receivedIds = new ConcurrentBag<string>();
        var allReceived = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            receivedIds.Add(m.Envelope.MessageId);
            if (receivedIds.Count == countPerGroup)
            {
                allReceived.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var routableTasks = Enumerable.Range(0, countPerGroup)
            .Select(i => transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: $"ok-{i}"), existingEpName))
            .ToArray();
        var unroutableTasks = Enumerable.Range(0, countPerGroup)
            .Select(i => transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: $"bad-{i}"), missingEpName))
            .ToArray();

        await Task.WhenAll(routableTasks.Concat(unroutableTasks)).WaitAsync(TimeSpan.FromSeconds(60));

        Assert.All(routableTasks, t =>
        {
            Assert.True(t.Result.Confirmed);
            Assert.True(t.Result.Routed);
        });
        Assert.All(unroutableTasks, t =>
        {
            Assert.True(t.Result.Confirmed);
            Assert.False(t.Result.Routed);
        });

        await allReceived.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(countPerGroup, receivedIds.Count);

        await transport.Stop();
    }

    // --- Review Fix2 Tests (P1) ---

    [Fact]
    public async Task Stop_CancelledToken_Backlog50_NoNackRedeliveryLoop_SecondTransportReceivesAll()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var contract = new MessageContractId(UniqueName("evt.stopbacklog"), 1);
        var epName = UniqueName("stopbacklog-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], 10, 2, true);
        var ids = Enumerable.Range(1, 50).Select(i => $"backlog-{i:D2}").ToArray();

        await using (var transport1 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport1.Start("rmq");
            await transport1.Provisioner.Provision(ep);

            foreach (var id in ids)
            {
                await transport1.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: id), epName);
            }

            var blockerClaimed = 0;
            var entered = 0;
            var bothEntered = NewTcs();
            var releaseBlocker = NewTcs();

            await using var consumer1 = transport1.CreateConsumer(ep, async (_, ct) =>
            {
                var isBlocker = Interlocked.Exchange(ref blockerClaimed, 1) == 0;
                if (Interlocked.Increment(ref entered) == 2)
                {
                    bothEntered.TrySetResult();
                }

                if (isBlocker)
                {
                    // Ignores cancellation so Stop runs through its full abandon grace window while the second slot keeps dispatching.
                    // Bounded so a failing assertion can never hang transport disposal.
                    await releaseBlocker.Task.WaitAsync(BlockedHandlerTimeout, CancellationToken.None);
                }
                else
                {
                    await Task.Delay(Timeout.Infinite, ct);
                }
            });
            await consumer1.Start();
            await bothEntered.Task.WaitAsync(SafetyTimeout);

            try
            {
                await transport1.Stop(new CancellationToken(canceled: true)).WaitAsync(SafetyTimeout);
            }
            finally
            {
                releaseBlocker.TrySetResult();
            }
        }

        var received = await ReceiveAllWithDeliveryCountsAsync(uri, ep, ids);

        Assert.Equal(ids, received.Keys.OrderBy(x => x, StringComparer.Ordinal).ToArray());
        Assert.All(received, kv => Assert.True(kv.Value <= 2, $"Message '{kv.Key}' had DeliveryCount {kv.Value} (> 2): nack/redeliver loop during Stop."));
        await AssertDeadLetterQueueEmptyAsync(uri, epName);
    }

    [Fact]
    public async Task TransportStop_TwoConsumers_FirstBlocked_SecondSubscriptionCancelledConcurrently_NoRedeliveryLoop()
    {
        var (uri, vhost) = await _fixture.CreateIsolatedVhostAsync();
        var contract1 = new MessageContractId(UniqueName("evt.stopc1"), 1);
        var contract2 = new MessageContractId(UniqueName("evt.stopc2"), 1);
        var ep1Name = UniqueName("stopc1-ep");
        var ep2Name = UniqueName("stopc2-ep");
        var ep1 = new EndpointDefinition(ep1Name, "rmq", [contract1], 4, 1, true);
        var ep2 = new EndpointDefinition(ep2Name, "rmq", [contract2], 10, 1, true);
        var ids2 = Enumerable.Range(1, 30).Select(i => $"c2-{i:D2}").ToArray();

        string? firstConsumer2Id = null;
        await using (var transport = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport.Start("rmq");
            await transport.Provisioner.Provision(ep1);
            await transport.Provisioner.Provision(ep2);

            await transport.Publisher.Send(CreateEnvelope(contract1.Name, contract1.Version, messageId: "c1-blocker"), ep1Name);
            foreach (var id in ids2)
            {
                await transport.Publisher.Send(CreateEnvelope(contract2.Name, contract2.Version, messageId: id), ep2Name);
            }

            var entered1 = NewTcs();
            var release1 = NewTcs();
            var entered2 = NewTcs();
            var release2 = NewTcs();
            var claimed2 = 0;

            await using var consumer1 = transport.CreateConsumer(ep1, async (_, _) =>
            {
                entered1.TrySetResult();
                await release1.Task.WaitAsync(BlockedHandlerTimeout, CancellationToken.None);
            });
            await using var consumer2 = transport.CreateConsumer(ep2, async (m, _) =>
            {
                if (Interlocked.Exchange(ref claimed2, 1) == 0)
                {
                    Volatile.Write(ref firstConsumer2Id, m.Envelope.MessageId);
                    entered2.TrySetResult();
                    await release2.Task.WaitAsync(BlockedHandlerTimeout, CancellationToken.None);
                }
            });
            await consumer1.Start();
            await consumer2.Start();
            await entered1.Task.WaitAsync(SafetyTimeout);
            await entered2.Task.WaitAsync(SafetyTimeout);

            var stopTask = transport.Stop();

            // Consumer #2 frees its dispatch slot while consumer #1 still blocks the graceful drain.
            release2.TrySetResult();

            // Both broker subscriptions must be cancelled before any consumer is drained.
            (await _fixture.WaitForQueueInfoAsync(vhost, ep2Name, r => r.TryGetProperty("consumers", out var n) && n.GetInt32() == 0, SafetyTimeout)).Dispose();
            (await _fixture.WaitForQueueInfoAsync(vhost, ep1Name, r => r.TryGetProperty("consumers", out var n) && n.GetInt32() == 0, SafetyTimeout)).Dispose();
            Assert.False(stopTask.IsCompleted);

            release1.TrySetResult();
            await stopTask.WaitAsync(SafetyTimeout);
        }

        var first = Volatile.Read(ref firstConsumer2Id);
        Assert.NotNull(first);
        var expected = ids2.Where(id => id != first).ToArray();

        var received = await ReceiveAllWithDeliveryCountsAsync(uri, ep2, expected);

        Assert.Equal(expected, received.Keys.OrderBy(x => x, StringComparer.Ordinal).ToArray());
        Assert.All(received, kv => Assert.True(kv.Value <= 2, $"Message '{kv.Key}' had DeliveryCount {kv.Value} (> 2): nack/redeliver loop during transport Stop."));
        await AssertDeadLetterQueueEmptyAsync(uri, ep1Name);
        await AssertDeadLetterQueueEmptyAsync(uri, ep2Name);
    }

    [Fact]
    public async Task Consume_TimestampOutOfRange_DeadLetteredAsRejected_SentinelProcessed()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.poisonts"), 1);
        var epName = UniqueName("poisonts-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], 1, 1, true);
        await transport.Provisioner.Provision(ep);

        var handlerCalls = 0;
        var sentinelDone = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
            else
            {
                Interlocked.Increment(ref handlerCalls);
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();

        var poisonProps = new BasicProperties
        {
            MessageId = "poison-ts",
            Type = contract.Name,
            ContentType = "application/json",
            DeliveryMode = DeliveryModes.Persistent,
            Timestamp = new AmqpTimestamp(long.MaxValue),
            Headers = new Dictionary<string, object?>
            {
                ["aster-schema-version"] = "1",
            },
        };

        await ch.BasicPublishAsync(string.Empty, epName, mandatory: true, poisonProps, Encoding.UTF8.GetBytes("{}"));
        await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "sentinel"), epName);

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(0, Volatile.Read(ref handlerCalls));

        var dlqGet = await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true);
        Assert.NotNull(dlqGet);
        Assert.Equal("poison-ts", dlqGet.BasicProperties.MessageId);
        Assert.Equal("rejected", ReadAmqpHeaderString(dlqGet.BasicProperties.Headers, "aster-dead-letter-reason"));
        Assert.Equal(typeof(MessageRejectedException).FullName, ReadAmqpHeaderString(dlqGet.BasicProperties.Headers, "aster-exception-type"));

        await transport.Stop();
    }

    [Fact]
    public async Task Start_BasicConsumeDeliversThenStartThrows_RuntimeRollbackAbandons_NoDlq_SecondTransportReceivesOnce()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var ep1Name = UniqueName("startfail-ok-ep");
        var ep2Name = UniqueName("startfail-boom-ep");
        var contract1 = new MessageContractId("orders.sample-ok", 1);
        var contract2 = new MessageContractId("orders.sample-created", 1);
        var ep1 = new EndpointDefinition(ep1Name, "rmq", [contract1], 1, 1, true);
        var ep2 = new EndpointDefinition(ep2Name, "rmq", [contract2], 1, 1, true);

        // Seed 1 valid message on the failing consumer's queue before the runtime starts.
        await using (var seeder = new RabbitMqTransport().ConnectionString(uri))
        {
            await seeder.Start("rmq");
            await seeder.Provisioner.Provision(ep1);
            await seeder.Provisioner.Provision(ep2);
            var env = new MessageEnvelope(
                MessageId: "start-fail-1",
                MessageType: contract2.Name,
                SchemaVersion: contract2.Version,
                ContentType: "application/json",
                CreatedAtUtc: DateTimeOffset.UtcNow,
                CorrelationId: null,
                CausationId: null,
                TraceParent: null,
                TenantId: null,
                PartitionKey: null,
                Headers: new Dictionary<string, string>(StringComparer.Ordinal),
                Body: Encoding.UTF8.GetBytes("{\"orderId\":\"ord-start-fail\"}"));
            var sent = await seeder.Publisher.Send(env, ep2Name);
            Assert.True(sent.Confirmed && sent.Routed);
            await seeder.Stop();
        }

        var deliveryEntered = NewTcs<string>();
        var probe = new SampleOrderConsumerProbe();
        var logger = new CapturingLogger<RabbitMqTransport>();

        var services = new ServiceCollection();
        services.AddSingleton<ILogger<RabbitMqTransport>>(logger);
        services.AddSingleton(probe);
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(uri);
                t.TestHooks = new RabbitMqTestHooks
                {
                    BeforeHandlerInvoke = msg =>
                    {
                        if (msg.EndpointName == ep2Name)
                        {
                            deliveryEntered.TrySetResult(msg.Envelope.MessageId);
                        }
                    },
                    AfterBasicConsume = async endpoint =>
                    {
                        if (endpoint == ep2Name)
                        {
                            await deliveryEntered.Task.WaitAsync(SafetyTimeout).ConfigureAwait(false);
                            throw new InvalidOperationException("Simulated Start failure after BasicConsume");
                        }
                    },
                };
            });
            // First consumer starts normally so its rollback Stop keeps the transport open while _startedGate cancels.
            m.AddConsumer<SampleOkConsumer>();
            m.ConfigureEndpoint<SampleOkConsumer>(cfg =>
            {
                cfg.Name = ep1Name;
                cfg.Transport = "rmq";
                cfg.PrefetchCount = 1;
                cfg.ConcurrentMessageLimit = 1;
                cfg.Durable = true;
            });
            m.AddConsumer<SampleOrderCreatedConsumer>();
            m.ConfigureEndpoint<SampleOrderCreatedConsumer>(cfg =>
            {
                cfg.Name = ep2Name;
                cfg.Transport = "rmq";
                cfg.PrefetchCount = 1;
                cfg.ConcurrentMessageLimit = 1;
                cfg.Durable = true;
            });
        });

        await using (var provider = services.BuildServiceProvider())
        {
            var hosted = provider.GetServices<IHostedService>().ToArray();
            var startEx = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                foreach (var h in hosted)
                {
                    await h.StartAsync(CancellationToken.None);
                }
            });

            Assert.Equal("Simulated Start failure after BasicConsume", startEx.Message);
            Assert.Equal("start-fail-1", await deliveryEntered.Task.WaitAsync(SafetyTimeout));
            Assert.Equal(0, probe.ConsumedCount);
        }

        // Delivery must have been abandoned (requeued), NOT dead-lettered.
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 4005 or 4007);
        Assert.Contains(logger.Entries, e => e.EventId.Id == 4006);
        await AssertDeadLetterQueueEmptyAsync(uri, ep2Name);

        // Second transport must receive the message exactly once.
        var receivedIds = new ConcurrentBag<(string Id, int DeliveryCount)>();
        var secondReceived = NewTcs();
        var sentinelReceived = NewTcs();

        await using (var transport2 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport2.Start("rmq");
            await transport2.Provisioner.Provision(ep2);

            await using var consumer2 = transport2.CreateConsumer(ep2, (m, _) =>
            {
                if (m.Envelope.MessageId == "sentinel-after-startfail")
                {
                    sentinelReceived.TrySetResult();
                }
                else
                {
                    receivedIds.Add((m.Envelope.MessageId, m.DeliveryCount));
                    secondReceived.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer2.Start();

            await secondReceived.Task.WaitAsync(SafetyTimeout);
            await transport2.Publisher.Send(CreateEnvelope(contract2.Name, contract2.Version, messageId: "sentinel-after-startfail"), ep2Name);
            await sentinelReceived.Task.WaitAsync(SafetyTimeout);
            await transport2.Stop();
        }

        var items = receivedIds.ToArray();
        Assert.Single(items);
        Assert.Equal("start-fail-1", items[0].Id);
        Assert.True(items[0].DeliveryCount <= 2, $"Expected DeliveryCount <= 2, got {items[0].DeliveryCount}.");
        await AssertDeadLetterQueueEmptyAsync(uri, ep2Name);
    }

    [Fact]
    public async Task StopAndDispose_AfterStartFailsWithInFlightDelivery_CancelsAndDrains_NoDlq()
    {
        var (uri, _) = await _fixture.CreateIsolatedVhostAsync();
        var contract = new MessageContractId(UniqueName("evt.startfaildrain"), 1);
        var epName = UniqueName("startfaildrain-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], 1, 1, true);

        var logger = new CapturingLogger<RabbitMqTransport>();
        var handlerEntered = NewTcs();
        var handlerCancelled = NewTcs();
        var releaseCleanup = NewTcs();
        var cleanupDone = 0;

        await using (var transport = new RabbitMqTransport(logger).ConnectionString(uri))
        {
            transport.TestHooks = new RabbitMqTestHooks
            {
                AfterBasicConsume = async _ =>
                {
                    await handlerEntered.Task.WaitAsync(SafetyTimeout).ConfigureAwait(false);
                    throw new InvalidOperationException("Simulated Start failure with in-flight delivery");
                },
            };

            await transport.Start("rmq");
            await transport.Provisioner.Provision(ep);
            await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, messageId: "in-flight-start-fail"), epName);

            await using var consumer = transport.CreateConsumer(ep, async (_, ct) =>
            {
                handlerEntered.TrySetResult();
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(5), ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    handlerCancelled.TrySetResult();
                    await releaseCleanup.Task.WaitAsync(SafetyTimeout, CancellationToken.None);
                    Volatile.Write(ref cleanupDone, 1);
                    throw;
                }
            });

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => consumer.Start());
            Assert.Equal("Simulated Start failure with in-flight delivery", ex.Message);

            // Start's error branch must cancel the in-flight handler even though state transitioned to Stopped.
            await handlerCancelled.Task.WaitAsync(TimeSpan.FromSeconds(3));

            // While _state == Stopped and _inFlightCount > 0, Stop() must wait for drain instead of returning immediately.
            var stopTask = consumer.Stop();
            Assert.False(stopTask.IsCompleted);

            releaseCleanup.TrySetResult();
            await stopTask.WaitAsync(SafetyTimeout);
            Assert.Equal(1, Volatile.Read(ref cleanupDone));

            await transport.Stop();
        }

        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 4005 or 4007);
        Assert.Contains(logger.Entries, e => e.EventId.Id == 4006);
        await AssertDeadLetterQueueEmptyAsync(uri, epName);

        var received = await ReceiveAllWithDeliveryCountsAsync(uri, ep, ["in-flight-start-fail"]);
        Assert.Single(received);
        Assert.True(received["in-flight-start-fail"] <= 2);
    }

    private static async Task<Dictionary<string, int>> ReceiveAllWithDeliveryCountsAsync(string uri, EndpointDefinition ep, IReadOnlyCollection<string> expectedIds)
    {
        var received = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var expected = new HashSet<string>(expectedIds, StringComparer.Ordinal);
        var allReceived = NewTcs();

        await using (var transport2 = new RabbitMqTransport().ConnectionString(uri))
        {
            await transport2.Start("rmq");
            await transport2.Provisioner.Provision(ep);

            await using var consumer2 = transport2.CreateConsumer(ep, (m, _) =>
            {
                received.AddOrUpdate(m.Envelope.MessageId, m.DeliveryCount, (_, prev) => Math.Max(prev, m.DeliveryCount));
                if (expected.All(received.ContainsKey))
                {
                    allReceived.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer2.Start();

            await allReceived.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await transport2.Stop();
        }

        return new Dictionary<string, int>(received, StringComparer.Ordinal);
    }

    private static async Task AssertDeadLetterQueueEmptyAsync(string uri, string endpointName)
    {
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        Assert.Null(await ch.BasicGetAsync($"{endpointName}.dead-letter", autoAck: true));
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

    [AsterMessage("orders.sample-ok", 1)]
    private sealed record SampleOkMessage(string Id);

    private sealed class SampleOkConsumer : IConsumer<SampleOkMessage>
    {
        public Task Consume(ConsumeContext<SampleOkMessage> context) => Task.CompletedTask;
    }

    [AsterMessage("orders.sample-created", 1)]
    private sealed record SampleOrderCreated(string OrderId);

    private sealed class SampleOrderConsumerProbe
    {
        private int _consumed;
        public int ConsumedCount => Volatile.Read(ref _consumed);
        public void Record() => Interlocked.Increment(ref _consumed);
    }

    private sealed class SampleOrderCreatedConsumer(SampleOrderConsumerProbe probe) : IConsumer<SampleOrderCreated>
    {
        public Task Consume(ConsumeContext<SampleOrderCreated> context)
        {
            probe.Record();
            return Task.CompletedTask;
        }
    }
}
