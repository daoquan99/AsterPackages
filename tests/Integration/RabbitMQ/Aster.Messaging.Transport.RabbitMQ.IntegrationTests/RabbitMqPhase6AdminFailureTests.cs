using System.Globalization;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqPhase6AdminFailureTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    private static MessageEnvelope Envelope(string sentinel) => new(
        "p6-admin-" + Guid.NewGuid().ToString("N"), "phase6.admin", 1, "application/json",
        DateTimeOffset.UtcNow, "correlation", null, null, sentinel, sentinel,
        new Dictionary<string, string> { ["user-value"] = sentinel }, Encoding.UTF8.GetBytes(sentinel));

    private static EndpointDefinition Endpoint() => new("p6-admin-" + Guid.NewGuid().ToString("N"), "rmq",
        [new MessageContractId("phase6.admin", 1)], 1, 1, true);

    [Fact]
    public async Task Dlq_Requeue_PartialSuccess_ReturnsConfirmedCount_PreservesFailedCopy()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        using var policy = await fixture.ManagementClient.PutAsJsonAsync(
            $"policies/{Uri.EscapeDataString(vhost)}/p6-partial",
            new Dictionary<string, object>
            {
                ["pattern"] = "^" + endpoint.Name + "$",
                ["definition"] = new Dictionary<string, object> { ["max-length"] = 1, ["overflow"] = "reject-publish" },
                ["priority"] = 100,
                ["apply-to"] = "queues",
            });
        policy.EnsureSuccessStatusCode();
        using var policyApplied = await fixture.WaitForQueueInfoAsync(vhost, endpoint.Name,
            root => root.TryGetProperty("effective_policy_definition", out var definition)
                && definition.TryGetProperty("max-length", out var maximum) && maximum.GetInt32() == 1,
            SafetyTimeout);
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        // Prove the quorum queue Ra state machine is actively rejecting overflow publishes before draining the probe.
        var overflowObserved = false;
        for (var i = 0; i < 100 && !overflowObserved; i++)
        {
            var probe = Envelope("probe-" + i);
            var probeResult = await transport.Publisher.Send(probe, endpoint.Name);
            overflowObserved = !probeResult.Confirmed;
        }
        Assert.True(overflowObserved, "Quorum queue must actively enforce max-length=1 reject-publish before testing partial requeue.");
        while (await channel.BasicGetAsync(endpoint.Name, true) is not null)
        {
        }
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name)).MessageCount);
        var messages = new[] { Envelope("first"), Envelope("second"), Envelope("third") };
        foreach (var envelope in messages)
        {
            var properties = new BasicProperties
            {
                MessageId = envelope.MessageId,
                ContentType = envelope.ContentType,
                Type = envelope.MessageType,
                DeliveryMode = DeliveryModes.Persistent,
                Headers = new Dictionary<string, object?>
                {
                    ["aster-schema-version"] = "1",
                    ["aster-created-at"] = envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
                },
            };
            await channel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, properties, envelope.Body);
        }
        var requeued = await ((IDeadLetterQueueAdmin)(object)transport).Requeue(endpoint.Name, messages.Length);
        var mainCount = (await channel.QueueDeclarePassiveAsync(endpoint.Name)).MessageCount;
        var dlqCount = (await channel.QueueDeclarePassiveAsync(endpoint.Name + ".dead-letter")).MessageCount;
        Assert.InRange(requeued, 1, messages.Length - 1);
        Assert.Equal((uint)requeued, mainCount);
        Assert.Equal((uint)(messages.Length - requeued), dlqCount);

        var deliveredIds = new List<string>();
        while (await channel.BasicGetAsync(endpoint.Name, true) is { } delivered)
        {
            deliveredIds.Add(delivered.BasicProperties.MessageId!);
        }
        Assert.Equal(messages.Take(requeued).Select(m => m.MessageId), deliveredIds);

        var retained = new List<(string Id, byte[] Body)>();
        while (await channel.BasicGetAsync(endpoint.Name + ".dead-letter", true) is { } left)
        {
            retained.Add((left.BasicProperties.MessageId!, left.Body.ToArray()));
        }
        Assert.Equal(messages.Length - requeued, retained.Count);
        // The remaining un-requeued messages stay intact in DLQ; the failed item was rotated to the tail of DLQ.
        var expectedRemaining = messages.Skip(requeued + 1).Concat([messages[requeued]]).ToArray();
        Assert.Equal(expectedRemaining.Select(m => m.MessageId), retained.Select(r => r.Id));
        for (var i = 0; i < expectedRemaining.Length; i++)
        {
            Assert.Equal(expectedRemaining[i].Body.ToArray(), retained[i].Body);
        }
    }

    [Fact]
    public async Task Dlq_Requeue_AndRotationBothFail_ChannelCloses_OriginalSurvives()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var envelope = Envelope("synthetic-preserved-body");
        var properties = new BasicProperties
        {
            MessageId = envelope.MessageId,
            ContentType = envelope.ContentType,
            Type = envelope.MessageType,
            DeliveryMode = DeliveryModes.Persistent,
            Headers = new Dictionary<string, object?>
            {
                ["aster-schema-version"] = "1",
                ["aster-created-at"] = envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
            },
        };
        await using (var seedConnection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync())
        await using (var seedChannel = await seedConnection.CreateChannelAsync(new CreateChannelOptions(true, true)))
        {
            await seedChannel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, properties, envelope.Body);
        }
        await fixture.SetVhostPermissionsAsync(vhost, ".*", "^aster-never$", ".*");
        await Assert.ThrowsAsync<MessagingException>(() => ((IDeadLetterQueueAdmin)(object)transport).Requeue(endpoint.Name, 1));
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        using var timeout = new CancellationTokenSource(SafetyTimeout);
        BasicGetResult? survivor;
        do
        {
            survivor = await channel.BasicGetAsync(endpoint.Name + ".dead-letter", true, timeout.Token);
            await Task.Yield();
        } while (survivor is null);
        Assert.Equal(envelope.MessageId, survivor.BasicProperties.MessageId);
        Assert.Equal(envelope.Body.ToArray(), survivor.Body.ToArray());
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name + ".dead-letter")).MessageCount);
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name)).MessageCount);
    }

    [Fact]
    public async Task Dlq_Inspect_Returned_NackRequeue_CountUnchanged()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var envelope = Envelope("inspect-fail-preserved");
        var properties = new BasicProperties
        {
            MessageId = envelope.MessageId,
            ContentType = envelope.ContentType,
            Type = envelope.MessageType,
            DeliveryMode = DeliveryModes.Persistent,
            Headers = new Dictionary<string, object?>
            {
                ["aster-schema-version"] = "1",
                ["aster-created-at"] = envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
            },
        };
        await using (var seedConnection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync())
        await using (var seedChannel = await seedConnection.CreateChannelAsync(new CreateChannelOptions(true, true)))
        {
            await seedChannel.BasicPublishAsync("", endpoint.Name + ".dead-letter", true, properties, envelope.Body);
        }

        await fixture.SetVhostPermissionsAsync(vhost, ".*", "^aster-never$", ".*");
        await Assert.ThrowsAsync<MessagingException>(() => ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 1));

        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        using var timeout = new CancellationTokenSource(SafetyTimeout);
        BasicGetResult? survivor;
        do
        {
            survivor = await channel.BasicGetAsync(endpoint.Name + ".dead-letter", true, timeout.Token);
            await Task.Yield();
        } while (survivor is null);

        Assert.Equal(envelope.MessageId, survivor.BasicProperties.MessageId);
        Assert.Equal(envelope.Body.ToArray(), survivor.Body.ToArray());
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name + ".dead-letter")).MessageCount);
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(endpoint.Name)).MessageCount);
    }

    [Fact]
    public async Task LogPrivacy_RabbitMq_AndDeadLetterInfo_ExcludeBodyHeadersTenantAndPartition()
    {
        const string sentinel = "ASTER-SECRET-SENTINEL";
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var logger = new ScopeCapturingLogger<RabbitMqTransport>();
        await using var transport = new RabbitMqTransport(logger).ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var envelope = Envelope(sentinel);
        var sentinelSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var afterSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(endpoint, (message, _) =>
        {
            if (message.Envelope.MessageId != envelope.MessageId)
            {
                afterSeen.TrySetResult();
                return Task.CompletedTask;
            }
            Assert.Equal(sentinel, Encoding.UTF8.GetString(message.Envelope.Body.Span));
            Assert.Equal(sentinel, message.Envelope.TenantId);
            Assert.Equal(sentinel, message.Envelope.PartitionKey);
            Assert.Equal(sentinel, message.Envelope.Headers["user-value"]);
            sentinelSeen.TrySetResult();
            throw new InvalidOperationException(sentinel);
        });
        await consumer.Start();
        await transport.Publisher.Send(envelope, endpoint.Name);
        await transport.Publisher.Send(Envelope("after"), endpoint.Name);
        await sentinelSeen.Task.WaitAsync(SafetyTimeout);
        await afterSeen.Task.WaitAsync(SafetyTimeout);
        var entries = logger.Entries;
        Assert.Contains(entries, entry => entry.Message.Contains(envelope.MessageId, StringComparison.Ordinal));
        Assert.DoesNotContain(entries, entry => (entry.Message + entry.Exception?.ToString() + entry.Scopes).Contains(sentinel, StringComparison.Ordinal));
        var infos = await ((IDeadLetterQueueAdmin)(object)transport).Inspect(endpoint.Name, 100);
        Assert.Single(infos);
        Assert.DoesNotContain(sentinel, JsonSerializer.Serialize(infos), StringComparison.Ordinal);
        // Also verify unreachable-broker startup failure never leaks the URI password sentinel in logs or exception ToString().
        var closedPort = RabbitMqContainerFixture.ReserveFreePort();
        var unreachableLogger = new ScopeCapturingLogger<RabbitMqTransport>();
        await using var unreachable = new RabbitMqTransport(unreachableLogger)
            .ConnectionString($"amqp://guest:{sentinel}@127.0.0.1:{closedPort}/");
        unreachable.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(50);
        using var cancelStart = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
        var startEx = await Assert.ThrowsAnyAsync<Exception>(() => unreachable.Start("rmq", cancelStart.Token));
        Assert.DoesNotContain(sentinel, startEx.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(unreachableLogger.Entries, entry => (entry.Message + entry.Exception?.ToString() + entry.Scopes).Contains(sentinel, StringComparison.Ordinal));

        logger.Log(LogLevel.Information, new EventId(0), sentinel, null, static (state, _) => state);
        Assert.Contains(logger.Entries, entry => entry.Message.Contains(sentinel, StringComparison.Ordinal));
    }

    private sealed class ScopeCapturingLogger<T> : ILogger<T>
    {
        public sealed record Entry(LogLevel Level, EventId EventId, string Message, Exception? Exception, string Scopes);

        private readonly AsyncLocal<string?> _scopeText = new();
        private readonly System.Collections.Concurrent.ConcurrentQueue<Entry> _entries = new();

        public IReadOnlyList<Entry> Entries => _entries.ToArray();

        public IDisposable BeginScope<TState>(TState state)
            where TState : notnull
        {
            var prior = _scopeText.Value;
            _scopeText.Value = string.IsNullOrEmpty(prior) ? state.ToString() : $"{prior} | {state}";
            return new ScopePop(_scopeText, prior);
        }

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            _entries.Enqueue(new Entry(logLevel, eventId, formatter(state, exception), exception, _scopeText.Value ?? string.Empty));

        private sealed class ScopePop(AsyncLocal<string?> holder, string? prior) : IDisposable
        {
            public void Dispose() => holder.Value = prior;
        }
    }
}
