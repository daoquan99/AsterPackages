using System.Diagnostics;
using Confluent.Kafka;
using Testcontainers.Kafka;

namespace Aster.Messaging.Transport.Kafka.IntegrationTests;

[Collection(KafkaDisruptiveFixtures.Name)]
[Trait("Category", "Disruptive")]
public sealed class KafkaDisruptiveTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task BrokerRestart_PublishConsumeResume()
    {
        var fixedPort = KafkaSharedContainerFixture.FindUnusedTcpPort();
        await using var kafka = KafkaSharedContainerFixture.CreateStandaloneKafkaBuilder(fixedPort).Build();
        await kafka.StartAsync();

        var bootstrap = new Uri(kafka.GetBootstrapAddress()).Authority;
        var groupPrefix = $"restart.{Guid.NewGuid():N}.";

        await using var transport = new KafkaTransport()
            .BootstrapServers(bootstrap);
        transport.ConsumerGroupPrefix = groupPrefix;
        transport.DefaultPartitionCount = 1;
        transport.CommitInterval = TimeSpan.FromMilliseconds(150);

        await transport.Start("kafka");
        var ep = new EndpointDefinition("restart-ep", "kafka", [new MessageContractId("restart.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var firstDone = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondDone = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "before-restart")
            {
                firstDone.TrySetResult(m.Envelope.MessageId);
            }
            else if (m.Envelope.MessageId == "after-restart")
            {
                secondDone.TrySetResult(m.Envelope.MessageId);
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope("before-restart", "restart.evt", 1), "restart-ep");
        Assert.Equal("before-restart", await firstDone.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout));

        // Stop broker container and restart bound to the exact same host port.
        await kafka.StopAsync();
        await kafka.StartAsync();

        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => transport.GetHealth().Status != TransportHealthStatus.Unhealthy,
            KafkaSharedContainerFixture.SafetyTimeout,
            "Transport did not remain recoverable after broker restart.");

        await transport.Publisher.Send(CreateEnvelope("after-restart", "restart.evt", 1), "restart-ep");
        Assert.Equal("after-restart", await secondDone.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout));

        await transport.Stop();
    }

    [Fact]
    public async Task InitialConnect_BrokerDown_BlockRetriesUntilUp()
    {
        var fixedPort = KafkaSharedContainerFixture.FindUnusedTcpPort();
        var secondAttemptSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var transport = new KafkaTransport()
            .BootstrapServers($"127.0.0.1:{fixedPort}");
        transport.ConsumerGroupPrefix = $"blk.{Guid.NewGuid():N}.";
        transport.StartupConnectMode = KafkaStartupConnectMode.Block;
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(200);
        transport.DefaultPartitionCount = 1;
        transport.TestHooks = new KafkaTestHooks
        {
            OnConnectAttempt = attempt =>
            {
                if (attempt >= 2)
                {
                    secondAttemptSeen.TrySetResult();
                }
            },
        };

        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var startTask = transport.Start("kafka", cts.Token);

        await secondAttemptSeen.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.False(startTask.IsCompleted);

        await using var kafka = KafkaSharedContainerFixture.CreateStandaloneKafkaBuilder(fixedPort).Build();
        await kafka.StartAsync();

        await startTask.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

        var ep = new EndpointDefinition("block-ep", "kafka", [new MessageContractId("blk.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);
        var res = await transport.Publisher.Send(CreateEnvelope("blk-1", "blk.evt", 1), "block-ep");
        Assert.True(res.Confirmed);

        await transport.Stop();
    }

    [Fact]
    public async Task BackgroundMode_PublishUnavailableUntilConnected()
    {
        var fixedPort = KafkaSharedContainerFixture.FindUnusedTcpPort();

        await using var transport = new KafkaTransport()
            .BootstrapServers($"127.0.0.1:{fixedPort}");
        transport.ConsumerGroupPrefix = $"bg.{Guid.NewGuid():N}.";
        transport.StartupConnectMode = KafkaStartupConnectMode.Background;
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(200);
        transport.DefaultPartitionCount = 1;

        // Returns immediately while broker is offline.
        await transport.Start("kafka");
        Assert.Equal(TransportHealthStatus.Degraded, transport.GetHealth().Status);

        var ep = new EndpointDefinition("bg-ep", "kafka", [new MessageContractId("bg.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            received.TrySetResult(m.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();

        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Publish(CreateEnvelope("bg-early", "bg.evt", 1)));

        await using var kafka = KafkaSharedContainerFixture.CreateStandaloneKafkaBuilder(fixedPort).Build();
        await kafka.StartAsync();

        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => transport.GetHealth().Status == TransportHealthStatus.Healthy,
            KafkaSharedContainerFixture.SafetyTimeout,
            "Background-mode transport did not transition to Healthy after broker started.");

        var res = await transport.Publisher.Send(CreateEnvelope("bg-live-1", "bg.evt", 1), "bg-ep");
        Assert.True(res.Confirmed);
        Assert.Equal("bg-live-1", await received.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout));

        await transport.Stop();
    }

    [Fact]
    public async Task SaslPlaintextClient_PlaintextBroker_FailsWithoutLeakingPassword()
    {
        await using var kafka = KafkaSharedContainerFixture.CreateStandaloneKafkaBuilder().Build();
        await kafka.StartAsync();
        var bootstrap = new Uri(kafka.GetBootstrapAddress()).Authority;

        var logger = new CapturingLogger<KafkaTransport>();
        await using var transport = new KafkaTransport(logger)
            .BootstrapServers(bootstrap)
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslPlaintext;
                o.SaslMechanism = KafkaSaslMechanism.Plain;
                o.SaslUsername = "aster-user";
                o.SaslPasswordProvider = () => Sentinel;
                o.AllowPlaintextCredentials = true;
            });
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(200);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        Exception? thrown = null;
        try
        {
            await transport.Start("kafka", cts.Token);
        }
        catch (Exception ex)
        {
            thrown = ex;
        }

        Assert.NotNull(thrown);
        Assert.DoesNotContain(Sentinel, thrown!.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, transport.ToString() ?? string.Empty, StringComparison.Ordinal);

        foreach (var entry in logger.Entries)
        {
            Assert.DoesNotContain(Sentinel, entry.Message, StringComparison.Ordinal);
            foreach (var scope in entry.Scopes)
            {
                Assert.DoesNotContain(Sentinel, scope, StringComparison.Ordinal);
            }

            if (entry.Exception is not null)
            {
                Assert.DoesNotContain(Sentinel, entry.Exception.ToString(), StringComparison.Ordinal);
            }
        }
    }

    // test-plan §3 Secrets_NotInLogsOrExceptions: SASL_PLAINTEXT broker in its own container, password = sentinel.
    [Fact]
    public async Task Secrets_NotInLogsOrExceptions()
    {
        var port = KafkaSharedContainerFixture.FindUnusedTcpPort();
        var jaas = $"org.apache.kafka.common.security.plain.PlainLoginModule required username=\"aster\" password=\"{Sentinel}\" user_aster=\"{Sentinel}\";";

        await using var kafka = new KafkaBuilder(KafkaSharedContainerFixture.KafkaImage)
            .WithKRaft()
            .WithPortBinding(port, KafkaBuilder.KafkaPort)
            .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .WithEnvironment("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT,PLAINTEXT:SASL_PLAINTEXT")
            .WithEnvironment("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN")
            .WithEnvironment("KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL", "PLAINTEXT")
            .WithEnvironment("KAFKA_LISTENER_NAME_PLAINTEXT_SASL_ENABLED_MECHANISMS", "PLAIN")
            .WithEnvironment("KAFKA_LISTENER_NAME_PLAINTEXT_PLAIN_SASL_JAAS_CONFIG", jaas)
            .WithCleanUp(true)
            .Build();

        await kafka.StartAsync();

        var logger = new CapturingLogger<KafkaTransport>();
        await using var transport = new KafkaTransport(logger)
            .BootstrapServers($"127.0.0.1:{port}")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslPlaintext;
                o.SaslMechanism = KafkaSaslMechanism.Plain;
                o.SaslUsername = "aster";
                o.SaslPasswordProvider = () => Sentinel;
                o.AllowPlaintextCredentials = true;
            });
        transport.ConsumerGroupPrefix = $"sasl.{Guid.NewGuid():N}.";
        transport.DefaultPartitionCount = 1;

        await transport.Start("kafka");
        var ep = new EndpointDefinition("sasl-ep", "kafka", [new MessageContractId("sasl.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var got = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            got.TrySetResult(m.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope("sasl-1", "sasl.evt", 1), "sasl-ep");
        Assert.Equal("sasl-1", await got.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout));

        await transport.Stop();

        Assert.DoesNotContain(Sentinel, transport.ToString() ?? string.Empty, StringComparison.Ordinal);
        foreach (var entry in logger.Entries)
        {
            Assert.DoesNotContain(Sentinel, entry.Message, StringComparison.Ordinal);
            foreach (var scope in entry.Scopes)
            {
                Assert.DoesNotContain(Sentinel, scope, StringComparison.Ordinal);
            }
        }
    }

    private static MessageEnvelope CreateEnvelope(string messageId, string messageType, int schemaVersion) =>
        new(
            messageId,
            messageType,
            schemaVersion,
            "application/json",
            DateTimeOffset.UtcNow,
            null,
            null,
            null,
            null,
            null,
            new Dictionary<string, string>(),
            "{}"u8.ToArray());
}
