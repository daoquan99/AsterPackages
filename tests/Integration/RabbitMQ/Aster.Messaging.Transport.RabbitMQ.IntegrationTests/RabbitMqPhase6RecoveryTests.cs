using System.Text;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqDisruptiveFixtures.Name)]
public sealed class RabbitMqPhase6RecoveryTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(45);

    private static TaskCompletionSource Completion() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static MessageEnvelope Envelope(string id) => new(
        id, "phase6.recovery", 1, "application/json", DateTimeOffset.UtcNow,
        null, null, null, null, null, new Dictionary<string, string>(), Encoding.UTF8.GetBytes("{}"));

    [Fact]
    [Trait("Category", "Disruptive")]
    public async Task ReplyQueue_AfterCloseAllConnections_Redeclared_HealthRecovers()
    {
        await using var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .Build();
        using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await container.StartAsync(startup.Token);
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), null, startup.Token);
        await using var transport = new RabbitMqTransport().ConnectionString(container.GetConnectionString());
        var redeclaring = Completion();
        var allowRedeclare = Completion();
        var reattached = Completion();
        var recovering = 0;
        transport.TestHooks = new RabbitMqTestHooks
        {
            BeforeReplyEndpointRedeclare = async () =>
            {
                if (Volatile.Read(ref recovering) != 0)
                {
                    redeclaring.TrySetResult();
                    await allowRedeclare.Task.WaitAsync(SafetyTimeout);
                }
            },
            OnReplyConsumerAttached = () =>
            {
                if (Volatile.Read(ref recovering) != 0)
                {
                    reattached.TrySetResult();
                }
            },
        };
        await transport.Start("rmq");
        var endpoint = new EndpointDefinition("aster.reply." + Guid.NewGuid().ToString("N"), "rmq",
            [new MessageContractId("phase6.recovery", 1)], 1, 1, false) { Temporary = true };
        await transport.Provisioner.Provision(endpoint);
        var before = Completion();
        var after = Completion();
        await using var consumer = transport.CreateConsumer(endpoint, (message, _) =>
        {
            (message.Envelope.MessageId == "before" ? before : after).TrySetResult();
            return Task.CompletedTask;
        });
        await consumer.Start();
        await transport.Publisher.Send(Envelope("before"), endpoint.Name);
        await before.Task.WaitAsync(SafetyTimeout);
        var probe = (ITransportHealthProbe)(object)transport;
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);
        Volatile.Write(ref recovering, 1);
        try
        {
            var closed = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "phase6-recovery"]);
            Assert.Equal(0, closed.ExitCode);
            await redeclaring.Task.WaitAsync(SafetyTimeout);
            var health = probe.GetHealth();
            Assert.Equal(TransportHealthStatus.Degraded, health.Status);
            Assert.Equal("reply-endpoint-detached", health.Description);
        }
        finally
        {
            allowRedeclare.TrySetResult();
        }
        await reattached.Task.WaitAsync(SafetyTimeout);
        var result = await transport.Publisher.Send(Envelope("after"), endpoint.Name);
        Assert.True(result.Confirmed && result.Routed);
        await after.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);
    }

    [Fact]
    [Trait("Category", "Disruptive")]
    public async Task ConnectionLevelClose_AutoRecoveryFalse_StillTransportUnavailable_HealthUnhealthy()
    {
        await using var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .Build();
        using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await container.StartAsync(startup.Token);
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), null, startup.Token);
        await using var transport = new RabbitMqTransport().ConnectionString(container.GetConnectionString());
        transport.AutomaticRecovery = false;
        await transport.Start("rmq");
        var shutdown = Completion();
        var connection = transport.TryGetOpenConnection();
        Assert.NotNull(connection);
        connection.ConnectionShutdownAsync += (_, _) => { shutdown.TrySetResult(); return Task.CompletedTask; };
        var closed = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "phase6-no-recovery"]);
        Assert.Equal(0, closed.ExitCode);
        await shutdown.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Unhealthy, ((ITransportHealthProbe)(object)transport).GetHealth().Status);
        await Assert.ThrowsAsync<TransportUnavailableException>(() => transport.Publisher.Publish(Envelope("after-pub")));
        await Assert.ThrowsAsync<TransportUnavailableException>(() => transport.Publisher.Send(Envelope("after"), "aster.reply." + Guid.NewGuid().ToString("N")));
    }

    [Fact]
    [Trait("Category", "Disruptive")]
    public async Task Health_Probe_ReflectsConnectionLossAndRecovery()
    {
        await using var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .Build();
        using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await container.StartAsync(startup.Token);
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), null, startup.Token);
        await using var transport = new RabbitMqTransport().ConnectionString(container.GetConnectionString());
        await transport.Start("rmq");
        var probe = (ITransportHealthProbe)(object)transport;
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);

        var connection = transport.TryGetOpenConnection();
        var consumerConnection = transport.TryGetOpenConsumerConnection();
        Assert.NotNull(connection);
        Assert.NotNull(consumerConnection);
        var degradedObserved = new TaskCompletionSource<TransportHealth>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pubRecovered = Completion();
        var conRecovered = Completion();
        connection.ConnectionShutdownAsync += (_, _) =>
        {
            degradedObserved.TrySetResult(probe.GetHealth());
            return Task.CompletedTask;
        };
        connection.RecoverySucceededAsync += (_, _) =>
        {
            pubRecovered.TrySetResult();
            return Task.CompletedTask;
        };
        if (ReferenceEquals(connection, consumerConnection))
        {
            conRecovered.TrySetResult();
        }
        else
        {
            consumerConnection.RecoverySucceededAsync += (_, _) =>
            {
                conRecovered.TrySetResult();
                return Task.CompletedTask;
            };
        }

        var closed = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "phase6-health-recovery"]);
        Assert.Equal(0, closed.ExitCode);

        var healthWhileDown = await degradedObserved.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Degraded, healthWhileDown.Status);
        Assert.Equal("transport-recovering", healthWhileDown.Description);

        await Task.WhenAll(pubRecovered.Task, conRecovered.Task).WaitAsync(SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);
    }
}
