using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqDisruptiveFixtures.Name)]
public sealed class RabbitMqDisruptiveRecoveryTests
{
    private static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(3);
    private static readonly TimeSpan RecoveryTimeout = TimeSpan.FromSeconds(45);

    private static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static MessageEnvelope CreateEnvelope(string messageType, int schemaVersion, string messageId) =>
        new(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes("{\"ok\":true}"));

    private static async Task<RabbitMqContainer> StartDedicatedContainerAsync(
        int? fixedAmqpPort = null,
        TcpListener? heldPortListener = null,
        bool exposeManagement = false)
    {
        using var cts = new CancellationTokenSource(StartupTimeout);
        var builder = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword);

        if (fixedAmqpPort.HasValue)
        {
            builder = builder.WithPortBinding(fixedAmqpPort.Value, 5672);
        }

        if (exposeManagement)
        {
            builder = builder.WithPortBinding(15672, assignRandomHostPort: true);
        }

        var container = builder.Build();
        // Release the held port right before Docker binds it to minimize port-race window.
        heldPortListener?.Stop();
        heldPortListener?.Dispose();

        await container.StartAsync(cts.Token);

        using var mgmt = exposeManagement
            ? RabbitMqContainerFixture.CreateManagementClient(container.Hostname, container.GetMappedPublicPort(15672))
            : null;
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), mgmt, cts.Token);
        return container;
    }

    private static async Task<RabbitMqContainer> StartDedicatedContainerOnFixedPortWithRetryAsync(
        int fixedAmqpPort,
        TcpListener? heldPortListener)
    {
        Exception? lastError = null;
        for (var attempt = 0; attempt < 3; attempt++)
        {
            try
            {
                return await StartDedicatedContainerAsync(
                    fixedAmqpPort: fixedAmqpPort,
                    heldPortListener: attempt == 0 ? heldPortListener : null);
            }
            catch (Exception ex) when (attempt < 2)
            {
                lastError = ex;
                await Task.Delay(500);
            }
        }

        throw lastError ?? new InvalidOperationException("Failed to start RabbitMQ container on fixed port.");
    }

    [Fact]
    public async Task Recovery_CloseAllConnections_PublishAndConsumeContinue()
    {
        await using var container = await StartDedicatedContainerAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(container.GetConnectionString());
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.closeconn"), 1);
        var epName = UniqueName("closeconn-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var beforeReceived = NewTcs();
        var afterReceived = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "before")
            {
                beforeReceived.TrySetResult();
            }
            else if (m.Envelope.MessageId == "after")
            {
                afterReceived.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, "before"));
        await beforeReceived.Task.WaitAsync(RecoveryTimeout);

        var execResult = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "integration-test"]);
        Assert.Equal(0, execResult.ExitCode);

        // Retry publishing until automatic recovery completes, then verify consumer receives it.
        using var deadline = new CancellationTokenSource(RecoveryTimeout);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            try
            {
                var res = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, "after"), deadline.Token);
                if (res.Confirmed)
                {
                    break;
                }
            }
            catch (Exception) when (!deadline.Token.IsCancellationRequested)
            {
                await Task.Delay(150, deadline.Token);
            }
        }

        await afterReceived.Task.WaitAsync(RecoveryTimeout);
        await transport.Stop();
    }

    [Fact]
    public async Task Recovery_CloseAllConnections_ThreeTimes_SingleConsumerRemains()
    {
        await using var container = await StartDedicatedContainerAsync(exposeManagement: true);
        using var mgmt = RabbitMqContainerFixture.CreateManagementClient(container.Hostname, container.GetMappedPublicPort(15672));

        await using var transport = new RabbitMqTransport().ConnectionString(container.GetConnectionString());
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.close3"), 1);
        var epName = UniqueName("close3-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var roundTcs = new[] { NewTcs(), NewTcs(), NewTcs(), NewTcs() };
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            for (var r = 0; r < roundTcs.Length; r++)
            {
                if (m.Envelope.MessageId == $"round-{r}")
                {
                    roundTcs[r].TrySetResult();
                }
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, "round-0"));
        await roundTcs[0].Task.WaitAsync(RecoveryTimeout);

        for (var round = 1; round <= 3; round++)
        {
            var execResult = await container.ExecAsync(["rabbitmqctl", "close_all_connections", $"close-round-{round}"]);
            Assert.Equal(0, execResult.ExitCode);

            using var deadline = new CancellationTokenSource(RecoveryTimeout);
            while (true)
            {
                deadline.Token.ThrowIfCancellationRequested();
                try
                {
                    var res = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, $"round-{round}"), deadline.Token);
                    if (res.Confirmed)
                    {
                        break;
                    }
                }
                catch (Exception) when (!deadline.Token.IsCancellationRequested)
                {
                    await Task.Delay(150, deadline.Token);
                }
            }

            await roundTcs[round].Task.WaitAsync(RecoveryTimeout);
        }

        // Verify via RabbitMQ Management API that exactly 1 consumer is registered on the queue (no duplicate consumers).
        using var queueInfo = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
            mgmt,
            "/",
            epName,
            root => root.TryGetProperty("consumers", out var c) && c.GetInt32() > 0,
            RecoveryTimeout);
        Assert.Equal(1, queueInfo.RootElement.GetProperty("consumers").GetInt32());

        await transport.Stop();
    }

    [Fact]
    public async Task Recovery_BrokerStopStart_TopologyRecovered()
    {
        await using var container = await StartDedicatedContainerAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(container.GetConnectionString());
        await transport.Start("rmq");

        var contract = new MessageContractId(UniqueName("evt.stopstart"), 1);
        var epName = UniqueName("stopstart-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var beforeReceived = NewTcs();
        var afterReceived = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (m, _) =>
        {
            if (m.Envelope.MessageId == "before-restart")
            {
                beforeReceived.TrySetResult();
            }
            else if (m.Envelope.MessageId == "after-restart")
            {
                afterReceived.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, "before-restart"));
        await beforeReceived.Task.WaitAsync(RecoveryTimeout);

        // Stop and start the RabbitMQ broker application inside the container (full broker stop/start preserving host port).
        var stopApp = await container.ExecAsync(["rabbitmqctl", "stop_app"]);
        Assert.Equal(0, stopApp.ExitCode);

        var startApp = await container.ExecAsync(["rabbitmqctl", "start_app"]);
        Assert.Equal(0, startApp.ExitCode);

        using var deadline = new CancellationTokenSource(RecoveryTimeout);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            try
            {
                var res = await transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, "after-restart"), deadline.Token);
                if (res.Confirmed)
                {
                    break;
                }
            }
            catch (Exception) when (!deadline.Token.IsCancellationRequested)
            {
                await Task.Delay(200, deadline.Token);
            }
        }

        await afterReceived.Task.WaitAsync(RecoveryTimeout);
        await transport.Stop();
    }

    [Fact]
    public async Task Start_BrokerDownInitially_RetriesThenSucceeds()
    {
        using var heldListener = RabbitMqContainerFixture.HoldFreePort(out var fixedPort);
        var uri = $"amqp://{RabbitMqContainerFixture.DefaultUsername}:{RabbitMqContainerFixture.DefaultPassword}@127.0.0.1:{fixedPort}/";

        var retriedAtLeastTwice = NewTcs();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(150);
        transport.TestHooks = new RabbitMqTestHooks
        {
            OnConnectAttempt = attempt =>
            {
                if (attempt >= 2)
                {
                    retriedAtLeastTwice.TrySetResult();
                }
            },
        };

        // Release port right before transport attempts connect? No — holding a TcpListener that does NOT Accept would queue SYN;
        // stop listener briefly? Actually stopping listener makes connect immediately ECONNREFUSED; keep another reservation helper.
        heldListener.Stop();

        using var startCts = new CancellationTokenSource(StartupTimeout);
        var startTask = transport.Start("rmq", startCts.Token);

        // Wait until transport has genuinely attempted and retried while broker is down.
        await retriedAtLeastTwice.Task.WaitAsync(TimeSpan.FromSeconds(15));
        Assert.False(startTask.IsCompleted);

        await using var container = await StartDedicatedContainerOnFixedPortWithRetryAsync(fixedPort, heldPortListener: null);

        await startTask.WaitAsync(RecoveryTimeout);

        var res = await transport.Publisher.Publish(CreateEnvelope(UniqueName("evt.retryok"), 1, "m1"));
        Assert.True(res.Confirmed);

        await transport.Stop();
    }

    [Fact]
    public async Task Start_BrokerDown_CancellationThrowsOce()
    {
        var unusedPort = RabbitMqContainerFixture.ReserveFreePort();
        var uri = $"amqp://{RabbitMqContainerFixture.DefaultUsername}:{RabbitMqContainerFixture.DefaultPassword}@127.0.0.1:{unusedPort}/";

        var attempted = NewTcs();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(100);
        transport.TestHooks = new RabbitMqTestHooks
        {
            OnConnectAttempt = _ => attempted.TrySetResult(),
        };

        using var cts = new CancellationTokenSource();
        var startTask = transport.Start("rmq", cts.Token);

        await attempted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => startTask.WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task Start_BackgroundMode_HostStartsWithoutBroker()
    {
        var fixedPort = RabbitMqContainerFixture.ReserveFreePort();
        var uri = $"amqp://{RabbitMqContainerFixture.DefaultUsername}:{RabbitMqContainerFixture.DefaultPassword}@127.0.0.1:{fixedPort}/";

        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        transport.StartupConnectMode = StartupConnectMode.Background;
        transport.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(150);

        // Must return immediately even though no broker is running on fixedPort.
        await transport.Start("rmq").WaitAsync(TimeSpan.FromSeconds(5));

        var contract = new MessageContractId(UniqueName("evt.bg"), 1);
        var epName = UniqueName("bg-ep");
        var ep = new EndpointDefinition(epName, "rmq", [contract], null, 1, true);
        await transport.Provisioner.Provision(ep);

        var received = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            received.TrySetResult();
            return Task.CompletedTask;
        });
        await consumer.Start();

        // Publish and send while disconnected must fail with TransportUnavailableException (no URI/credentials leaked).
        var pubEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, "while-down")));
        Assert.DoesNotContain("amqp://", pubEx.ToString(), StringComparison.OrdinalIgnoreCase);

        var sendEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, "while-down-send"), epName));
        Assert.DoesNotContain("amqp://", sendEx.ToString(), StringComparison.OrdinalIgnoreCase);

        // Bring up broker on fixedPort; background loop connects, provisions, attaches consumer.
        await using var container = await StartDedicatedContainerOnFixedPortWithRetryAsync(fixedPort, heldPortListener: null);

        using var deadline = new CancellationTokenSource(RecoveryTimeout);
        while (!received.Task.IsCompleted)
        {
            deadline.Token.ThrowIfCancellationRequested();
            try
            {
                var res = await transport.Publisher.Send(CreateEnvelope(contract.Name, contract.Version, "after-up"), epName, deadline.Token);
                if (res.Confirmed && res.Routed)
                {
                    break;
                }
            }
            catch (Exception) when (!deadline.Token.IsCancellationRequested)
            {
                await Task.Delay(150, deadline.Token);
            }
        }

        await received.Task.WaitAsync(RecoveryTimeout);
        await transport.Stop();
    }

    [Fact]
    public async Task AutomaticRecovery_False_ConnectionLoss_FaultsTransport()
    {
        await using var container = await StartDedicatedContainerAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger).ConnectionString(container.GetConnectionString());
        transport.AutomaticRecovery = false;
        await transport.Start("rmq");

        var execResult = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "fault-test"]);
        Assert.Equal(0, execResult.ExitCode);

        // Wait event-driven via TCS on CapturingLogger (no 50ms sleep poll) for Critical fault log.
        await logger.WaitForEntryAsync(e => e.Level == LogLevel.Critical, TimeSpan.FromSeconds(15));

        var faultPubEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Publish(CreateEnvelope(UniqueName("evt.fault"), 1, "f1")));
        Assert.DoesNotContain("amqp://", faultPubEx.ToString(), StringComparison.OrdinalIgnoreCase);

        var faultSendEx = await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Send(CreateEnvelope(UniqueName("cmd.fault"), 1, "f2"), UniqueName("fault-ep")));
        Assert.DoesNotContain("amqp://", faultSendEx.ToString(), StringComparison.OrdinalIgnoreCase);

        await transport.Stop();
    }
}
