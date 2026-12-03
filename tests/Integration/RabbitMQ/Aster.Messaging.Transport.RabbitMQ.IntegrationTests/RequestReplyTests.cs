using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Text;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RequestReplyTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    [AsterMessage("rmq.rr.ping", 1)]
    public sealed record Ping(string Id, string? Tag = null);

    [AsterMessage("rmq.rr.pong", 1)]
    public sealed record Pong(string Id, string? Tag = null);

    private sealed class PingResponder(Func<ConsumeContext<Ping>, Task> behavior) : IConsumer<Ping>
    {
        public Task Consume(ConsumeContext<Ping> context) => behavior(context);
    }

    private sealed class PaymentsObserver(ConcurrentQueue<MessageEnvelope> received, TaskCompletionSource sentinelDone)
        : IConsumer<Pong>, IConsumer<Ping>
    {
        public Task Consume(ConsumeContext<Pong> context)
        {
            received.Enqueue(context.Envelope);
            return Task.CompletedTask;
        }

        public Task Consume(ConsumeContext<Ping> context)
        {
            if (context.Message.Id == "sentinel")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        }
    }

    private static TaskCompletionSource Completion() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact]
    public async Task GetResponse_Roundtrip_And_ReplyQueue_ExclusiveAutoDelete_RemovedOnStop()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var endpointName = "rr-svc-" + Guid.NewGuid().ToString("N");
        RabbitMqTransport? transport = null;
        string? observedReplyTo = null;

        var services = new ServiceCollection();
        services.AddSingleton<Func<ConsumeContext<Ping>, Task>>(ctx =>
        {
            observedReplyTo = ctx.Envelope.MessageId;
            return ctx.Respond(new Pong(ctx.Message.Id, "ok"), ctx.CancellationToken);
        });
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(uri);
                transport = t;
            });
            m.AddConsumer<PingResponder>();
            m.ConfigureEndpoint<PingResponder>(e => e.Name = endpointName);
            m.AddRequestClient<Ping, Pong>(o => o.Destination = endpointName);
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        string? replyQueueName = null;
        try
        {
            var topology = provider.GetRequiredService<IMessagingTopology>();
            Assert.DoesNotContain(topology.Endpoints, e => e.Temporary || e.Name.StartsWith("aster.reply.", StringComparison.Ordinal));

            var busState = provider.GetRequiredService<IMessageBusState>();
            Assert.Equal(TransportHealthStatus.Healthy, busState.GetTransportHealth("rmq").Status);

            var client = provider.GetRequiredService<IRequestClient<Ping, Pong>>();
            var response = await client.GetResponse(new Ping("42"));
            Assert.Equal("42", response.Id);
            Assert.Equal("ok", response.Tag);
            Assert.NotNull(observedReplyTo);

            // Inspect queues via RabbitMQ Management API to verify temporary reply queue properties.
            using var queuesResp = await fixture.ManagementClient.GetAsync($"queues/{Uri.EscapeDataString(vhost)}");
            queuesResp.EnsureSuccessStatusCode();
            var queuesJson = await queuesResp.Content.ReadAsStringAsync();
            using var doc = System.Text.Json.JsonDocument.Parse(queuesJson);
            var replyQueue = doc.RootElement.EnumerateArray()
                .Single(q => q.GetProperty("name").GetString()!.StartsWith("aster.reply.", StringComparison.Ordinal));
            replyQueueName = replyQueue.GetProperty("name").GetString();
            Assert.False(replyQueue.GetProperty("durable").GetBoolean());
            Assert.True(replyQueue.GetProperty("exclusive").GetBoolean());
            Assert.True(replyQueue.GetProperty("auto_delete").GetBoolean());
            Assert.Equal("classic", replyQueue.GetProperty("type").GetString());
        }
        finally
        {
            foreach (var h in hosted.Reverse())
            {
                await h.StopAsync(CancellationToken.None);
            }
        }

        Assert.NotNull(transport);
        Assert.NotNull(replyQueueName);
        using var afterStop = await fixture.ManagementClient.GetAsync(
            $"queues/{Uri.EscapeDataString(vhost)}/{Uri.EscapeDataString(replyQueueName!)}");
        Assert.Equal(HttpStatusCode.NotFound, afterStop.StatusCode);
    }

    [Fact]
    public async Task Respond_ForeignReplyTo_Throws_NothingSent_ToPayments()
    {
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var svcEndpoint = "rr-svc-" + Guid.NewGuid().ToString("N");
        var paymentsReceived = new ConcurrentQueue<MessageEnvelope>();
        var sentinelDone = Completion();
        var consumerDone = Completion();
        Exception? respondError = null;
        RabbitMqTransport? transport = null;
        var logger = new CapturingLogger<RequestReplyTests>();

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(new SingleLoggerProvider(logger)));
        services.AddSingleton(paymentsReceived);
        services.AddSingleton(sentinelDone);
        services.AddSingleton<Func<ConsumeContext<Ping>, Task>>(async ctx =>
        {
            try
            {
                await ctx.Respond(new Pong("hacked"), ctx.CancellationToken);
            }
            catch (Exception ex)
            {
                respondError = ex;
            }
            finally
            {
                consumerDone.TrySetResult();
            }
        });
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(uri);
                transport = t;
            });
            m.AddConsumer<PingResponder>();
            m.ConfigureEndpoint<PingResponder>(e => e.Name = svcEndpoint);
            m.AddConsumer<PaymentsObserver>();
            m.ConfigureEndpoint<PaymentsObserver>(e =>
            {
                e.Name = "payments";
                e.ConcurrentMessageLimit = 1;
            });
            m.AddMessageContract<Pong>();
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        try
        {
            var env = provider.GetRequiredService<IMessageEnvelopeFactory>().Create(new Ping("forged"));
            var forgedEnv = env with
            {
                Headers = new Dictionary<string, string>(env.Headers, StringComparer.Ordinal)
                {
                    [AsterHeaders.ReplyTo] = "payments",
                },
            };

            await transport!.Publisher.Send(forgedEnv, svcEndpoint);
            await consumerDone.Task.WaitAsync(SafetyTimeout);

            var paymentsSender = await provider.GetRequiredService<ISendEndpointProvider>()
                .GetSendEndpoint(new EndpointAddress("payments"));
            await paymentsSender.Send(new Ping("sentinel"));
            await sentinelDone.Task.WaitAsync(SafetyTimeout);

            Assert.IsType<InvalidOperationException>(respondError);
            Assert.Empty(paymentsReceived);
            var warn = await logger.WaitForEntryAsync(e => e.EventId.Id == 2704, SafetyTimeout);
            Assert.DoesNotContain("payments", warn.Message, StringComparison.Ordinal);
        }
        finally
        {
            foreach (var h in hosted.Reverse())
            {
                await h.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task Respond_ReplyQueueGone_RequestAcked_FailureCounted()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var svcEndpoint = "rr-svc-" + Guid.NewGuid().ToString("N");
        var logger = new CapturingLogger<RequestReplyTests>();
        var requestReceived = Completion();
        var allowRespond = Completion();
        var sentinelDone = Completion();

        var responderServices = new ServiceCollection();
        responderServices.AddLogging(b => b.AddProvider(new SingleLoggerProvider(logger)));
        responderServices.AddSingleton<Func<ConsumeContext<Ping>, Task>>(async ctx =>
        {
            if (ctx.Message.Id == "sentinel")
            {
                sentinelDone.TrySetResult();
                return;
            }

            requestReceived.TrySetResult();
            await allowRespond.Task.WaitAsync(SafetyTimeout);
            await ctx.Respond(new Pong(ctx.Message.Id), ctx.CancellationToken);
        });
        responderServices.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t => t.ConnectionString(uri));
            m.AddConsumer<PingResponder>();
            m.ConfigureEndpoint<PingResponder>(e => e.Name = svcEndpoint);
            m.AddMessageContract<Pong>();
        });

        var clientServices = new ServiceCollection();
        clientServices.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t => t.ConnectionString(uri));
            m.AddRequestClient<Ping, Pong>(o => o.Destination = svcEndpoint);
        });

        await using var responderProvider = responderServices.BuildServiceProvider();
        await using var clientProvider = clientServices.BuildServiceProvider();
        var responderHosted = responderProvider.GetServices<IHostedService>().ToArray();
        var clientHosted = clientProvider.GetServices<IHostedService>().ToArray();
        foreach (var h in responderHosted) await h.StartAsync(CancellationToken.None);
        foreach (var h in clientHosted) await h.StartAsync(CancellationToken.None);

        try
        {
            var client = clientProvider.GetRequiredService<IRequestClient<Ping, Pong>>();
            var reqTask = client.GetResponse(new Ping("gone"), new RequestOptions { Timeout = TimeSpan.FromSeconds(5) });
            await requestReceived.Task.WaitAsync(SafetyTimeout);

            // Stop the client host so its exclusive auto-delete reply queue is removed from the broker.
            foreach (var h in clientHosted.Reverse()) await h.StopAsync(CancellationToken.None);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reqTask);

            allowRespond.TrySetResult();
            var warn = await logger.WaitForEntryAsync(e => e.EventId.Id == 2703, SafetyTimeout);
            Assert.Equal(LogLevel.Warning, warn.Level);

            // Request must be ACKed (not dead-lettered). Flush single-concurrency endpoint with a sentinel.
            var sender = await responderProvider.GetRequiredService<ISendEndpointProvider>()
                .GetSendEndpoint(new EndpointAddress(svcEndpoint));
            await sender.Send(new Ping("sentinel"));
            await sentinelDone.Task.WaitAsync(SafetyTimeout);

            var dlqItems = await responderProvider.GetRequiredService<IDeadLetterAdmin>()
                .Inspect("rmq", svcEndpoint, 10);
            Assert.Empty(dlqItems);

            var dlqInfo = await fixture.GetQueueInfoAsync(vhost, svcEndpoint + ".dead-letter");
            if (dlqInfo.RootElement.TryGetProperty("messages", out var dlqMessages))
            {
                Assert.Equal(0, dlqMessages.GetInt32());
            }
        }
        finally
        {
            allowRespond.TrySetResult();
            foreach (var h in responderHosted.Reverse()) await h.StopAsync(CancellationToken.None);
        }
    }

    private sealed class SingleLoggerProvider(ILogger logger) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => logger;

        public void Dispose()
        {
        }
    }
}

[Collection(RabbitMqDisruptiveFixtures.Name)]
public sealed class RequestReplyDisruptiveTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(45);

    private static TaskCompletionSource Completion() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact]
    [Trait("Category", "Disruptive")]
    public async Task RequestReply_AfterCloseAllConnections_Works()
    {
        await using var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .Build();
        using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await container.StartAsync(startup.Token);
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), null, startup.Token);

        var svcEndpoint = "rr-rec-" + Guid.NewGuid().ToString("N");
        var reattached = Completion();
        var recovering = 0;

        var services = new ServiceCollection();
        services.AddSingleton<Func<ConsumeContext<RequestReplyTests.Ping>, Task>>(ctx =>
            ctx.Respond(new RequestReplyTests.Pong(ctx.Message.Id), ctx.CancellationToken));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(container.GetConnectionString());
                t.AutomaticRecovery = true;
                t.TestHooks = new RabbitMqTestHooks
                {
                    OnReplyConsumerAttached = () =>
                    {
                        if (Volatile.Read(ref recovering) != 0)
                        {
                            reattached.TrySetResult();
                        }
                    },
                };
            });
            m.AddConsumer<PingHandler>();
            m.ConfigureEndpoint<PingHandler>(e => e.Name = svcEndpoint);
            m.AddRequestClient<RequestReplyTests.Ping, RequestReplyTests.Pong>(o => o.Destination = svcEndpoint);
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted) await h.StartAsync(CancellationToken.None);

        try
        {
            var client = provider.GetRequiredService<IRequestClient<RequestReplyTests.Ping, RequestReplyTests.Pong>>();
            var before = await client.GetResponse(new RequestReplyTests.Ping("before"));
            Assert.Equal("before", before.Id);

            Volatile.Write(ref recovering, 1);
            var closed = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "rr-auto-recovery"]);
            Assert.Equal(0, closed.ExitCode);

            await reattached.Task.WaitAsync(SafetyTimeout);
            var after = await client.GetResponse(new RequestReplyTests.Ping("after"));
            Assert.Equal("after", after.Id);
        }
        finally
        {
            foreach (var h in hosted.Reverse()) await h.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    [Trait("Category", "Disruptive")]
    public async Task RequestReply_AutoRecoveryFalse_ConnectionLost_FailsFast_TransportUnavailable()
    {
        await using var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .Build();
        using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await container.StartAsync(startup.Token);
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), null, startup.Token);

        var svcEndpoint = "rr-norec-" + Guid.NewGuid().ToString("N");
        var holdResponder = Completion();
        var enteredResponder = Completion();

        var responderServices = new ServiceCollection();
        responderServices.AddSingleton<Func<ConsumeContext<RequestReplyTests.Ping>, Task>>(async ctx =>
        {
            enteredResponder.TrySetResult();
            await holdResponder.Task.WaitAsync(SafetyTimeout);
            await ctx.Respond(new RequestReplyTests.Pong(ctx.Message.Id), ctx.CancellationToken);
        });
        responderServices.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t => t.ConnectionString(container.GetConnectionString()));
            m.AddConsumer<PingHandler>();
            m.ConfigureEndpoint<PingHandler>(e => e.Name = svcEndpoint);
            m.AddMessageContract<RequestReplyTests.Pong>();
        });

        var clientServices = new ServiceCollection();
        clientServices.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(container.GetConnectionString());
                t.AutomaticRecovery = false;
            });
            m.AddRequestClient<RequestReplyTests.Ping, RequestReplyTests.Pong>(o =>
            {
                o.Destination = svcEndpoint;
                o.DefaultTimeout = TimeSpan.FromSeconds(30);
            });
        });

        await using var responderProvider = responderServices.BuildServiceProvider();
        await using var clientProvider = clientServices.BuildServiceProvider();
        var responderHosted = responderProvider.GetServices<IHostedService>().ToArray();
        var clientHosted = clientProvider.GetServices<IHostedService>().ToArray();
        foreach (var h in responderHosted) await h.StartAsync(CancellationToken.None);
        foreach (var h in clientHosted) await h.StartAsync(CancellationToken.None);

        try
        {
            var client = clientProvider.GetRequiredService<IRequestClient<RequestReplyTests.Ping, RequestReplyTests.Pong>>();
            var inFlight = client.GetResponse(new RequestReplyTests.Ping("in-flight"), new RequestOptions { Timeout = TimeSpan.FromSeconds(30) });
            await enteredResponder.Task.WaitAsync(SafetyTimeout);

            var closed = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "rr-no-recovery"]);
            Assert.Equal(0, closed.ExitCode);

            // Both the already-waiting pending request and a fresh request fail fast with TransportUnavailableException.
            await Assert.ThrowsAsync<TransportUnavailableException>(() => inFlight.WaitAsync(TimeSpan.FromSeconds(10)));
            await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                client.GetResponse(new RequestReplyTests.Ping("after-fault"), new RequestOptions { Timeout = TimeSpan.FromSeconds(30) })
                    .WaitAsync(TimeSpan.FromSeconds(10)));

            var busState = clientProvider.GetRequiredService<IMessageBusState>();
            var health = busState.GetTransportHealth("rmq");
            Assert.Equal(TransportHealthStatus.Unhealthy, health.Status);
            Assert.Equal("transport-faulted", health.Description);
        }
        finally
        {
            holdResponder.TrySetResult();
            foreach (var h in clientHosted.Reverse()) await h.StopAsync(CancellationToken.None);
            foreach (var h in responderHosted.Reverse()) await h.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    [Trait("Category", "Disruptive")]
    public async Task ReplyConsumerDetached_HealthDegraded()
    {
        await using var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .WithPortBinding(15672, assignRandomHostPort: true)
            .Build();
        using var startup = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await container.StartAsync(startup.Token);
        using var managementClient = RabbitMqContainerFixture.CreateManagementClient(
            container.Hostname,
            container.GetMappedPublicPort(15672));
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), managementClient, startup.Token);

        var svcEndpoint = "rr-svc-" + Guid.NewGuid().ToString("N");
        var redeclareEntered = Completion();
        var releaseRedeclare = Completion();
        var reattached = Completion();
        var recovering = 0;
        RabbitMqTransport? transport = null;

        var services = new ServiceCollection();
        services.AddSingleton<Func<ConsumeContext<RequestReplyTests.Ping>, Task>>(ctx =>
            ctx.Respond(new RequestReplyTests.Pong(ctx.Message.Id), ctx.CancellationToken));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(container.GetConnectionString());
                t.TestHooks = new RabbitMqTestHooks
                {
                    BeforeReplyEndpointRedeclare = async () =>
                    {
                        if (Volatile.Read(ref recovering) != 0)
                        {
                            redeclareEntered.TrySetResult();
                            await releaseRedeclare.Task.WaitAsync(SafetyTimeout);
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
                transport = t;
            });
            m.AddConsumer<PingHandler>();
            m.ConfigureEndpoint<PingHandler>(e => e.Name = svcEndpoint);
            m.AddRequestClient<RequestReplyTests.Ping, RequestReplyTests.Pong>(o => o.Destination = svcEndpoint);
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted) await h.StartAsync(CancellationToken.None);

        try
        {
            var busState = provider.GetRequiredService<IMessageBusState>();
            Assert.Equal(TransportHealthStatus.Healthy, busState.GetTransportHealth("rmq").Status);

            using var queuesResp = await managementClient.GetAsync("queues/%2F");
            queuesResp.EnsureSuccessStatusCode();
            using var doc = System.Text.Json.JsonDocument.Parse(await queuesResp.Content.ReadAsStringAsync());
            var replyQueue = doc.RootElement.EnumerateArray()
                .Single(q => q.GetProperty("name").GetString()!.StartsWith("aster.reply.", StringComparison.Ordinal))
                .GetProperty("name").GetString()!;

            Volatile.Write(ref recovering, 1);
            try
            {
                var conn = transport!.TryGetOpenConsumerConnection()!;
                await using var ch = await conn.CreateChannelAsync();
                await ch.QueueDeleteAsync(replyQueue, ifUnused: false, ifEmpty: false);

                await redeclareEntered.Task.WaitAsync(SafetyTimeout);
                var degraded = busState.GetTransportHealth("rmq");
                Assert.Equal(TransportHealthStatus.Degraded, degraded.Status);
                Assert.Equal("reply-endpoint-detached", degraded.Description);
            }
            finally
            {
                releaseRedeclare.TrySetResult();
            }

            await reattached.Task.WaitAsync(SafetyTimeout);
            Assert.Equal(TransportHealthStatus.Healthy, busState.GetTransportHealth("rmq").Status);

            var client = provider.GetRequiredService<IRequestClient<RequestReplyTests.Ping, RequestReplyTests.Pong>>();
            var resp = await client.GetResponse(new RequestReplyTests.Ping("after-reattach"));
            Assert.Equal("after-reattach", resp.Id);
        }
        finally
        {
            releaseRedeclare.TrySetResult();
            foreach (var h in hosted.Reverse()) await h.StopAsync(CancellationToken.None);
        }
    }

    private sealed class PingHandler(Func<ConsumeContext<RequestReplyTests.Ping>, Task> behavior) : IConsumer<RequestReplyTests.Ping>
    {
        public Task Consume(ConsumeContext<RequestReplyTests.Ping> context) => behavior(context);
    }
}
