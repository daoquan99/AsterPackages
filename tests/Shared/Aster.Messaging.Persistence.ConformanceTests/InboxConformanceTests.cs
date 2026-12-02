using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for transactional inbox deduplication and rollback (tech-design-p10 §5.6).
/// </summary>
public abstract class InboxConformanceTests
{
    [AsterMessage("conformance.inbox-event", 1)]
    public sealed record ConformanceInboxEvent(string Key, bool ShouldFail = false);

    public sealed class ConformanceInboxState
    {
        private int _runs;
        private int _outerCompletions;

        public TaskCompletionSource FirstCompleted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SecondCompleted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Faulted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Runs => Volatile.Read(ref _runs);

        public void RecordConsumerRun() => Interlocked.Increment(ref _runs);

        public void RecordOuterCompletion()
        {
            var count = Interlocked.Increment(ref _outerCompletions);
            if (count == 1)
            {
                FirstCompleted.TrySetResult();
            }
            else if (count >= 2)
            {
                SecondCompleted.TrySetResult();
            }
        }
    }

    public sealed class ConformanceInboxConsumer(ConformanceInboxState state) : IConsumer<ConformanceInboxEvent>
    {
        public Task Consume(ConsumeContext<ConformanceInboxEvent> context)
        {
            state.RecordConsumerRun();
            if (context.Message.ShouldFail)
            {
                state.Faulted.TrySetResult();
                throw new InvalidOperationException("Conformance consumer failure");
            }

            return Task.CompletedTask;
        }
    }

    public sealed class ConformanceOuterMiddleware(ConformanceInboxState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next().ConfigureAwait(false);
            state.RecordOuterCompletion();
        }
    }

    protected abstract Task<IHost> CreateConsumeHostAsync(
        Type consumerType,
        Action<IServiceCollection>? configureServices = null,
        CancellationToken cancellationToken = default);

    protected abstract Task<int> ReadInboxCountAsync(
        string consumerName,
        string transportName,
        string messageId,
        CancellationToken cancellationToken = default);

    [Fact]
    public async Task Inbox_Duplicate_Suppressed()
    {
        var state = new ConformanceInboxState();
        using var host = await CreateConsumeHostAsync(
            typeof(ConformanceInboxConsumer),
            services =>
            {
                services.AddSingleton(state);
                services.AddAsterConsumeMiddleware<ConformanceOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
            });

        await host.StartAsync();
        try
        {
            var topology = host.Services.GetRequiredService<IMessagingTopology>();
            var endpoint = topology.Endpoints.Single();
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

            var messageId = $"conf-dup-{Guid.NewGuid():N}";
            await publisher.Publish(new ConformanceInboxEvent("k1"), new PublishOptions { MessageId = messageId });
            await state.FirstCompleted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await publisher.Publish(new ConformanceInboxEvent("k1"), new PublishOptions { MessageId = messageId });
            await state.SecondCompleted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, state.Runs);
            Assert.Equal(1, await ReadInboxCountAsync(endpoint.Name, endpoint.TransportName, messageId));

            var dlqAdmin = host.Services.GetService<IDeadLetterAdmin>();
            if (dlqAdmin is not null)
            {
                Assert.Empty(await dlqAdmin.Inspect(endpoint.TransportName, endpoint.Name, 10));
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_ConsumerFails_RolledBack()
    {
        var state = new ConformanceInboxState();
        using var host = await CreateConsumeHostAsync(
            typeof(ConformanceInboxConsumer),
            services =>
            {
                services.AddSingleton(state);
            });

        await host.StartAsync();
        try
        {
            var topology = host.Services.GetRequiredService<IMessagingTopology>();
            var endpoint = topology.Endpoints.Single();
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            var dlqAdmin = host.Services.GetRequiredService<IDeadLetterAdmin>();

            var messageId = $"conf-fail-{Guid.NewGuid():N}";
            await publisher.Publish(new ConformanceInboxEvent("k-fail", ShouldFail: true), new PublishOptions { MessageId = messageId });
            await state.Faulted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while ((await dlqAdmin.Inspect(endpoint.TransportName, endpoint.Name, 10)).Count == 0)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Timed out waiting for failed message to reach dead-letter queue.");
                }

                await Task.Delay(25);
            }

            Assert.Equal(1, state.Runs);
            Assert.Equal(0, await ReadInboxCountAsync(endpoint.Name, endpoint.TransportName, messageId));
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
