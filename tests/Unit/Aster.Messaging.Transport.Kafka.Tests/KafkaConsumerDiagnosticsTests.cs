using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka.Tests;

public sealed class KafkaConsumerDiagnosticsTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Consumer_Stop_ResetsPollThreadId_EvenWhenExitDiagnosticsLoggerThrows()
    {
        var logger = new ThrowingOnEventIdLogger<KafkaTransport>(targetEventId: 2421);
        var ports = new FakeKafkaPortFactory();

        await using var transport = new KafkaTransport(logger)
            .BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition(
            "orders",
            "kafka",
            [new MessageContractId("orders.created", 1)],
            null,
            1,
            null);
        await transport.Provisioner.Provision(ep);

        await using var consumer = (KafkaTransportConsumer)transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        // Wait briefly until PollLoopEntry sets _pollThreadId to the poll thread's managed id.
        var deadline = DateTime.UtcNow + SafetyTimeout;
        while (consumer.PollThreadIdForTest == -1 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(10);
        }

        Assert.NotEqual(-1, consumer.PollThreadIdForTest);

        await consumer.Stop();

        Assert.True(logger.ThrewOnTargetEventId);
        Assert.Equal(-1, consumer.PollThreadIdForTest);

        await transport.Stop();
    }

    private sealed class ThrowingOnEventIdLogger<T>(int targetEventId) : ILogger<T>
    {
        public bool ThrewOnTargetEventId { get; private set; }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Debug;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (eventId.Id == targetEventId)
            {
                ThrewOnTargetEventId = true;
                throw new InvalidOperationException("Simulated logger failure during poll loop exit.");
            }
        }
    }
}
