using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// Internal test hooks (tech-design-p4-p5 §6.5) for deterministic failure-injection in integration tests.
/// </summary>
internal sealed class RabbitMqTestHooks
{
    public Func<ConnectionFactory, CancellationToken, Task<IConnection>>? CreateConnectionOverride { get; set; }

    public Func<TransportMessage, Task>? AfterHandlerBeforeAck { get; set; }

    public Func<Task>? BeforeDeadLetterPublish { get; set; }

    public Func<CancellationToken, Task>? BeforeBasicPublish { get; set; }

    public Action<int>? OnConnectAttempt { get; set; }

    public Func<string, Task>? AfterBasicConsume { get; set; }

    public Action<TransportMessage>? BeforeHandlerInvoke { get; set; }

    public Func<Task>? BeforeReplyEndpointRedeclare { get; set; }

    public Action? OnReplyConsumerAttached { get; set; }

    public Action? BeforeBatchAcquireSlot { get; set; }
}
