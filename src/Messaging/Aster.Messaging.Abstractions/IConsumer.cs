namespace Aster.Messaging;

/// <summary>
/// Handles messages of type <typeparamref name="TMessage"/> delivered to a messaging endpoint.
/// Delivery is at-least-once (not exactly-once); consumer implementations must be idempotent.
/// </summary>
/// <typeparam name="TMessage">The message contract CLR type.</typeparam>
public interface IConsumer<TMessage>
{
    /// <summary>
    /// Processes a single delivered message within an isolated dependency injection scope.
    /// </summary>
    /// <param name="context">The consume context containing the message, envelope metadata, and contextual publish/send endpoints.</param>
    /// <returns>A task that represents the asynchronous consume operation.</returns>
    Task Consume(ConsumeContext<TMessage> context);
}
