namespace Aster.Messaging.Transport.InMemory;

/// <summary>
/// Represents a message captured in the in-memory dead-letter store after rejection or consumer failure.
/// Exception messages are intentionally omitted to avoid leaking sensitive payload fragments.
/// </summary>
/// <param name="Message">The transport message that was dead-lettered.</param>
/// <param name="Reason">Fixed dead-letter reason code (<c>"rejected"</c> or <c>"consumer-faulted"</c>).</param>
/// <param name="ExceptionType">The full CLR type name of the exception that caused dead-lettering, if any.</param>
public sealed record DeadLetteredMessage(TransportMessage Message, string Reason, string? ExceptionType);
