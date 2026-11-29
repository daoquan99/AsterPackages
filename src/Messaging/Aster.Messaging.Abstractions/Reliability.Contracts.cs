namespace Aster.Messaging;

/// <summary>
/// Classifies a consumer failure as transient (eligible for retry/redelivery) or permanent (immediately dead-lettered).
/// </summary>
public enum ErrorDisposition
{
    /// <summary>
    /// The error may succeed if retried or redelivered later.
    /// </summary>
    Transient = 0,

    /// <summary>
    /// The error is non-recoverable and must be dead-lettered without retry.
    /// </summary>
    Permanent = 1,
}

/// <summary>
/// Classifies exceptions thrown during message consumption into <see cref="ErrorDisposition.Transient"/> or <see cref="ErrorDisposition.Permanent"/>.
/// </summary>
public interface IErrorClassifier
{
    /// <summary>
    /// Classifies the specified exception.
    /// </summary>
    /// <param name="exception">The exception thrown by a consumer or middleware.</param>
    /// <returns>The disposition determining whether retry/redelivery may proceed.</returns>
    ErrorDisposition Classify(Exception exception);
}

/// <summary>
/// Determines immediate in-process retry delays after transient consumption failures.
/// </summary>
public interface IRetryPolicy
{
    /// <summary>
    /// Returns the delay before the next immediate retry attempt, or <see langword="null"/> to stop retrying immediately.
    /// </summary>
    /// <param name="failedAttempt">The 1-based attempt number that just failed.</param>
    /// <param name="exception">The transient exception that caused the failure.</param>
    /// <returns>The delay before the next attempt, or <see langword="null"/> to stop immediate retries.</returns>
    TimeSpan? GetRetryDelay(int failedAttempt, Exception exception);
}

/// <summary>
/// Determines delayed broker/transport redelivery intervals after immediate retries are exhausted.
/// </summary>
public interface IRedeliveryPolicy
{
    /// <summary>
    /// Gets the finite, strictly ascending set of delay intervals declared in transport topology during provisioning.
    /// </summary>
    IReadOnlyList<TimeSpan> Intervals { get; }

    /// <summary>
    /// Returns the next delayed redelivery interval from <see cref="Intervals"/>, or <see langword="null"/> to dead-letter the message.
    /// </summary>
    /// <param name="redeliveryCount">The number of delayed redeliveries already performed (0 on initial delivery).</param>
    /// <param name="exception">The exception that triggered redelivery evaluation.</param>
    /// <returns>A value present in <see cref="Intervals"/>, or <see langword="null"/> to dead-letter.</returns>
    TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception);
}

/// <summary>
/// Configuration options for immediate in-process exponential backoff retries.
/// </summary>
public sealed class RetryPolicyOptions
{
    /// <summary>
    /// Gets or sets the total maximum number of attempts (including the initial attempt). Range: 1 to 10. Defaults to 1 (retries disabled).
    /// </summary>
    public int MaxAttempts { get; set; } = 1;

    /// <summary>
    /// Gets or sets the initial backoff delay before the second attempt. Range: 0 to 30 seconds. Defaults to 100 ms.
    /// </summary>
    public TimeSpan InitialDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Gets or sets the maximum immediate retry delay. Must be at least <see cref="InitialDelay"/> and at most 30 seconds. Defaults to 1 second.
    /// </summary>
    public TimeSpan MaxDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Gets or sets the exponential growth multiplier per retry. Range: 1.0 to 10.0. Defaults to 2.0.
    /// </summary>
    public double BackoffFactor { get; set; } = 2.0;

    /// <summary>
    /// Gets or sets the symmetric jitter fraction applied to computed delays. Range: 0.0 to 1.0. Defaults to 0.2.
    /// </summary>
    public double JitterFactor { get; set; } = 0.2;

    /// <summary>
    /// Gets or sets an optional per-attempt timeout enforced via a linked cancellation token. Range when set: 100 ms to 10 minutes.
    /// </summary>
    public TimeSpan? AttemptTimeout { get; set; }
}

/// <summary>
/// Configuration options for delayed redelivery intervals.
/// </summary>
public sealed class RedeliveryPolicyOptions
{
    /// <summary>
    /// Gets the ordered list of strictly ascending delayed redelivery intervals (empty disables delayed redelivery; up to 10 intervals, each 1 s to 24 h, whole milliseconds).
    /// </summary>
    public IList<TimeSpan> Intervals { get; } = new List<TimeSpan>();
}

/// <summary>
/// Configuration options controlling metadata recorded when dead-lettering messages.
/// </summary>
public sealed class DeadLetterOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether the exception CLR type name is recorded on dead-lettered messages.
    /// Exception messages and stack traces are never recorded. Defaults to <see langword="true"/>.
    /// </summary>
    public bool RecordExceptionType { get; set; } = true;
}

/// <summary>
/// Describes why a message was routed to a dead-letter destination.
/// </summary>
public enum DeadLetterReason
{
    /// <summary>
    /// The message envelope or payload failed validation or deserialization.
    /// </summary>
    Rejected = 0,

    /// <summary>
    /// Consumption failed with a permanent exception.
    /// </summary>
    PermanentFailure = 1,

    /// <summary>
    /// All immediate retries and delayed redelivery attempts were exhausted.
    /// </summary>
    RetriesExhausted = 2,

    /// <summary>
    /// Scheduling a delayed redelivery copy on the transport failed.
    /// </summary>
    RedeliveryFailed = 3,
}

/// <summary>
/// Safe diagnostic metadata supplied to <see cref="IDeadLetterObserver"/> instances when a message is dead-lettered.
/// Never contains message payload or user headers.
/// </summary>
/// <param name="TransportName">The registered logical transport name.</param>
/// <param name="EndpointName">The endpoint receiving the message.</param>
/// <param name="MessageId">The message identifier.</param>
/// <param name="Contract">The versioned message contract identifier.</param>
/// <param name="Reason">The reason the message is being dead-lettered.</param>
/// <param name="ExceptionType">The full CLR type name of the failure exception when enabled, or <see langword="null"/>.</param>
/// <param name="Attempts">The number of immediate attempts executed during this delivery.</param>
/// <param name="RedeliveryCount">The number of delayed redeliveries previously performed.</param>
public sealed record DeadLetterContext(
    string TransportName,
    string EndpointName,
    string MessageId,
    MessageContractId Contract,
    DeadLetterReason Reason,
    string? ExceptionType,
    int Attempts,
    int RedeliveryCount);

/// <summary>
/// Observes dead-letter events emitted by the ASTER Messaging runtime.
/// Observer exceptions are logged and swallowed so dead-lettering is never blocked.
/// </summary>
public interface IDeadLetterObserver
{
    /// <summary>
    /// Invoked before the runtime signals the transport to dead-letter a message.
    /// </summary>
    /// <param name="context">Safe dead-letter metadata without payload or secrets.</param>
    /// <param name="cancellationToken">A token bounded by shutdown and per-observer timeout.</param>
    /// <returns>A task representing the asynchronous notification.</returns>
    Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken);
}

/// <summary>
/// Describes delivery, delayed redelivery, and immediate attempt counts for a consume invocation.
/// </summary>
/// <param name="DeliveryCount">The 1-based transport delivery count.</param>
/// <param name="RedeliveryCount">The 0-based count of delayed redeliveries already performed.</param>
/// <param name="Attempt">The 1-based immediate in-process retry attempt within this delivery.</param>
public readonly record struct DeliveryInfo(int DeliveryCount, int RedeliveryCount, int Attempt);

/// <summary>
/// Reserved ASTER messaging wire header names managed by the runtime and transport adapters.
/// </summary>
public static class AsterHeaders
{
    /// <summary>
    /// Reserved wire header carrying the temporary reply endpoint address for request/reply.
    /// </summary>
    public const string ReplyTo = "aster-reply-to";

    /// <summary>
    /// Reserved wire header correlating a response message to the originating request message ID.
    /// </summary>
    public const string InReplyTo = "aster-in-reply-to";

    /// <summary>
    /// Reserved transport-owned wire header tracking the delayed redelivery count.
    /// </summary>
    public const string RedeliveryCount = "aster-redelivery-count";

    /// <summary>
    /// Reserved wire header recording the dead-letter reason code on dead-letter copies.
    /// </summary>
    public const string DeadLetterReason = "aster-dead-letter-reason";

    /// <summary>
    /// Reserved wire header recording the failure exception CLR type name on dead-letter copies.
    /// </summary>
    public const string ExceptionType = "aster-exception-type";

    /// <summary>
    /// Reserved wire header recording the originating endpoint name on dead-letter copies.
    /// </summary>
    public const string OriginalEndpoint = "aster-original-endpoint";

    /// <summary>
    /// Reserved wire header indicating that a reduced dead-letter copy was written with an empty body because the full message could not be produced to the dead-letter topic.
    /// </summary>
    public const string DeadLetterBodyDropped = "aster-dlq-body-dropped";
}
