namespace Aster.Messaging;

/// <summary>
/// Immediate in-process exponential backoff retry policy with configurable jitter.
/// </summary>
public sealed class ExponentialBackoffRetryPolicy : IRetryPolicy
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ExponentialBackoffRetryPolicy"/> class.
    /// </summary>
    /// <param name="options">The retry policy configuration options.</param>
    public ExponentialBackoffRetryPolicy(RetryPolicyOptions options)
    {
        _ = options;
        throw new NotImplementedException("Planned: w1-runtime");
    }

    internal Func<double> JitterSource { get; set; } = static () => Random.Shared.NextDouble();

    /// <inheritdoc />
    public TimeSpan? GetRetryDelay(int failedAttempt, Exception exception) =>
        throw new NotImplementedException("Planned: w1-runtime");
}
