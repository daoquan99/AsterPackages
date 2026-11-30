namespace Aster.Messaging;

/// <summary>
/// Immediate in-process exponential backoff retry policy with configurable jitter.
/// </summary>
/// <remarks>
/// The delay after failed attempt <c>k</c> is <c>min(MaxDelay, InitialDelay * BackoffFactor^(k-1))</c> scaled by
/// <c>1 + JitterFactor * (2u - 1)</c> with <c>u</c> uniformly distributed in <c>[0, 1)</c>, clamped to <c>[0, MaxDelay]</c>.
/// Once <c>k</c> reaches <see cref="RetryPolicyOptions.MaxAttempts"/> the policy stops retrying.
/// The option values are captured when the policy is constructed; later changes to the options instance have no effect.
/// </remarks>
public sealed class ExponentialBackoffRetryPolicy : IRetryPolicy
{
    private readonly int _maxAttempts;
    private readonly double _initialDelayTicks;
    private readonly double _maxDelayTicks;
    private readonly double _backoffFactor;
    private readonly double _jitterFactor;

    /// <summary>
    /// Initializes a new instance of the <see cref="ExponentialBackoffRetryPolicy"/> class.
    /// </summary>
    /// <param name="options">The retry policy configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="options"/> contains values outside the documented ranges.</exception>
    public ExponentialBackoffRetryPolicy(RetryPolicyOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var errors = new List<string>();
        ReliabilityValidation.ValidateRetryOptions(options, "RetryPolicyOptions", errors);
        if (errors.Count > 0)
        {
            throw new ArgumentException(string.Join(" ", errors), nameof(options));
        }

        _maxAttempts = options.MaxAttempts;
        _initialDelayTicks = options.InitialDelay.Ticks;
        _maxDelayTicks = options.MaxDelay.Ticks;
        _backoffFactor = options.BackoffFactor;
        _jitterFactor = options.JitterFactor;
        AttemptTimeout = options.AttemptTimeout;
        Options = new RetryPolicyOptions
        {
            MaxAttempts = options.MaxAttempts,
            InitialDelay = options.InitialDelay,
            MaxDelay = options.MaxDelay,
            BackoffFactor = options.BackoffFactor,
            JitterFactor = options.JitterFactor,
            AttemptTimeout = options.AttemptTimeout,
        };
    }

    /// <summary>Snapshot of the options captured at construction (used for static MaxRetryBudget validation).</summary>
    internal RetryPolicyOptions Options { get; }

    internal Func<double> JitterSource { get; set; } = static () => Random.Shared.NextDouble();

    internal TimeSpan? AttemptTimeout { get; }

    internal int MaxAttempts => _maxAttempts;

    /// <inheritdoc />
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="failedAttempt"/> is less than 1.</exception>
    public TimeSpan? GetRetryDelay(int failedAttempt, Exception exception)
    {
        if (failedAttempt < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(failedAttempt), failedAttempt, "The failed attempt number must be at least 1.");
        }

        if (failedAttempt >= _maxAttempts)
        {
            return null;
        }

        var baseTicks = Math.Min(_maxDelayTicks, _initialDelayTicks * Math.Pow(_backoffFactor, failedAttempt - 1));
        var u = JitterSource();
        var jittered = baseTicks * (1.0 + (_jitterFactor * ((2.0 * u) - 1.0)));
        if (double.IsNaN(jittered) || jittered < 0)
        {
            jittered = 0;
        }

        if (jittered > _maxDelayTicks)
        {
            jittered = _maxDelayTicks;
        }

        return TimeSpan.FromTicks((long)Math.Round(jittered, MidpointRounding.AwayFromZero));
    }
}
