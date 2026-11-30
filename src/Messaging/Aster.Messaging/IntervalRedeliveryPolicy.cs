namespace Aster.Messaging;

/// <summary>
/// Delayed redelivery policy backed by an explicit finite ascending sequence of intervals.
/// </summary>
/// <remarks>
/// <see cref="GetRedeliveryDelay"/> returns <c>Intervals[redeliveryCount]</c> while intervals remain, otherwise
/// <see langword="null"/> (dead-letter). The intervals are captured when the policy is constructed.
/// </remarks>
public sealed class IntervalRedeliveryPolicy : IRedeliveryPolicy
{
    private readonly TimeSpan[] _intervals;

    /// <summary>
    /// Initializes a new instance of the <see cref="IntervalRedeliveryPolicy"/> class.
    /// </summary>
    /// <param name="options">The redelivery policy configuration options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="options"/> contains intervals outside the documented constraints.</exception>
    public IntervalRedeliveryPolicy(RedeliveryPolicyOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var errors = new List<string>();
        ReliabilityValidation.ValidateRedeliveryIntervals(options.Intervals, "RedeliveryPolicyOptions", errors);
        if (errors.Count > 0)
        {
            throw new ArgumentException(string.Join(" ", errors), nameof(options));
        }

        _intervals = options.Intervals.ToArray();
    }

    /// <inheritdoc />
    public IReadOnlyList<TimeSpan> Intervals => _intervals;

    /// <inheritdoc />
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="redeliveryCount"/> is negative.</exception>
    public TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception)
    {
        if (redeliveryCount < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(redeliveryCount), redeliveryCount, "The redelivery count cannot be negative.");
        }

        return redeliveryCount < _intervals.Length ? _intervals[redeliveryCount] : null;
    }
}
