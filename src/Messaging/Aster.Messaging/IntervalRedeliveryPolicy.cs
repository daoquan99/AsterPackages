namespace Aster.Messaging;

/// <summary>
/// Delayed redelivery policy backed by an explicit finite ascending sequence of intervals.
/// </summary>
public sealed class IntervalRedeliveryPolicy : IRedeliveryPolicy
{
    /// <summary>
    /// Initializes a new instance of the <see cref="IntervalRedeliveryPolicy"/> class.
    /// </summary>
    /// <param name="options">The redelivery policy configuration options.</param>
    public IntervalRedeliveryPolicy(RedeliveryPolicyOptions options)
    {
        _ = options;
        throw new NotImplementedException("Planned: w1-runtime");
    }

    /// <inheritdoc />
    public IReadOnlyList<TimeSpan> Intervals => throw new NotImplementedException("Planned: w1-runtime");

    /// <inheritdoc />
    public TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception) =>
        throw new NotImplementedException("Planned: w1-runtime");
}
