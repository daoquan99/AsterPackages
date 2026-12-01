using System.Globalization;

namespace Aster.Messaging;

/// <summary>
/// Static validation of retry, redelivery, and retry-budget configuration (tech-design-p6-p9 §1.1, §2.1, §R1.4).
/// Error messages contain only configuration values, never payloads or secrets.
/// </summary>
internal static class ReliabilityValidation
{
    public const int MinMaxAttempts = 1;
    public const int MaxMaxAttempts = 10;
    public const int MaxRedeliveryIntervals = 10;

    public static readonly TimeSpan MaxImmediateDelay = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan MinAttemptTimeout = TimeSpan.FromMilliseconds(100);
    public static readonly TimeSpan MaxAttemptTimeout = TimeSpan.FromMinutes(10);
    public static readonly TimeSpan MinRedeliveryInterval = TimeSpan.FromSeconds(1);
    public static readonly TimeSpan MaxRedeliveryInterval = TimeSpan.FromHours(24);
    public static readonly TimeSpan MinRetryBudget = TimeSpan.FromMinutes(1);
    public static readonly TimeSpan MaxRetryBudget = TimeSpan.FromMinutes(25);

    public static void ValidateRetryOptions(RetryPolicyOptions options, string context, List<string> errors)
    {
        if (options.MaxAttempts is < MinMaxAttempts or > MaxMaxAttempts)
        {
            errors.Add(Format("{0}: MaxAttempts must be between {1} and {2} (actual: {3}).", context, MinMaxAttempts, MaxMaxAttempts, options.MaxAttempts));
        }

        if (options.InitialDelay < TimeSpan.Zero || options.InitialDelay > MaxImmediateDelay)
        {
            errors.Add(Format("{0}: InitialDelay must be between 0 and 30 seconds (actual: {1}).", context, options.InitialDelay));
        }

        if (options.MaxDelay < options.InitialDelay || options.MaxDelay < TimeSpan.Zero || options.MaxDelay > MaxImmediateDelay)
        {
            errors.Add(Format("{0}: MaxDelay must be at least InitialDelay and at most 30 seconds (actual: {1}).", context, options.MaxDelay));
        }

        if (double.IsNaN(options.BackoffFactor) || options.BackoffFactor < 1.0 || options.BackoffFactor > 10.0)
        {
            errors.Add(Format("{0}: BackoffFactor must be between 1 and 10 (actual: {1}).", context, options.BackoffFactor));
        }

        if (double.IsNaN(options.JitterFactor) || options.JitterFactor < 0.0 || options.JitterFactor > 1.0)
        {
            errors.Add(Format("{0}: JitterFactor must be between 0 and 1 (actual: {1}).", context, options.JitterFactor));
        }

        if (options.AttemptTimeout is { } timeout && (timeout < MinAttemptTimeout || timeout > MaxAttemptTimeout))
        {
            errors.Add(Format("{0}: AttemptTimeout must be null or between 100 milliseconds and 10 minutes (actual: {1}).", context, timeout));
        }
    }

    public static void ValidateRedeliveryIntervals(IEnumerable<TimeSpan>? intervals, string context, List<string> errors)
    {
        if (intervals is null)
        {
            errors.Add(Format("{0}: Intervals cannot be null.", context));
            return;
        }

        var list = intervals as IReadOnlyList<TimeSpan> ?? intervals.ToArray();
        if (list.Count > MaxRedeliveryIntervals)
        {
            errors.Add(Format("{0}: at most {1} redelivery intervals are permitted (actual: {2}).", context, MaxRedeliveryIntervals, list.Count));
        }

        for (var i = 0; i < list.Count; i++)
        {
            var interval = list[i];
            if (interval < MinRedeliveryInterval || interval > MaxRedeliveryInterval)
            {
                errors.Add(Format("{0}: redelivery interval [{1}] must be between 1 second and 24 hours (actual: {2}).", context, i, interval));
            }

            if (interval.Ticks % TimeSpan.TicksPerMillisecond != 0)
            {
                errors.Add(Format("{0}: redelivery interval [{1}] must be a whole number of milliseconds (actual: {2}).", context, i, interval));
            }

            if (i > 0 && interval <= list[i - 1])
            {
                errors.Add(Format("{0}: redelivery intervals must be strictly ascending (interval [{1}] {2} is not greater than {3}).", context, i, interval, list[i - 1]));
            }
        }
    }

    /// <summary>
    /// Computes the worst-case static immediate retry duration:
    /// <c>MaxAttempts * (AttemptTimeout ?? 0) + sum_{k=1}^{MaxAttempts-1} min(MaxDelay, InitialDelay * Factor^(k-1)) * (1 + Jitter)</c>.
    /// </summary>
    public static double ComputeWorstCaseRetrySeconds(RetryPolicyOptions options)
    {
        var total = options.MaxAttempts * (options.AttemptTimeout ?? TimeSpan.Zero).TotalSeconds;
        for (var k = 1; k <= options.MaxAttempts - 1; k++)
        {
            var delay = Math.Min(options.MaxDelay.TotalSeconds, options.InitialDelay.TotalSeconds * Math.Pow(options.BackoffFactor, k - 1));
            total += delay * (1.0 + options.JitterFactor);
        }

        return total;
    }

    public static void ValidateRetryBudget(RetryPolicyOptions options, TimeSpan budget, string context, List<string> errors)
    {
        var worstCase = ComputeWorstCaseRetrySeconds(options);
        if (worstCase > budget.TotalSeconds)
        {
            errors.Add(Format(
                "{0}: worst-case immediate retry duration ({1:0.###} s) exceeds MaxRetryBudget ({2}). Reduce MaxAttempts, delays, or AttemptTimeout, or use delayed redelivery.",
                context,
                worstCase,
                budget));
        }
    }

    private static string Format(string format, params object?[] args) =>
        string.Format(CultureInfo.InvariantCulture, format, args);
}
