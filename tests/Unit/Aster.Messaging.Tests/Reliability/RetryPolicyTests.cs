namespace Aster.Messaging.Tests.Reliability;

public sealed class RetryPolicyTests
{
    private static ExponentialBackoffRetryPolicy Policy(double jitterSample, int maxAttempts = 6, double jitter = 0.2) =>
        new(new RetryPolicyOptions
        {
            MaxAttempts = maxAttempts,
            InitialDelay = TimeSpan.FromMilliseconds(100),
            MaxDelay = TimeSpan.FromSeconds(1),
            BackoffFactor = 2.0,
            JitterFactor = jitter,
        })
        {
            JitterSource = () => jitterSample,
        };

    [Fact]
    public void ExponentialBackoffRetryPolicy_JitterMidpoint_ExactSequence_ClampedToMaxDelay()
    {
        var policy = Policy(jitterSample: 0.5);
        var error = new TimeoutException();

        Assert.Equal(TimeSpan.FromMilliseconds(100), policy.GetRetryDelay(1, error));
        Assert.Equal(TimeSpan.FromMilliseconds(200), policy.GetRetryDelay(2, error));
        Assert.Equal(TimeSpan.FromMilliseconds(400), policy.GetRetryDelay(3, error));
        Assert.Equal(TimeSpan.FromMilliseconds(800), policy.GetRetryDelay(4, error));
        Assert.Equal(TimeSpan.FromSeconds(1), policy.GetRetryDelay(5, error));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_JitterZero_LowerBound()
    {
        var policy = Policy(jitterSample: 0.0);
        var error = new TimeoutException();

        Assert.Equal(TimeSpan.FromMilliseconds(80), policy.GetRetryDelay(1, error));
        Assert.Equal(TimeSpan.FromMilliseconds(160), policy.GetRetryDelay(2, error));
        Assert.Equal(TimeSpan.FromMilliseconds(800), policy.GetRetryDelay(5, error));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_JitterOne_UpperBound_ClampedToMaxDelay()
    {
        var policy = Policy(jitterSample: 1.0);
        var error = new TimeoutException();

        Assert.Equal(TimeSpan.FromMilliseconds(120), policy.GetRetryDelay(1, error));
        Assert.Equal(TimeSpan.FromMilliseconds(960), policy.GetRetryDelay(4, error));
        Assert.Equal(TimeSpan.FromSeconds(1), policy.GetRetryDelay(5, error));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_FullJitter_NeverNegative()
    {
        var policy = Policy(jitterSample: 0.0, jitter: 1.0);

        Assert.Equal(TimeSpan.Zero, policy.GetRetryDelay(1, new TimeoutException()));
    }

    [Theory]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(100)]
    public void ExponentialBackoffRetryPolicy_FailedAttemptAtOrAboveMaxAttempts_ReturnsNull(int failedAttempt)
    {
        Assert.Null(Policy(0.5).GetRetryDelay(failedAttempt, new TimeoutException()));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_DefaultOptions_RetriesDisabled()
    {
        var policy = new ExponentialBackoffRetryPolicy(new RetryPolicyOptions());

        Assert.Null(policy.GetRetryDelay(1, new TimeoutException()));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_FailedAttemptBelowOne_Throws()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => Policy(0.5).GetRetryDelay(0, new TimeoutException()));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_OptionsCapturedAtConstruction()
    {
        var options = new RetryPolicyOptions { MaxAttempts = 3, InitialDelay = TimeSpan.FromMilliseconds(100), JitterFactor = 0 };
        var policy = new ExponentialBackoffRetryPolicy(options);
        options.MaxAttempts = 1;
        options.InitialDelay = TimeSpan.FromSeconds(10);

        Assert.Equal(TimeSpan.FromMilliseconds(100), policy.GetRetryDelay(1, new TimeoutException()));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_InvalidOptions_ThrowsArgumentException()
    {
        Assert.Throws<ArgumentNullException>(() => new ExponentialBackoffRetryPolicy(null!));
        Assert.Throws<ArgumentException>(() => new ExponentialBackoffRetryPolicy(new RetryPolicyOptions { MaxAttempts = 11 }));
    }

    [Fact]
    public void ExponentialBackoffRetryPolicy_DefaultJitterSource_StaysWithinBounds()
    {
        var policy = new ExponentialBackoffRetryPolicy(new RetryPolicyOptions
        {
            MaxAttempts = 2,
            InitialDelay = TimeSpan.FromMilliseconds(500),
            MaxDelay = TimeSpan.FromSeconds(1),
            JitterFactor = 0.2,
        });

        for (var i = 0; i < 200; i++)
        {
            var delay = policy.GetRetryDelay(1, new TimeoutException())!.Value;
            Assert.InRange(delay, TimeSpan.FromMilliseconds(400), TimeSpan.FromMilliseconds(600));
        }
    }

    [Fact]
    public void IntervalRedeliveryPolicy_ReturnsIntervalByIndex_ThenNull()
    {
        var options = new RedeliveryPolicyOptions();
        options.Intervals.Add(TimeSpan.FromSeconds(2));
        options.Intervals.Add(TimeSpan.FromSeconds(5));
        var policy = new IntervalRedeliveryPolicy(options);

        Assert.Equal(new[] { TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5) }, policy.Intervals);
        Assert.Equal(TimeSpan.FromSeconds(2), policy.GetRedeliveryDelay(0, new TimeoutException()));
        Assert.Equal(TimeSpan.FromSeconds(5), policy.GetRedeliveryDelay(1, new TimeoutException()));
        Assert.Null(policy.GetRedeliveryDelay(2, new TimeoutException()));
        Assert.Null(policy.GetRedeliveryDelay(1000, new TimeoutException()));
    }

    [Fact]
    public void IntervalRedeliveryPolicy_IntervalsCapturedAtConstruction()
    {
        var options = new RedeliveryPolicyOptions();
        options.Intervals.Add(TimeSpan.FromSeconds(2));
        var policy = new IntervalRedeliveryPolicy(options);
        options.Intervals.Add(TimeSpan.FromSeconds(9));

        Assert.Single(policy.Intervals);
        Assert.Null(policy.GetRedeliveryDelay(1, new TimeoutException()));
    }

    [Fact]
    public void IntervalRedeliveryPolicy_Empty_AlwaysNull()
    {
        var policy = new IntervalRedeliveryPolicy(new RedeliveryPolicyOptions());

        Assert.Empty(policy.Intervals);
        Assert.Null(policy.GetRedeliveryDelay(0, new TimeoutException()));
    }

    [Fact]
    public void IntervalRedeliveryPolicy_InvalidArguments_Throw()
    {
        Assert.Throws<ArgumentNullException>(() => new IntervalRedeliveryPolicy(null!));
        var invalid = new RedeliveryPolicyOptions();
        invalid.Intervals.Add(TimeSpan.FromMilliseconds(500));
        Assert.Throws<ArgumentException>(() => new IntervalRedeliveryPolicy(invalid));
        Assert.Throws<ArgumentOutOfRangeException>(() => new IntervalRedeliveryPolicy(new RedeliveryPolicyOptions()).GetRedeliveryDelay(-1, new TimeoutException()));
    }
}
