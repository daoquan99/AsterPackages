using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Tests.Reliability;

public sealed class ReliabilityConfigurationTests
{
    private sealed class OrdersConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    private sealed class FixedRedeliveryPolicy(params TimeSpan[] intervals) : IRedeliveryPolicy
    {
        public IReadOnlyList<TimeSpan> Intervals { get; } = intervals;

        public TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception) =>
            redeliveryCount < Intervals.Count ? Intervals[redeliveryCount] : null;
    }

    private sealed class ZeroRetryPolicy : IRetryPolicy
    {
        public TimeSpan? GetRetryDelay(int failedAttempt, Exception exception) => TimeSpan.Zero;
    }

    private sealed class NoopObserver : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private static MessagingConfigurationException Fails(Action<AsterMessagingBuilder> configure, Action<EndpointConfigurator>? endpoint = null)
    {
        var services = new ServiceCollection();
        return Assert.Throws<MessagingConfigurationException>(() => services.AddAsterMessaging(m =>
        {
            m.AddTransport<FakeTransport>("fake");
            m.AddConsumer<OrdersConsumer>();
            if (endpoint is not null)
            {
                m.ConfigureEndpoint<OrdersConsumer>(endpoint);
            }

            configure(m);
        }));
    }

    private static IMessagingTopology Topology(Action<AsterMessagingBuilder> configure, Action<EndpointConfigurator>? endpoint = null)
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<FakeTransport>("fake");
            m.AddConsumer<OrdersConsumer>();
            m.ConfigureEndpoint<OrdersConsumer>(e =>
            {
                e.Name = "orders";
                endpoint?.Invoke(e);
            });
            configure(m);
        });
        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<IMessagingTopology>();
    }

    public static TheoryData<string, Action<RetryPolicyOptions>> InvalidRetryOptions() => new()
    {
        { "MaxAttempts", o => o.MaxAttempts = 0 },
        { "MaxAttempts", o => o.MaxAttempts = 11 },
        { "InitialDelay", o => o.InitialDelay = TimeSpan.FromMilliseconds(-1) },
        { "InitialDelay", o => { o.InitialDelay = TimeSpan.FromSeconds(31); o.MaxDelay = TimeSpan.FromSeconds(30); } },
        { "MaxDelay", o => o.MaxDelay = TimeSpan.FromSeconds(31) },
        { "MaxDelay", o => { o.InitialDelay = TimeSpan.FromSeconds(2); o.MaxDelay = TimeSpan.FromSeconds(1); } },
        { "BackoffFactor", o => o.BackoffFactor = 0.99 },
        { "BackoffFactor", o => o.BackoffFactor = 10.01 },
        { "BackoffFactor", o => o.BackoffFactor = double.NaN },
        { "JitterFactor", o => o.JitterFactor = -0.01 },
        { "JitterFactor", o => o.JitterFactor = 1.01 },
        { "AttemptTimeout", o => o.AttemptTimeout = TimeSpan.FromMilliseconds(99) },
        { "AttemptTimeout", o => o.AttemptTimeout = TimeSpan.FromMinutes(10) + TimeSpan.FromTicks(1) },
    };

    [Theory]
    [MemberData(nameof(InvalidRetryOptions))]
    public void RetryOptions_Validation_DefaultRetry_OutOfRange_Fails(string field, Action<RetryPolicyOptions> mutate)
    {
        var ex = Fails(m => mutate(m.DefaultRetry));

        Assert.Contains(ex.Errors, e => e.Contains("DefaultRetry", StringComparison.Ordinal) && e.Contains(field, StringComparison.Ordinal));
    }

    [Theory]
    [MemberData(nameof(InvalidRetryOptions))]
    public void RetryOptions_Validation_EndpointRetry_OutOfRange_Fails(string field, Action<RetryPolicyOptions> mutate)
    {
        var ex = Fails(_ => { }, e =>
        {
            e.Name = "orders";
            var retry = new RetryPolicyOptions();
            mutate(retry);
            e.Retry = retry;
        });

        Assert.Contains(ex.Errors, e => e.Contains("Endpoint 'orders' Retry", StringComparison.Ordinal) && e.Contains(field, StringComparison.Ordinal));
    }

    [Fact]
    public void RetryOptions_Validation_Boundaries_Accepted()
    {
        var topology = Topology(m =>
        {
            m.DefaultRetry.MaxAttempts = 10;
            m.DefaultRetry.InitialDelay = TimeSpan.Zero;
            m.DefaultRetry.MaxDelay = TimeSpan.FromSeconds(30);
            m.DefaultRetry.BackoffFactor = 10;
            m.DefaultRetry.JitterFactor = 1;
            m.DefaultRetry.AttemptTimeout = TimeSpan.FromMilliseconds(100);
        });

        Assert.Single(topology.Endpoints);
    }

    public static TheoryData<string, TimeSpan[]> InvalidIntervals() => new()
    {
        { "between 1 second and 24 hours", [TimeSpan.FromMilliseconds(999)] },
        { "between 1 second and 24 hours", [TimeSpan.FromHours(24) + TimeSpan.FromMilliseconds(1)] },
        { "strictly ascending", [TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(2)] },
        { "strictly ascending", [TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5)] },
        { "whole number of milliseconds", [TimeSpan.FromSeconds(1) + TimeSpan.FromTicks(1)] },
        { "at most 10", Enumerable.Range(1, 11).Select(i => TimeSpan.FromSeconds(i)).ToArray() },
    };

    [Theory]
    [MemberData(nameof(InvalidIntervals))]
    public void RedeliveryOptions_Validation_DefaultRedelivery_Invalid_Fails(string expected, TimeSpan[] intervals)
    {
        var ex = Fails(m =>
        {
            foreach (var interval in intervals)
            {
                m.DefaultRedelivery.Intervals.Add(interval);
            }
        });

        Assert.Contains(ex.Errors, e => e.Contains("DefaultRedelivery", StringComparison.Ordinal) && e.Contains(expected, StringComparison.Ordinal));
    }

    [Theory]
    [MemberData(nameof(InvalidIntervals))]
    public void RedeliveryOptions_Validation_CustomPolicyIntervals_Invalid_Fails(string expected, TimeSpan[] intervals)
    {
        var builderLevel = Fails(m => m.UseRedeliveryPolicy(new FixedRedeliveryPolicy(intervals)));
        Assert.Contains(builderLevel.Errors, e => e.Contains("UseRedeliveryPolicy", StringComparison.Ordinal) && e.Contains(expected, StringComparison.Ordinal));

        var endpointLevel = Fails(_ => { }, e =>
        {
            e.Name = "orders";
            e.RedeliveryPolicy = new FixedRedeliveryPolicy(intervals);
        });
        Assert.Contains(endpointLevel.Errors, e => e.Contains("Endpoint 'orders' RedeliveryPolicy", StringComparison.Ordinal) && e.Contains(expected, StringComparison.Ordinal));
    }

    [Fact]
    public void RedeliveryOptions_Validation_Boundaries_Accepted()
    {
        var topology = Topology(m =>
        {
            foreach (var interval in new[] { TimeSpan.FromSeconds(1) }.Concat(Enumerable.Range(1, 8).Select(i => TimeSpan.FromMinutes(i))).Append(TimeSpan.FromHours(24)))
            {
                m.DefaultRedelivery.Intervals.Add(interval);
            }
        });

        Assert.Equal(10, topology.Endpoints[0].RedeliveryIntervals.Count);
    }

    [Fact]
    public void RetryAndRetryPolicy_BothSet_ConfigError()
    {
        var ex = Fails(_ => { }, e =>
        {
            e.Name = "orders";
            e.Retry = new RetryPolicyOptions { MaxAttempts = 2 };
            e.RetryPolicy = new ZeroRetryPolicy();
        });

        Assert.Contains(ex.Errors, e => e.Contains("Retry and RetryPolicy cannot both be set", StringComparison.Ordinal));
    }

    [Fact]
    public void RedeliveryAndRedeliveryPolicy_BothSet_ConfigError()
    {
        var ex = Fails(_ => { }, e =>
        {
            e.Name = "orders";
            e.Redelivery = new RedeliveryPolicyOptions();
            e.RedeliveryPolicy = new FixedRedeliveryPolicy(TimeSpan.FromSeconds(1));
        });

        Assert.Contains(ex.Errors, e => e.Contains("Redelivery and RedeliveryPolicy cannot both be set", StringComparison.Ordinal));
    }

    [Fact]
    public void Validation_AllErrorsAggregatedInSingleException()
    {
        var ex = Fails(
            m =>
            {
                m.DefaultRetry.MaxAttempts = 0;
                m.DefaultRetry.JitterFactor = 2;
                m.DefaultRedelivery.Intervals.Add(TimeSpan.FromMilliseconds(10));
                m.MaxRetryBudget = TimeSpan.FromSeconds(1);
            },
            e =>
            {
                e.Name = "orders";
                e.Retry = new RetryPolicyOptions { MaxAttempts = 2 };
                e.RetryPolicy = new ZeroRetryPolicy();
            });

        Assert.True(ex.Errors.Count >= 5, string.Join(Environment.NewLine, ex.Errors));
        Assert.Contains(ex.Errors, e => e.Contains("MaxRetryBudget", StringComparison.Ordinal));
        Assert.Contains(ex.Errors, e => e.Contains("MaxAttempts", StringComparison.Ordinal));
        Assert.Contains(ex.Errors, e => e.Contains("JitterFactor", StringComparison.Ordinal));
        Assert.Contains(ex.Errors, e => e.Contains("DefaultRedelivery", StringComparison.Ordinal));
        Assert.Contains(ex.Errors, e => e.Contains("cannot both be set", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(59)]
    [InlineData(25 * 60 + 1)]
    public void MaxRetryBudget_OutOfRange_ConfigError(int seconds)
    {
        var ex = Fails(m => m.MaxRetryBudget = TimeSpan.FromSeconds(seconds));

        Assert.Contains(ex.Errors, e => e.Contains("MaxRetryBudget must be between 1 minute and 25 minutes", StringComparison.Ordinal));
    }

    [Fact]
    public void RetryBudget_StaticExceeded_ConfigError()
    {
        // 10 x 2 min attempt timeout = 20 min > 15 min default budget.
        var ex = Fails(m =>
        {
            m.DefaultRetry.MaxAttempts = 10;
            m.DefaultRetry.AttemptTimeout = TimeSpan.FromMinutes(2);
        });

        Assert.Contains(ex.Errors, e => e.Contains("DefaultRetry", StringComparison.Ordinal) && e.Contains("exceeds MaxRetryBudget", StringComparison.Ordinal));
    }

    [Fact]
    public void RetryBudget_StaticExceeded_EndpointRetry_ConfigError()
    {
        var ex = Fails(
            m => m.MaxRetryBudget = TimeSpan.FromMinutes(1),
            e =>
            {
                e.Name = "orders";
                e.Retry = new RetryPolicyOptions
                {
                    MaxAttempts = 10,
                    InitialDelay = TimeSpan.FromSeconds(10),
                    MaxDelay = TimeSpan.FromSeconds(10),
                    JitterFactor = 0,
                };
            });

        // 9 delays x 10 s = 90 s > 60 s.
        Assert.Contains(ex.Errors, e => e.Contains("Endpoint 'orders' Retry", StringComparison.Ordinal) && e.Contains("exceeds MaxRetryBudget", StringComparison.Ordinal));
    }

    [Fact]
    public void RetryBudget_StaticWithinBudget_IncludesJitterAndTimeout_Accepted()
    {
        // 3 x 4 min timeout + (1 s + 2 s) x 1.2 = 12 min 3.6 s <= 15 min.
        var topology = Topology(m =>
        {
            m.DefaultRetry.MaxAttempts = 3;
            m.DefaultRetry.InitialDelay = TimeSpan.FromSeconds(1);
            m.DefaultRetry.MaxDelay = TimeSpan.FromSeconds(2);
            m.DefaultRetry.AttemptTimeout = TimeSpan.FromMinutes(4);
        });

        Assert.Single(topology.Endpoints);
    }

    [Fact]
    public void DefaultReliability_RetryAndRedeliveryDisabled()
    {
        var services = new ServiceCollection();
        AsterMessagingBuilder? captured = null;
        services.AddAsterMessaging(m =>
        {
            captured = m;
            m.AddTransport<FakeTransport>("fake");
            m.AddConsumer<OrdersConsumer>();
        });

        Assert.NotNull(captured);
        Assert.Equal(1, captured.DefaultRetry.MaxAttempts);
        Assert.Empty(captured.DefaultRedelivery.Intervals);
        Assert.True(captured.DeadLetter.RecordExceptionType);
        Assert.True(captured.Telemetry.Enabled);
        Assert.Equal(TimeSpan.FromMinutes(15), captured.MaxRetryBudget);

        using var provider = services.BuildServiceProvider();
        Assert.Empty(provider.GetRequiredService<IMessagingTopology>().Endpoints[0].RedeliveryIntervals);
    }

    [Fact]
    public void EndpointDefinition_RedeliveryIntervals_FromEffectivePolicy()
    {
        Assert.Equal(
            new[] { TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5) },
            Topology(m =>
            {
                m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2));
                m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(5));
            }).Endpoints[0].RedeliveryIntervals);

        Assert.Equal(
            new[] { TimeSpan.FromSeconds(7) },
            Topology(m => m.UseRedeliveryPolicy(new FixedRedeliveryPolicy(TimeSpan.FromSeconds(7)))).Endpoints[0].RedeliveryIntervals);

        Assert.Equal(
            new[] { TimeSpan.FromSeconds(3) },
            Topology(
                m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)),
                e =>
                {
                    e.Redelivery = new RedeliveryPolicyOptions();
                    e.Redelivery.Intervals.Add(TimeSpan.FromSeconds(3));
                }).Endpoints[0].RedeliveryIntervals);

        Assert.Empty(
            Topology(
                m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)),
                e => e.Redelivery = new RedeliveryPolicyOptions()).Endpoints[0].RedeliveryIntervals);
    }

    [Fact]
    public void Builder_NullArguments_Throw()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<FakeTransport>("fake");
            Assert.Throws<ArgumentNullException>(() => m.UseErrorClassifier(null!));
            Assert.Throws<ArgumentNullException>(() => m.UseRetryPolicy(null!));
            Assert.Throws<ArgumentNullException>(() => m.UseRedeliveryPolicy(null!));
            Assert.Same(m, m.UseErrorClassifier(DefaultErrorClassifier.Instance));
            Assert.Same(m, m.UseRetryPolicy(new ZeroRetryPolicy()));
            Assert.Same(m, m.UseRedeliveryPolicy(new FixedRedeliveryPolicy()));
            Assert.Same(m, m.AddDeadLetterObserver<NoopObserver>());
        });
    }

    [Fact]
    public void DeadLetterObserver_RegisteredTwice_ConfigError()
    {
        var ex = Fails(m =>
        {
            m.AddDeadLetterObserver<NoopObserver>();
            m.AddDeadLetterObserver<NoopObserver>();
        });

        Assert.Contains(ex.Errors, e => e.Contains("registered more than once", StringComparison.Ordinal) && e.Contains(nameof(NoopObserver), StringComparison.Ordinal));
    }

    [Fact]
    public void DeadLetterObserverAndAdmin_RegisteredAsSingletons()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<FakeTransport>("fake");
            m.AddDeadLetterObserver<NoopObserver>();
        });

        Assert.Contains(services, d => d.ServiceType == typeof(NoopObserver) && d.Lifetime == ServiceLifetime.Singleton);
        Assert.Contains(services, d => d.ServiceType == typeof(IDeadLetterAdmin) && d.Lifetime == ServiceLifetime.Singleton);
    }

    [Fact]
    public void TransportCapabilities_NewMembers_DefaultFalseOrNull()
    {
        var caps = new TransportCapabilities();

        Assert.False(caps.DelayedRedelivery);
        Assert.False(caps.TemporaryEndpoints);
        Assert.Null(caps.MessagingSystem);
    }
}
