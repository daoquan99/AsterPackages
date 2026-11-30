using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Aster.Messaging.Tests.Reliability;
using Aster.Messaging.Tests.Telemetry;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Tests.Privacy;

/// <summary>
/// tech-design-p6-p9 §2.10 / §R1.15 (Q1.3): the privacy sentinel placed in payload, user header, tenant and partition key must never
/// appear in runtime log records (message, exception, scopes), runtime-created exceptions, spans (name, tags, events, status) or metric tags.
/// </summary>
[Collection(ActivityTestGroup.Name)]
public sealed class RuntimeLogPrivacyTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    private static readonly Action<ILogger, string, Exception?> ControlLog =
        LoggerMessage.Define<string>(LogLevel.Warning, new EventId(9999, "PrivacyControl"), "control {Value}");

    private sealed class ScopeCapturingLoggerProvider : ILoggerProvider, ISupportExternalScope
    {
        private IExternalScopeProvider? _scopes;

        public ConcurrentQueue<string> Texts { get; } = new();

        public void SetScopeProvider(IExternalScopeProvider scopeProvider) => _scopes = scopeProvider;

        public ILogger CreateLogger(string categoryName) => new Logger(this);

        public void Dispose()
        {
        }

        private sealed class Logger(ScopeCapturingLoggerProvider owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull =>
                owner._scopes?.Push(state);

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                owner.Texts.Enqueue(formatter(state, exception));
                if (state is IEnumerable<KeyValuePair<string, object?>> structured)
                {
                    foreach (var kvp in structured)
                    {
                        owner.Texts.Enqueue(kvp.Key + "=" + kvp.Value);
                    }
                }

                if (exception is not null)
                {
                    owner.Texts.Enqueue(exception.ToString());
                }

                owner._scopes?.ForEachScope((scope, texts) => texts.Enqueue(scope?.ToString() ?? string.Empty), owner.Texts);
            }
        }
    }

    private static string Describe(Activity activity)
    {
        var text = new StringBuilder();
        text.Append(activity.DisplayName).Append('|').Append(activity.OperationName).Append('|').Append(activity.StatusDescription);
        foreach (var tag in activity.TagObjects)
        {
            text.Append('|').Append(tag.Key).Append('=').Append(tag.Value);
        }

        foreach (var evt in activity.Events)
        {
            text.Append('|').Append(evt.Name);
            foreach (var tag in evt.Tags)
            {
                text.Append('|').Append(tag.Key).Append('=').Append(tag.Value);
            }
        }

        foreach (var baggage in activity.Baggage)
        {
            text.Append('|').Append(baggage.Key).Append('=').Append(baggage.Value);
        }

        return text.ToString();
    }

    [Fact]
    public async Task Privacy_Sentinel_NotIn_ExceptionToString_LogScopes_ActivityNameTagsEvents()
    {
        var logs = new ScopeCapturingLoggerProvider();
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)),
            endpoint: e => e.Retry = new RetryPolicyOptions { MaxAttempts = 2, InitialDelay = TimeSpan.Zero, MaxDelay = TimeSpan.Zero },
            services: s => s.AddSingleton<ILoggerProvider>(logs));
        using var capture = new TelemetryCapture(fx.Runtime);
        var logger = fx.Host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("privacy-test");

        fx.Script.Behavior = (ctx, _) =>
        {
            // Contextual publish carrying the sentinel in payload, header, tenant and partition key.
            var options = new PublishOptions { TenantId = Sentinel, PartitionKey = Sentinel };
            options.Headers["x-user"] = Sentinel;
            return ctx.PublishEndpoint.Publish(new OrderCancelled(Sentinel), options)
                .ContinueWith(_ => throw new InvalidOperationException("consumer failure " + Sentinel), TaskScheduler.Default);
        };
        fx.Scripted.ScheduleBehavior = (_, _, _, _) => throw new InvalidOperationException("broker failure " + Sentinel);

        var options = new PublishOptions { TenantId = Sentinel, PartitionKey = Sentinel };
        options.Headers["x-user"] = Sentinel;
        var envelope = fx.Envelope(new OrderCreated(Sentinel, 1m), options);

        DeliveryOutcome redeliveryFailed;
        DeliveryOutcome rejectedPayload;
        DeliveryOutcome rejectedContract;
        using (logger.BeginScope("ambient-scope"))
        {
            redeliveryFailed = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);
            rejectedPayload = await fx.Transport.Deliver(
                ReliabilityFixture.Endpoint,
                envelope with { Body = Encoding.UTF8.GetBytes("{\"OrderId\":" + Sentinel) });
            rejectedContract = await fx.Transport.Deliver(
                ReliabilityFixture.Endpoint,
                envelope with { MessageType = "forged.contract" });
        }

        // Positive controls: the sentinel really entered every input path, so the negative assertions below cannot pass vacuously.
        Assert.Contains(Sentinel, Encoding.UTF8.GetString(envelope.Body.Span), StringComparison.Ordinal);
        Assert.Equal(Sentinel, envelope.TenantId);
        Assert.Equal(Sentinel, envelope.PartitionKey);
        Assert.Equal(Sentinel, envelope.Headers["x-user"]);
        Assert.Equal(2, fx.Script.CallCount);
        var childPublishes = fx.Transport.Published.ToArray();
        Assert.Equal(2, childPublishes.Length);
        Assert.All(childPublishes, p => Assert.Equal(Sentinel, p.TenantId));
        Assert.All(childPublishes, p => Assert.Equal(Sentinel, p.Headers["x-user"]));
        Assert.Equal(typeof(InvalidOperationException).FullName, fx.Observer.Contexts.First().ExceptionType);
        Assert.Contains(logs.Texts, t => t.Contains("Consumer failed processing message", StringComparison.Ordinal) && t.Contains(typeof(InvalidOperationException).FullName!, StringComparison.Ordinal));
        Assert.Contains(logs.Texts, t => t.Contains("Scheduling delayed redelivery", StringComparison.Ordinal) && t.Contains(typeof(InvalidOperationException).FullName!, StringComparison.Ordinal));
        Assert.Contains(logs.Texts, t => t.StartsWith("MessageId=", StringComparison.Ordinal));
        Assert.Contains(capture.Activities, a => a.Kind == ActivityKind.Consumer && Equals(a.GetTagItem("messaging.message.id"), envelope.MessageId));
        Assert.Contains(capture.Activities, a => a.Kind == ActivityKind.Producer);

        // Runtime-created exceptions handed to the transport.
        var redeliveryException = Assert.IsType<MessagingException>(redeliveryFailed.Exception);
        Assert.DoesNotContain(Sentinel, redeliveryException.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, Assert.IsType<MessageRejectedException>(rejectedPayload.Exception).ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, Assert.IsType<MessageRejectedException>(rejectedContract.Exception).ToString(), StringComparison.Ordinal);

        // Log records (formatted message, structured state, exceptions, scopes).
        Assert.NotEmpty(logs.Texts);
        Assert.Contains(logs.Texts, t => t.Contains("ambient-scope", StringComparison.Ordinal));
        Assert.All(logs.Texts, t => Assert.DoesNotContain(Sentinel, t, StringComparison.Ordinal));

        // Dead-letter observer contexts.
        Assert.Equal(3, fx.Observer.Contexts.Count);
        Assert.All(fx.Observer.Contexts, c => Assert.DoesNotContain(Sentinel, c.ToString(), StringComparison.Ordinal));

        // Spans: only allow-listed attribute keys, no sentinel anywhere.
        Assert.NotEmpty(capture.Activities);
        foreach (var activity in capture.Activities)
        {
            Assert.All(activity.TagObjects, t => Assert.Contains(t.Key, TelemetryCapture.SpanAttributeAllowList));
            Assert.DoesNotContain(Sentinel, Describe(activity), StringComparison.Ordinal);
        }

        // Metrics: no sentinel in any tag value.
        Assert.NotEmpty(capture.Measurements);
        Assert.All(capture.Measurements, m => Assert.All(m.Tags, t => Assert.DoesNotContain(Sentinel, t.Value?.ToString() ?? string.Empty, StringComparison.Ordinal)));

        // Capture control: the same log capture path does see the sentinel when something does log it (message, state, scope).
        using (logger.BeginScope(Sentinel))
        {
            ControlLog(logger, Sentinel, null);
        }

        Assert.True(logs.Texts.Count(t => t.Contains(Sentinel, StringComparison.Ordinal)) >= 3);
    }
}
