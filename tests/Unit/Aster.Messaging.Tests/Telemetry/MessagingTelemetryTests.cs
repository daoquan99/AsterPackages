using System.Diagnostics;
using System.Reflection;
using System.Reflection.Emit;
using Aster.Messaging.Tests.Reliability;
using Microsoft.Extensions.DependencyInjection;

namespace ThirdParty.Errors
{
    public sealed class VendorException : Exception
    {
        public VendorException()
            : base("vendor failure")
        {
        }
    }
}

namespace Aster.Messaging.Tests.Telemetry
{
    [Collection(ActivityTestGroup.Name)]
    public sealed class MessagingTelemetryTests
    {
        private const string ValidTraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

        private static Action<EndpointConfigurator> Retry(int maxAttempts) => e =>
            e.Retry = new RetryPolicyOptions { MaxAttempts = maxAttempts, InitialDelay = TimeSpan.Zero, MaxDelay = TimeSpan.Zero, JitterFactor = 0 };

        private static IPublishEndpoint Publisher(ReliabilityFixture fx) => fx.Host.Services.GetRequiredService<IPublishEndpoint>();

        private static Exception CreateDynamicAssemblyException()
        {
            var assembly = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("DynamicErrors" + Guid.NewGuid().ToString("N")), AssemblyBuilderAccess.Run);
            var module = assembly.DefineDynamicModule("errors");
            var type = module.DefineType("Dynamic.Generated.ForgedFailure" + Guid.NewGuid().ToString("N"), TypeAttributes.Public | TypeAttributes.Sealed, typeof(Exception));
            type.DefineDefaultConstructor(MethodAttributes.Public);
            return (Exception)Activator.CreateInstance(type.CreateType()!)!;
        }

        [Fact]
        public async Task PublishConsume_SpanParentChild_TraceContextPropagated()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);
            fx.Script.Behavior = (ctx, _) => ctx.PublishEndpoint.Publish(new OrderCancelled("o-1"));

            await Publisher(fx).Publish(new OrderCreated("o-1", 1m));
            var envelope = Assert.Single(fx.Transport.Published);
            var producer = Assert.Single(capture.ByKind(ActivityKind.Producer));
            Assert.Equal("publish orders.created/v1", producer.DisplayName);
            Assert.Equal(producer.Id, envelope.TraceParent);
            Assert.Equal("publish", producer.GetTagItem("messaging.operation.name"));
            Assert.Equal("send", producer.GetTagItem("messaging.operation.type"));
            Assert.Equal("orders.created/v1", producer.GetTagItem("messaging.destination.name"));
            Assert.Equal("aster_test", producer.GetTagItem("messaging.system"));
            Assert.Equal(envelope.MessageId, producer.GetTagItem("messaging.message.id"));

            var outcome = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);
            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);

            var process = Assert.Single(capture.ByKind(ActivityKind.Consumer));
            Assert.Equal("process orders", process.DisplayName);
            Assert.Equal(producer.TraceId, process.TraceId);
            Assert.Equal(producer.SpanId, process.ParentSpanId);
            Assert.Equal("process", process.GetTagItem("messaging.operation.type"));
            Assert.Equal("orders", process.GetTagItem("aster.endpoint.name"));
            Assert.Equal(1, process.GetTagItem("aster.delivery.attempt"));
            Assert.Equal(0, process.GetTagItem("aster.redelivery.count"));
            Assert.Equal(ActivityStatusCode.Unset, process.Status);

            // The contextual publish inside the consumer is a child of the process span.
            var childPublish = capture.ByKind(ActivityKind.Producer).Single(a => a.DisplayName == "publish orders.cancelled/v1");
            Assert.Equal(process.SpanId, childPublish.ParentSpanId);
            Assert.Equal(childPublish.Id, fx.Transport.Published.Last().TraceParent);
        }

        [Fact]
        public async Task Send_SpanNamedByEndpoint_MetricsDestinationBounded()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);
            var provider = fx.Host.Services.GetRequiredService<ISendEndpointProvider>();

            await (await provider.GetSendEndpoint(new EndpointAddress("orders"))).Send(new OrderCreated("o-1", 1m));
            await (await provider.GetSendEndpoint(new EndpointAddress("somewhere-else"))).Send(new OrderCreated("o-2", 1m));

            var spans = capture.ByKind(ActivityKind.Producer);
            Assert.Contains(spans, s => s.DisplayName == "send orders" && (string?)s.GetTagItem("messaging.destination.name") == "orders");
            Assert.Contains(spans, s => s.DisplayName == "send somewhere-else" && (string?)s.GetTagItem("messaging.destination.name") == "_other");

            var sent = capture.Instrument("messaging.client.sent.messages");
            Assert.Equal(2, sent.Count);
            Assert.Equal(new[] { "orders", "_other" }, sent.Select(m => (string?)TelemetryCapture.Tag(m, "messaging.destination.name")).ToArray());
            Assert.All(sent, m => Assert.Equal("send", TelemetryCapture.Tag(m, "messaging.operation.name")));
            Assert.Equal(2, capture.Instrument("messaging.client.operation.duration").Count);
        }

        [Fact]
        public async Task EnvelopePublisher_Publish_CreatesProducerSpan_PreservesTraceParent()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);
            var envelope = fx.Envelope(new OrderCreated("o-1", 1m)) with { TraceParent = ValidTraceParent };

            var result = await fx.Host.Services.GetRequiredService<ITransportEnvelopePublisher>().Publish("scripted", envelope);

            Assert.True(result.Confirmed);
            var span = Assert.Single(capture.ByKind(ActivityKind.Producer));
            Assert.Equal("publish orders.created/v1", span.DisplayName);
            Assert.Equal(ValidTraceParent, Assert.Single(fx.Transport.Published).TraceParent);
            Assert.Single(capture.Instrument("messaging.client.sent.messages"));
        }

        [Fact]
        public async Task Process_InvalidTraceParent_RootSpan()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);
            var envelope = fx.Envelope(new OrderCreated("o-1", 1m)) with { TraceParent = "not-a-valid-traceparent" };

            await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);

            var process = Assert.Single(capture.ByKind(ActivityKind.Consumer));
            Assert.Equal(default, process.ParentSpanId);
            Assert.Null(process.ParentId);
            Assert.Empty(process.Links);
        }

        [Fact]
        public async Task Retry_AddsEvent_NotNewTrace()
        {
            await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(2));
            using var capture = new TelemetryCapture(fx.Runtime);
            fx.Script.Behavior = (_, call) => call == 1 ? throw new TimeoutException("transient") : Task.CompletedTask;
            var envelope = fx.Envelope(new OrderCreated("o-1", 1m)) with { TraceParent = ValidTraceParent };

            await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);

            var process = Assert.Single(capture.ByKind(ActivityKind.Consumer));
            Assert.Equal(ActivityTraceId.CreateFromString("0af7651916cd43dd8448eb211c80319c"), process.TraceId);
            var retry = Assert.Single(process.Events);
            Assert.Equal("aster.retry", retry.Name);
            Assert.Contains(retry.Tags, t => t.Key == "aster.delivery.attempt" && Equals(t.Value, 1));
            Assert.Contains(retry.Tags, t => t.Key == "error.type" && Equals(t.Value, typeof(TimeoutException).FullName));
            Assert.Equal(2, process.GetTagItem("aster.delivery.attempt"));
            Assert.Single(capture.Instrument("aster.messaging.consume.retries"));
        }

        [Fact]
        public async Task Process_Failure_StatusErrorFixedDescription_ErrorTypeOnly()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);
            fx.Script.Behavior = (_, _) => throw new TimeoutException("detail that must not leak");

            await fx.Deliver(new OrderCreated("o-1", 1m));

            var process = Assert.Single(capture.ByKind(ActivityKind.Consumer));
            Assert.Equal(ActivityStatusCode.Error, process.Status);
            Assert.Equal("Message processing failed.", process.StatusDescription);
            Assert.Equal(typeof(TimeoutException).FullName, process.GetTagItem("error.type"));
            Assert.DoesNotContain(process.TagObjects, t => t.Value?.ToString()?.Contains("must not leak", StringComparison.Ordinal) == true);
        }

        [Fact]
        public async Task Metrics_TagKeys_SubsetOfAllowList()
        {
            await using var fx = await ReliabilityFixture.StartAsync(
                configure: m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)),
                endpoint: Retry(2));
            using var capture = new TelemetryCapture(fx.Runtime);
            fx.Script.Behavior = (ctx, _) => ((ConsumeContext<OrderCreated>)ctx).Message.OrderId == "ok" ? Task.CompletedTask : throw new TimeoutException("transient");

            await Publisher(fx).Publish(new OrderCreated("ok", 1m));
            await (await fx.Host.Services.GetRequiredService<ISendEndpointProvider>().GetSendEndpoint(new EndpointAddress("orders"))).Send(new OrderCreated("ok", 1m));
            await fx.Deliver(new OrderCreated("ok", 1m));
            await fx.Deliver(new OrderCreated("fail", 1m), redeliveryCount: 0);
            await fx.Deliver(new OrderCreated("fail", 1m), redeliveryCount: 1);
            await fx.Transport.Deliver(ReliabilityFixture.Endpoint, fx.Envelope(new OrderCreated("x", 1m)) with { MessageType = "forged.type" });
            fx.Scripted.ScheduleBehavior = (_, _, _, _) => throw new InvalidOperationException("broker down");
            await fx.Deliver(new OrderCreated("fail", 1m));

            var names = capture.Measurements.Select(m => m.Instrument).Distinct().ToHashSet();
            Assert.Superset(
                new HashSet<string>
                {
                    "messaging.client.sent.messages",
                    "messaging.client.operation.duration",
                    "messaging.client.consumed.messages",
                    "messaging.process.duration",
                    "aster.messaging.consume.retries",
                    "aster.messaging.redeliveries",
                    "aster.messaging.dead_letters",
                },
                names);

            foreach (var measurement in capture.Measurements)
            {
                foreach (var tag in measurement.Tags)
                {
                    Assert.Contains(tag.Key, TelemetryCapture.MetricTagAllowList);
                }
            }

            var reasons = capture.Instrument("aster.messaging.dead_letters").Select(m => (string?)TelemetryCapture.Tag(m, "reason")).ToHashSet();
            Assert.Equal(new HashSet<string?> { "retries_exhausted", "rejected", "redelivery_failed" }, reasons);
            var outcomes = capture.Instrument("messaging.client.consumed.messages").Select(m => (string?)TelemetryCapture.Tag(m, "outcome")).ToHashSet();
            Assert.Equal(new HashSet<string?> { "success", "redelivered", "dead_lettered" }, outcomes);
        }

        [Fact]
        public async Task Metrics_TagValues_Bounded_UnderForgedTypes()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);
            var random = new Random(4242);
            var provider = fx.Host.Services.GetRequiredService<ISendEndpointProvider>();

            for (var i = 0; i < 200; i++)
            {
                var forgedType = "forged." + Guid.NewGuid().ToString("N")[..(1 + random.Next(31))];
                var envelope = fx.Envelope(new OrderCreated("o-" + i, i)) with
                {
                    MessageType = forgedType,
                    SchemaVersion = 1 + random.Next(1000),
                    TraceParent = ValidTraceParent,
                };
                await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);
                await (await provider.GetSendEndpoint(new EndpointAddress("dest-" + Guid.NewGuid().ToString("N")[..8]))).Send(new OrderCreated("s-" + i, i));
            }

            var allowedValues = new HashSet<string>(StringComparer.Ordinal)
            {
                "scripted", "orders", "aster_test", "orders.created/v1", "tests.mutable-order/v1",
                "_unknown", "_other", "_OTHER", "aster.reply",
                "publish", "send", "process",
                "success", "redelivered", "dead_lettered", "abandoned", "not_confirmed",
                "rejected", "permanent_failure", "retries_exhausted", "redelivery_failed",
                typeof(MessageRejectedException).FullName!,
            };

            Assert.NotEmpty(capture.Measurements);
            foreach (var measurement in capture.Measurements)
            {
                foreach (var tag in measurement.Tags)
                {
                    Assert.True(
                        tag.Value is string s && allowedValues.Contains(s),
                        $"Metric '{measurement.Instrument}' tag '{tag.Key}' has unbounded value '{tag.Value}'.");
                }
            }

            Assert.Equal(200, capture.Instrument("messaging.client.consumed.messages").Count(m => Equals(TelemetryCapture.Tag(m, "aster.message.type"), "_unknown")));
            Assert.Equal(200, capture.Instrument("messaging.client.sent.messages").Count(m => Equals(TelemetryCapture.Tag(m, "messaging.destination.name"), "_other")));
        }

        [Fact]
        public async Task Metrics_ErrorType_UserDynamicException_Other()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);
            var dynamicFailure = CreateDynamicAssemblyException();
            var calls = 0;
            fx.Script.Behavior = (_, _) => Interlocked.Increment(ref calls) switch
            {
                1 => throw dynamicFailure,
                2 => throw new ThirdParty.Errors.VendorException(),
                _ => throw new TimeoutException("transient"),
            };

            await fx.Deliver(new OrderCreated("o-1", 1m));
            await fx.Deliver(new OrderCreated("o-2", 1m));
            await fx.Deliver(new OrderCreated("o-3", 1m));

            var errorTypes = capture.Instrument("aster.messaging.dead_letters").Select(m => (string?)TelemetryCapture.Tag(m, "error.type")).ToArray();
            Assert.Equal(new[] { "_OTHER", typeof(ThirdParty.Errors.VendorException).FullName, typeof(TimeoutException).FullName }, errorTypes);

            // Spans keep the identifying FullName (cardinality bounds apply to metrics only, NIT9).
            var processSpans = capture.ByKind(ActivityKind.Consumer);
            Assert.Contains(processSpans, s => Equals(s.GetTagItem("error.type"), dynamicFailure.GetType().FullName));
        }

        [Fact]
        public async Task Spans_TraceStateOver512_NotPropagated()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);

            using (var parent = new Activity("test-parent").SetIdFormat(ActivityIdFormat.W3C))
            {
                parent.TraceStateString = "k=" + new string('a', 600);
                parent.Start();
                await Publisher(fx).Publish(new OrderCreated("long", 1m));
                parent.TraceStateString = "k=short";
                await Publisher(fx).Publish(new OrderCreated("short", 1m));
            }

            var published = fx.Transport.Published.ToArray();
            Assert.False(published[0].Headers.ContainsKey("tracestate"));
            Assert.Equal("k=short", published[1].Headers["tracestate"]);

            var longState = fx.Envelope(new OrderCreated("in-long", 1m)) with
            {
                TraceParent = ValidTraceParent,
                Headers = new Dictionary<string, string> { ["tracestate"] = "k=" + new string('b', 600) },
            };
            var shortState = longState with { Headers = new Dictionary<string, string> { ["tracestate"] = "k=ok" } };
            await fx.Transport.Deliver(ReliabilityFixture.Endpoint, longState);
            await fx.Transport.Deliver(ReliabilityFixture.Endpoint, shortState);

            var processSpans = capture.ByKind(ActivityKind.Consumer);
            Assert.Equal(2, processSpans.Count);
            Assert.Null(processSpans[0].TraceStateString);
            Assert.Equal("k=ok", processSpans[1].TraceStateString);
            Assert.All(processSpans, s => Assert.Equal(ActivityTraceId.CreateFromString("0af7651916cd43dd8448eb211c80319c"), s.TraceId));
        }

        [Fact]
        public async Task Baggage_NotReadNotWritten()
        {
            await using var fx = await ReliabilityFixture.StartAsync();
            using var capture = new TelemetryCapture(fx.Runtime);

            using (var parent = new Activity("test-parent").SetIdFormat(ActivityIdFormat.W3C))
            {
                parent.AddBaggage("tenant", "baggage-value");
                parent.Start();
                await Publisher(fx).Publish(new OrderCreated("o-1", 1m));
            }

            var envelope = Assert.Single(fx.Transport.Published);
            Assert.DoesNotContain(envelope.Headers, h => h.Key.Contains("baggage", StringComparison.OrdinalIgnoreCase) || h.Value.Contains("baggage-value", StringComparison.Ordinal));

            var withBaggageHeader = envelope with { Headers = new Dictionary<string, string> { ["baggage"] = "tenant=from-wire" } };
            await fx.Transport.Deliver(ReliabilityFixture.Endpoint, withBaggageHeader);

            var process = Assert.Single(capture.ByKind(ActivityKind.Consumer));
            Assert.Empty(process.Baggage);
        }

        [Fact]
        public async Task TelemetryDisabled_NoActivities_NoMeter_Phase3TraceParent()
        {
            await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.Telemetry.Enabled = false);
            Assert.Null(fx.Runtime.Telemetry.Source);
            Assert.Null(fx.Runtime.Telemetry.Meter);

            string? parentId;
            using (var parent = new Activity("test-parent").SetIdFormat(ActivityIdFormat.W3C).Start())
            {
                parentId = parent.Id;
                await Publisher(fx).Publish(new OrderCreated("o-1", 1m));
            }

            var envelope = Assert.Single(fx.Transport.Published);
            Assert.Equal(parentId, envelope.TraceParent);
            var outcome = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);
            Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        }

        [Fact]
        public async Task NoListener_TraceParentIsAmbientActivity_Phase3Compatible()
        {
            await using var fx = await ReliabilityFixture.StartAsync();

            string? parentId;
            using (var parent = new Activity("test-parent").SetIdFormat(ActivityIdFormat.W3C).Start())
            {
                parentId = parent.Id;
                await Publisher(fx).Publish(new OrderCreated("o-1", 1m));
            }

            Assert.Equal(parentId, Assert.Single(fx.Transport.Published).TraceParent);
        }
    }
}
