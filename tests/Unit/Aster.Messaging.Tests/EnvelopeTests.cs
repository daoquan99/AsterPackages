using System.Diagnostics;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Tests;

[CollectionDefinition("Activity", DisableParallelization = true)]
public sealed class ActivityCollectionDefinition;

public sealed class EnvelopeTests
{
    private sealed class RecordingConsumer(TaskCompletionSource<MessageEnvelope> tcs) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            tcs.TrySetResult(context.Envelope);
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task Envelope_RoundTrip_PreservesAllMetadata()
    {
        var tcs = TestAsync.NewTcs<MessageEnvelope>();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 29, 10, 30, 0, TimeSpan.Zero));

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddConsumer<RecordingConsumer>();
            },
            s =>
            {
                s.AddSingleton(tcs);
                s.AddSingleton<TimeProvider>(fakeTime);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        var options = new PublishOptions
        {
            MessageId = "custom-msg-id-1",
            CorrelationId = "corr-1",
            CausationId = "cause-1",
            TenantId = "tenant-42",
            PartitionKey = "part-a",
        };
        options.Headers["x-custom"] = "hello";

        await publisher.Publish(new OrderCreated("ORD-1", 99.5m), options);

        var env = await tcs.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal("custom-msg-id-1", env.MessageId);
        Assert.Equal("orders.created", env.MessageType);
        Assert.Equal(1, env.SchemaVersion);
        Assert.Equal("application/json", env.ContentType);
        Assert.Equal(fakeTime.GetUtcNow(), env.CreatedAtUtc);
        Assert.Equal("corr-1", env.CorrelationId);
        Assert.Equal("cause-1", env.CausationId);
        Assert.Equal("tenant-42", env.TenantId);
        Assert.Equal("part-a", env.PartitionKey);
        Assert.Equal("hello", env.Headers["x-custom"]);

        await host.StopAsync();
    }

    [Fact]
    public async Task Envelope_HeadersCopiedNotAliased()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FakeTransport>("default", t => transport = t);
        });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        var options = new PublishOptions();
        options.Headers["x-key"] = "original";

        await publisher.Publish(new OrderCreated("ORD-2", 10m), options);

        // Mutate caller's options headers after publish.
        options.Headers["x-key"] = "mutated";
        options.Headers["x-added"] = "late";

        Assert.NotNull(transport);
        var published = Assert.Single(transport.PublishedEnvelopes);
        Assert.Equal("original", published.Headers["x-key"]);
        Assert.False(published.Headers.ContainsKey("x-added"));

        await host.StopAsync();
    }

    [Fact]
    public async Task Envelope_NullHeaderKeyOrValue_Throws()
    {
        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
        });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

        var nullValueOpts = new PublishOptions();
        nullValueOpts.Headers["x-null"] = null!;
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("ORD-3", 1m), nullValueOpts));

        var emptyKeyOpts = new PublishOptions();
        emptyKeyOpts.Headers[string.Empty] = "val";
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("ORD-3", 1m), emptyKeyOpts));

        await host.StopAsync();
    }

    [Fact]
    public async Task Envelope_LimitsAndControlChars_ThrowOnPublish()
    {
        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
        });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

        // MessageId too long (>128)
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { MessageId = new string('a', 129) }));

        // MessageId empty
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { MessageId = "" }));

        // Control char CR/LF in CorrelationId, CausationId, TenantId, PartitionKey, MessageId
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { MessageId = "bad\nid" }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { CorrelationId = "bad\rcorr" }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { CausationId = "bad\ncause" }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { TenantId = "bad\r\ntenant" }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { PartitionKey = "bad\npk" }));

        // Length limits on optional fields
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { CorrelationId = new string('c', 129) }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { CausationId = new string('c', 129) }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { TenantId = new string('t', 129) }));
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), new PublishOptions { PartitionKey = new string('p', 257) }));

        // Header count > 64
        var tooManyHeaders = new PublishOptions();
        for (var i = 0; i < 65; i++)
        {
            tooManyHeaders.Headers[$"k-{i}"] = "v";
        }

        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), tooManyHeaders));

        // Header key > 128 or control char
        var longKey = new PublishOptions();
        longKey.Headers[new string('k', 129)] = "v";
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), longKey));

        var crlfKey = new PublishOptions();
        crlfKey.Headers["k\nbad"] = "v";
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), crlfKey));

        // Header value > 4096 or control char
        var longVal = new PublishOptions();
        longVal.Headers["k"] = new string('v', 4097);
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), longVal));

        var crlfVal = new PublishOptions();
        crlfVal.Headers["k"] = "val\r\nnext";
        await Assert.ThrowsAnyAsync<ArgumentException>(() =>
            publisher.Publish(new OrderCreated("1", 1m), crlfVal));

        await host.StopAsync();
    }

    [Fact]
    public async Task Envelope_CreatedAtUtc_FromTimeProvider()
    {
        FakeTransport? transport = null;
        var expectedTime = new DateTimeOffset(2027, 1, 15, 8, 45, 12, TimeSpan.Zero);
        var fakeTime = new FakeTimeProvider(expectedTime);

        using var host = HostFactory.CreateHost(
            b => b.AddTransport<FakeTransport>("default", t => transport = t),
            s => s.AddSingleton<TimeProvider>(fakeTime));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("ORD-T", 5m));

        Assert.NotNull(transport);
        var env = Assert.Single(transport.PublishedEnvelopes);
        Assert.Equal(expectedTime, env.CreatedAtUtc);

        await host.StopAsync();
    }

    [Fact]
    public async Task Envelope_MessageId_Is32CharHexN()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<FakeTransport>("default", t => transport = t));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("ORD-ID", 1m));

        Assert.NotNull(transport);
        var env = Assert.Single(transport.PublishedEnvelopes);
        Assert.Equal(32, env.MessageId.Length);
        Assert.True(Guid.TryParseExact(env.MessageId, "N", out _));
        Assert.Equal(env.MessageId.ToLowerInvariant(), env.MessageId);

        await host.StopAsync();
    }

#if NET9_0_OR_GREATER
    [Fact]
    public async Task MessageId_IsVersion7()
    {
        FakeTransport? transport = null;
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 29, 15, 0, 0, TimeSpan.Zero));

        using var host = HostFactory.CreateHost(
            b => b.AddTransport<FakeTransport>("default", t => transport = t),
            s => s.AddSingleton<TimeProvider>(fakeTime));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("ORD-V7", 1m));

        Assert.NotNull(transport);
        var env = Assert.Single(transport.PublishedEnvelopes);
        var parsed = Guid.ParseExact(env.MessageId, "N");
        Assert.Equal(7, parsed.Version);

        await host.StopAsync();
    }
#endif
}

[Collection("Activity")]
public sealed class EnvelopeActivityTests
{
    [Fact]
    public async Task Envelope_TraceParent_OnlyWhenW3C()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<FakeTransport>("default", t => transport = t));

        await host.StartAsync();
        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

        var previous = Activity.Current;
        try
        {
            // 1. W3C Activity -> TraceParent populated.
            using (var w3c = new Activity("test-w3c"))
            {
                w3c.SetIdFormat(ActivityIdFormat.W3C);
                w3c.Start();
                await publisher.Publish(new OrderCreated("w3c", 1m));
                w3c.Stop();
                Assert.Equal(w3c.Id, transport!.PublishedEnvelopes[0].TraceParent);
            }

            // 2. Hierarchical Activity -> TraceParent is null.
            using (var hierarchical = new Activity("test-hier"))
            {
                hierarchical.SetIdFormat(ActivityIdFormat.Hierarchical);
                hierarchical.Start();
                await publisher.Publish(new OrderCreated("hier", 2m));
                hierarchical.Stop();
                Assert.Null(transport!.PublishedEnvelopes[1].TraceParent);
            }

            // 3. No Activity -> TraceParent is null.
            Activity.Current = null;
            await publisher.Publish(new OrderCreated("none", 3m));
            Assert.Null(transport!.PublishedEnvelopes[2].TraceParent);
        }
        finally
        {
            Activity.Current = previous;
        }

        await host.StopAsync();
    }
}
