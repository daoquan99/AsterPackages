using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Transport.InMemory;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// A3 (ADR-030 R30-10): Pure ASTER CPU/allocation cost for creating + body-serializing an envelope via
/// <see cref="IMessageEnvelopeFactory"/> ("Create envelope (serialize body) + NoOp store") and calling a no-op <see cref="IOutboxStore"/>.
/// Not comparable to other frameworks and NOT real database outbox cost (see <c>outbox.sqlserver.*</c>,
/// <c>outbox.postgresql.*</c>, and <c>outbox.mongodb.*</c> load scenarios for real outbox measurements).
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(1024, unrollFactor: 1)]
public class A3AsterEnvelopeBuildBenchmarks
{
    private static readonly Guid FixedDeliveryId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid FixedLeaseToken = Guid.Parse("22222222-2222-2222-2222-222222222222");

    private IHost _host = null!;
    private IMessageEnvelopeFactory _envelopeFactory = null!;
    private IOutboxStore _outboxStore = null!;
    private NoOpOutboxStore _noOpOutboxStore = null!;
    private A3EnvelopeMessage _message = null!;
    private PublishOptions _options = null!;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup]
    public void Setup()
    {
        _noOpOutboxStore = new NoOpOutboxStore();
        _message = new A3EnvelopeMessage(
            OrderId: "ord-a3-0001",
            Sequence: 1001L,
            Amount: 249.50m,
            Notes: "envelope-build-benchmark-payload");
        _options = new PublishOptions
        {
            CorrelationId = "corr-a3-1",
            CausationId = "cause-a3-1",
            TenantId = "tenant-a3",
            PartitionKey = "pk-a3",
        };
        _options.Headers["x-bench"] = "a3";

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(_noOpOutboxStore);
        builder.Services.AddSingleton<IOutboxStore>(_noOpOutboxStore);
        builder.Services.AddAsterMessaging(m =>
        {
            m.Telemetry.Enabled = false;
            m.AddTransport<InMemoryTransport>("inmemory");
            m.AddMessageContract<A3EnvelopeMessage>();
        });
        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        _host = builder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(_host.Services, nameof(A3AsterEnvelopeBuildBenchmarks));
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(_host.Services, nameof(A3AsterEnvelopeBuildBenchmarks));

        _envelopeFactory = _host.Services.GetRequiredService<IMessageEnvelopeFactory>();
        _outboxStore = _host.Services.GetRequiredService<IOutboxStore>();

        var envelope = EnvelopeBuildOnly();
        MessagingParityAssertions.Require(
            string.Equals(envelope.MessageType, "bench.a3.envelope", StringComparison.Ordinal)
            && string.Equals(envelope.ContentType, "application/json", StringComparison.Ordinal)
            && envelope.Body.Length > 0
            && envelope.Headers.TryGetValue("x-bench", out var headerVal)
            && string.Equals(headerVal, "a3", StringComparison.Ordinal),
            "A3 EnvelopeBuild produced an unexpected envelope.");

        var marked = EnvelopeBuildAndNoOpOutboxStore().GetAwaiter().GetResult();
        MessagingParityAssertions.Require(marked, "A3 NoOpOutboxStore.MarkPublished returned false.");
        MessagingParityAssertions.Require(
            _noOpOutboxStore.MarkPublishedCalls == 1,
            $"A3 expected 1 NoOpOutboxStore call during setup verification, observed {_noOpOutboxStore.MarkPublishedCalls}.");
        _noOpOutboxStore.ResetCallCounts();
        _lastIdleAllocBytesPerMs = MessagingParityAssertions.MeasureAndLogHostIdleAlloc(nameof(A3AsterEnvelopeBuildBenchmarks));
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_host is not null)
        {
            MessagingParityAssertions.StopAndDisposeHost(_host);
        }
    }

    internal NoOpOutboxStore OutboxStoreProbe => _noOpOutboxStore;

    internal double LastIdleAllocBytesPerMs => _lastIdleAllocBytesPerMs;

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public MessageEnvelope EnvelopeBuildOnly() => _envelopeFactory.Create(_message, _options);

    [Benchmark]
    public async Task<bool> EnvelopeBuildAndNoOpOutboxStore()
    {
        var envelope = _envelopeFactory.Create(_message, _options);
        return await _outboxStore.MarkPublished(FixedDeliveryId, FixedLeaseToken);
    }
}
