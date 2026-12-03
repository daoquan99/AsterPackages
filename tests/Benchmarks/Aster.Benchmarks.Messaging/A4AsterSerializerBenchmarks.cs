using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Aster.Messaging;
using Aster.Messaging.Serialization.NewtonsoftJson;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using Newtonsoft.Json;
using JsonSerializer = System.Text.Json.JsonSerializer;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// A4 (ADR-030 §2.3, R30-6, R30-12): <see cref="SystemTextJsonMessageSerializer"/> reflection default vs
/// STJ source-generation (<see cref="A4JsonSerializerContext"/> passed via options without changing core) vs
/// <see cref="NewtonsoftJsonMessageSerializer"/> (<c>TypeNameHandling.None</c>).
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class A4AsterSerializerBenchmarks
{
    private SystemTextJsonMessageSerializer _reflectionSerializer = null!;
    private SystemTextJsonMessageSerializer _sourceGenSerializer = null!;
    private NewtonsoftJsonMessageSerializer _newtonsoftSerializer = null!;
    private JsonSerializerSettings _newtonsoftSettings = null!;

    private A4SerializerMessage _smallMessage = null!;
    private A4SerializerMessage _mediumMessage = null!;
    private ReadOnlyMemory<byte> _smallBytes;
    private ReadOnlyMemory<byte> _mediumBytes;
    private ReadOnlyMemory<byte> _smallNewtonsoftBytes;
    private ReadOnlyMemory<byte> _mediumNewtonsoftBytes;

    [GlobalSetup]
    public void Setup()
    {
        _reflectionSerializer = new SystemTextJsonMessageSerializer();

        var sourceGenOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            TypeInfoResolver = A4JsonSerializerContext.Default,
        };
        _sourceGenSerializer = new SystemTextJsonMessageSerializer(sourceGenOptions);

        _newtonsoftSettings = new JsonSerializerSettings
        {
            TypeNameHandling = TypeNameHandling.None,
        };
        _newtonsoftSerializer = new NewtonsoftJsonMessageSerializer(_newtonsoftSettings);

        _smallMessage = CreateSmallPayload();
        _mediumMessage = CreateMediumPayload();

        _smallBytes = _reflectionSerializer.Serialize(_smallMessage, typeof(A4SerializerMessage));
        _mediumBytes = _reflectionSerializer.Serialize(_mediumMessage, typeof(A4SerializerMessage));
        _smallNewtonsoftBytes = _newtonsoftSerializer.Serialize(_smallMessage, typeof(A4SerializerMessage));
        _mediumNewtonsoftBytes = _newtonsoftSerializer.Serialize(_mediumMessage, typeof(A4SerializerMessage));

        VerifyParityAndNegativeControls();
    }

    internal static A4SerializerMessage CreateSmallPayload() => new(
        OrderId: "ord-20261202-0001",
        Sequence: 42L,
        Amount: 199.95m,
        CreatedAtUtc: new DateTimeOffset(2026, 12, 2, 12, 0, 0, TimeSpan.Zero),
        Priority: true,
        Notes: "small-payload-bench",
        Items: [new A4LineItem("SKU-001", 2, 99.98m)]);

    internal static A4SerializerMessage CreateMediumPayload()
    {
        var items = new A4LineItem[32];
        for (var i = 0; i < items.Length; i++)
        {
            items[i] = new A4LineItem($"SKU-{i:D4}", (i % 5) + 1, 12.34m + i);
        }

        return new(
            OrderId: "ord-20261202-medium-0002",
            Sequence: 4200L,
            Amount: 8450.50m,
            CreatedAtUtc: new DateTimeOffset(2026, 12, 2, 12, 0, 0, TimeSpan.Zero),
            Priority: true,
            Notes: string.Concat(Enumerable.Repeat("medium-payload-", 24)),
            Items: items);
    }

    internal void VerifyParityAndNegativeControls()
    {
        // 1. Verify expected ~200 B (small) and ~2 KB (medium) payload sizes.
        MessagingParityAssertions.Require(
            _smallBytes.Length is >= 160 and <= 260,
            $"A4 small payload expected ~200 B, got {_smallBytes.Length} B.");
        MessagingParityAssertions.Require(
            _mediumBytes.Length is >= 1800 and <= 2400,
            $"A4 medium payload expected ~2 KB, got {_mediumBytes.Length} B.");
        MessagingParityAssertions.Require(
            _smallNewtonsoftBytes.Length is >= 160 and <= 260,
            $"A4 small Newtonsoft payload expected ~200 B, got {_smallNewtonsoftBytes.Length} B.");
        MessagingParityAssertions.Require(
            _mediumNewtonsoftBytes.Length is >= 1800 and <= 2400,
            $"A4 medium Newtonsoft payload expected ~2 KB, got {_mediumNewtonsoftBytes.Length} B.");
        MessagingParityAssertions.Require(
            _newtonsoftSettings.TypeNameHandling == TypeNameHandling.None,
            $"A4 Newtonsoft serializer must use TypeNameHandling.None (R30-12), got {_newtonsoftSettings.TypeNameHandling}.");

        // 2. Verify byte-for-byte parity between STJ reflection, STJ source-gen, and direct STJ call (ADR-030 §2.3).
        var sgSmall = _sourceGenSerializer.Serialize(_smallMessage, typeof(A4SerializerMessage));
        var sgMedium = _sourceGenSerializer.Serialize(_mediumMessage, typeof(A4SerializerMessage));
        var directSmall = Baseline_StjDirect();

        MessagingParityAssertions.Require(
            _smallBytes.Span.SequenceEqual(sgSmall.Span),
            $"A4 small serialized bytes differ between STJ reflection ({_smallBytes.Length} B) and STJ source-gen ({sgSmall.Length} B).");
        MessagingParityAssertions.Require(
            _smallBytes.Span.SequenceEqual(directSmall),
            $"A4 small serialized bytes differ between STJ reflection ({_smallBytes.Length} B) and Baseline_StjDirect ({directSmall.Length} B).");
        MessagingParityAssertions.Require(
            _mediumBytes.Span.SequenceEqual(sgMedium.Span),
            $"A4 medium serialized bytes differ between STJ reflection ({_mediumBytes.Length} B) and STJ source-gen ({sgMedium.Length} B).");

        // 3. Verify round-trip value parity for all 3 serializers and both payload sizes.
        var smallReflBack = (A4SerializerMessage)_reflectionSerializer.Deserialize(_smallBytes, typeof(A4SerializerMessage));
        var smallSgBack = (A4SerializerMessage)_sourceGenSerializer.Deserialize(sgSmall, typeof(A4SerializerMessage));
        var smallNewtonBack = (A4SerializerMessage)_newtonsoftSerializer.Deserialize(_smallNewtonsoftBytes, typeof(A4SerializerMessage));
        var medReflBack = (A4SerializerMessage)_reflectionSerializer.Deserialize(_mediumBytes, typeof(A4SerializerMessage));
        var medSgBack = (A4SerializerMessage)_sourceGenSerializer.Deserialize(sgMedium, typeof(A4SerializerMessage));
        var medNewtonBack = (A4SerializerMessage)_newtonsoftSerializer.Deserialize(_mediumNewtonsoftBytes, typeof(A4SerializerMessage));

        AssertPayloadValuesEqual(_smallMessage, smallReflBack, "Small/Reflection");
        AssertPayloadValuesEqual(_smallMessage, smallSgBack, "Small/SourceGen");
        AssertPayloadValuesEqual(_smallMessage, smallNewtonBack, "Small/Newtonsoft");
        AssertPayloadValuesEqual(_mediumMessage, medReflBack, "Medium/Reflection");
        AssertPayloadValuesEqual(_mediumMessage, medSgBack, "Medium/SourceGen");
        AssertPayloadValuesEqual(_mediumMessage, medNewtonBack, "Medium/Newtonsoft");

        MessagingParityAssertions.AssertEqualJson(smallReflBack, smallNewtonBack, "A4-Small", "Reflection vs Newtonsoft");
        MessagingParityAssertions.AssertEqualJson(medReflBack, medNewtonBack, "A4-Medium", "Reflection vs Newtonsoft");

        // 4. Counting resolver + negative control (R30-12):
        //    - Source-gen counting resolver must record CallCount > 0 on registered contract.
        //    - Source-gen serializer must throw on an unregistered contract (proving NO reflection fallback).
        //    - Reflection counting resolver must record CallCount > 0 and succeed on the unregistered contract.
        var sgCountingResolver = new CountingJsonTypeInfoResolver(A4JsonSerializerContext.Default);
        var sgProbeOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            TypeInfoResolver = sgCountingResolver,
        };
        var sgProbeSerializer = new SystemTextJsonMessageSerializer(sgProbeOptions);
        var probeBytes = sgProbeSerializer.Serialize(_smallMessage, typeof(A4SerializerMessage));
        var probeBack = (A4SerializerMessage)sgProbeSerializer.Deserialize(probeBytes, typeof(A4SerializerMessage));
        AssertPayloadValuesEqual(_smallMessage, probeBack, "Small/SourceGenCountingProbe");
        MessagingParityAssertions.Require(
            sgCountingResolver.CallCount > 0,
            $"A4 source-gen counting resolver CallCount must be > 0, got {sgCountingResolver.CallCount}.");

        var negativeThrew = false;
        try
        {
            _ = sgProbeSerializer.Serialize(new A4UnregisteredNegativeControl("neg", 1), typeof(A4UnregisteredNegativeControl));
        }
        catch (Exception ex) when (ex is NotSupportedException or InvalidOperationException)
        {
            negativeThrew = true;
        }

        MessagingParityAssertions.Require(
            negativeThrew,
            "A4 source-gen negative control failed: unregistered type was serialized instead of rejecting reflection fallback.");

        var reflectionCountingResolver = new CountingJsonTypeInfoResolver(new DefaultJsonTypeInfoResolver());
        var reflectionProbeOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            TypeInfoResolver = reflectionCountingResolver,
        };
        var reflectionProbeSerializer = new SystemTextJsonMessageSerializer(reflectionProbeOptions);
        var negBytes = reflectionProbeSerializer.Serialize(new A4UnregisteredNegativeControl("neg", 1), typeof(A4UnregisteredNegativeControl));
        MessagingParityAssertions.Require(
            reflectionCountingResolver.CallCount > 0 && negBytes.Length > 0,
            $"A4 reflection counting resolver CallCount must be > 0 (actual: {reflectionCountingResolver.CallCount}).");

        // 5. Newtonsoft negative control (R30-12): deny-all binder rejects $type polymorphic payload even with TypeNameHandling.None.
        var forbiddenTypeName = $"{typeof(A4UnregisteredNegativeControl).FullName}, {typeof(A4UnregisteredNegativeControl).Assembly.GetName().Name}";
        var polymorphicPayloadJson = $$"""
            {
              "Payload": {
                "$type": "{{forbiddenTypeName}}",
                "ProbeId": "neg",
                "Count": 1
              }
            }
            """;
        var newtonsoftRejected = false;
        try
        {
            _ = _newtonsoftSerializer.Deserialize(
                Encoding.UTF8.GetBytes(polymorphicPayloadJson),
                typeof(A4NewtonsoftPolymorphicNegativeControl));
        }
        catch (MessageRejectedException)
        {
            newtonsoftRejected = true;
        }

        MessagingParityAssertions.Require(
            newtonsoftRejected,
            "A4 Newtonsoft negative control failed: $type polymorphic payload was deserialized instead of throwing MessageRejectedException.");
    }

    private static void AssertPayloadValuesEqual(A4SerializerMessage expected, A4SerializerMessage actual, string label)
    {
        MessagingParityAssertions.Require(
            string.Equals(expected.OrderId, actual.OrderId, StringComparison.Ordinal)
            && expected.Sequence == actual.Sequence
            && expected.Amount == actual.Amount
            && expected.CreatedAtUtc == actual.CreatedAtUtc
            && expected.Priority == actual.Priority
            && string.Equals(expected.Notes, actual.Notes, StringComparison.Ordinal)
            && expected.Items.Length == actual.Items.Length,
            $"{label}: scalar fields or item count mismatch.");

        for (var i = 0; i < expected.Items.Length; i++)
        {
            MessagingParityAssertions.Require(
                expected.Items[i] == actual.Items[i],
                $"{label}: item[{i}] mismatch ({expected.Items[i]} vs {actual.Items[i]}).");
        }
    }

    internal int SmallPayloadBytesLength => _smallBytes.Length;

    internal int MediumPayloadBytesLength => _mediumBytes.Length;

    internal int SmallNewtonsoftPayloadBytesLength => _smallNewtonsoftBytes.Length;

    internal int MediumNewtonsoftPayloadBytesLength => _mediumNewtonsoftBytes.Length;

    [Benchmark]
    [BenchmarkCategory("NoiseFloor")]
    public int NoiseFloor() => 0;

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Serialize_Small")]
    public ReadOnlyMemory<byte> Serialize_Small_Reflection() =>
        _reflectionSerializer.Serialize(_smallMessage, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Serialize_Small")]
    public ReadOnlyMemory<byte> Serialize_Small_SourceGen() =>
        _sourceGenSerializer.Serialize(_smallMessage, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Serialize_Small")]
    public ReadOnlyMemory<byte> Serialize_Small_Newtonsoft() =>
        _newtonsoftSerializer.Serialize(_smallMessage, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Serialize_Small")]
    public byte[] Baseline_StjDirect() =>
        JsonSerializer.SerializeToUtf8Bytes(_smallMessage, A4JsonSerializerContext.Default.A4SerializerMessage);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Deserialize_Small")]
    public object Deserialize_Small_Reflection() =>
        _reflectionSerializer.Deserialize(_smallBytes, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Deserialize_Small")]
    public object Deserialize_Small_SourceGen() =>
        _sourceGenSerializer.Deserialize(_smallBytes, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Deserialize_Small")]
    public object Deserialize_Small_Newtonsoft() =>
        _newtonsoftSerializer.Deserialize(_smallNewtonsoftBytes, typeof(A4SerializerMessage));

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Serialize_Medium")]
    public ReadOnlyMemory<byte> Serialize_Medium_Reflection() =>
        _reflectionSerializer.Serialize(_mediumMessage, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Serialize_Medium")]
    public ReadOnlyMemory<byte> Serialize_Medium_SourceGen() =>
        _sourceGenSerializer.Serialize(_mediumMessage, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Serialize_Medium")]
    public ReadOnlyMemory<byte> Serialize_Medium_Newtonsoft() =>
        _newtonsoftSerializer.Serialize(_mediumMessage, typeof(A4SerializerMessage));

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Deserialize_Medium")]
    public object Deserialize_Medium_Reflection() =>
        _reflectionSerializer.Deserialize(_mediumBytes, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Deserialize_Medium")]
    public object Deserialize_Medium_SourceGen() =>
        _sourceGenSerializer.Deserialize(_mediumBytes, typeof(A4SerializerMessage));

    [Benchmark]
    [BenchmarkCategory("Deserialize_Medium")]
    public object Deserialize_Medium_Newtonsoft() =>
        _newtonsoftSerializer.Deserialize(_mediumNewtonsoftBytes, typeof(A4SerializerMessage));
}
