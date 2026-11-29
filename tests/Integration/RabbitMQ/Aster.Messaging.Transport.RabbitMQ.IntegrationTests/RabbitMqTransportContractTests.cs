using System.Collections.Concurrent;
using System.Reflection;
using System.Text;
using Aster.Messaging.Transport.ContractTests;
using RabbitMQ.Client;
using Xunit.Abstractions;
using Xunit.Sdk;

[assembly: TestFramework(
    "Aster.Messaging.Transport.RabbitMQ.IntegrationTests.RabbitMqContractTestFramework",
    "Aster.Messaging.Transport.RabbitMQ.IntegrationTests")]

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqTransportContractTests : TransportContractTests
{
    /// <summary>
    /// Approved RabbitMQ contract suite skip prefixes (tech-design-p4-p5 §6.5).
    /// Send_UnknownEndpoint_RoutedFalse and PublishRacingStop_* are NEVER allowed to be skipped.
    /// </summary>
    internal static readonly string[] ContractSkipWhitelist =
    [
        "Queue_Full_",
        "GetDeadLetters_",
        "QueueCapacity_",
        "Capabilities_InMemory_",
    ];

    /// <summary>
    /// Non-virtual base tests skipped for RabbitMQ because RabbitMQ broker queues do not expose
    /// InMemory-style bounded in-process channel capacity backpressure (<c>QueueCapacity</c>).
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> ContractSkipReasons =
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["Queue_Full_PublishWaits_ResumesAfterConsume"] =
                "RabbitMQ broker queues do not expose InMemory-style bounded in-process channel capacity backpressure (QueueCapacity); overflow uses quorum reject-publish.",
            ["Queue_Full_PublishWaits_CancellationUnblocks"] =
                "RabbitMQ broker queues do not expose InMemory-style bounded in-process channel capacity backpressure (QueueCapacity); overflow uses quorum reject-publish.",
        };

    private readonly RabbitMqContainerFixture _fixture;
    private readonly ConcurrentDictionary<IMessageTransport, string> _transportVhostUris = new();

    public RabbitMqTransportContractTests(RabbitMqContainerFixture fixture)
    {
        _fixture = fixture;
    }

    protected override IMessageTransport CreateTransport(int? queueCapacity = null)
    {
        var uri = _fixture.CreateIsolatedVhostUri(out _);
        var transport = new RabbitMqTransport().ConnectionString(uri);
        _transportVhostUris[transport] = uri;
        return transport;
    }

    protected override IReadOnlyList<DeadLetterRecord>? GetDeadLetters(IMessageTransport transport, string endpointName)
    {
        if (!_transportVhostUris.TryGetValue(transport, out var uri))
        {
            return null;
        }

        return ReadDeadLettersAsync(uri, endpointName).GetAwaiter().GetResult();
    }

    [Fact]
    public void ContractSuite_SkippedTests_MatchWhitelist()
    {
        var skipped = new List<(string Name, string Skip)>();

        // 1. Inspect any [Fact(Skip = ...)] declared directly on RabbitMqTransportContractTests.
        var declaredMethods = typeof(RabbitMqTransportContractTests)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly);

        foreach (var method in declaredMethods)
        {
            var fact = method.GetCustomAttribute<FactAttribute>(inherit: false);
            if (fact is not null && !string.IsNullOrEmpty(fact.Skip))
            {
                skipped.Add((method.Name, fact.Skip));
            }
        }

        // 2. Inspect any inherited non-virtual contract tests skipped via RabbitMqContractTestFramework.
        var inheritedFactNames = typeof(TransportContractTests)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Where(m => m.GetCustomAttribute<FactAttribute>(inherit: true) is not null)
            .Select(m => m.Name)
            .ToHashSet(StringComparer.Ordinal);

        foreach (var kvp in ContractSkipReasons)
        {
            Assert.Contains(kvp.Key, inheritedFactNames);
            skipped.Add((kvp.Key, kvp.Value));
        }

        Assert.NotEmpty(skipped);

        foreach (var (name, skip) in skipped)
        {
            Assert.False(string.IsNullOrWhiteSpace(skip), $"Skipped test '{name}' must provide an explicit Skip reason.");
            Assert.False(
                string.Equals(name, "Send_UnknownEndpoint_RoutedFalse", StringComparison.Ordinal)
                || name.StartsWith("PublishRacingStop_", StringComparison.Ordinal),
                $"Test '{name}' is forbidden from being skipped on RabbitMQ (tech-design-p4-p5 §6.5).");

            var allowed = ContractSkipWhitelist.Any(prefix => name.StartsWith(prefix, StringComparison.Ordinal));
            Assert.True(
                allowed,
                $"Skipped test '{name}' is not in ContractSkipWhitelist ({string.Join(", ", ContractSkipWhitelist)}).");
        }
    }

    private static async Task<IReadOnlyList<DeadLetterRecord>> ReadDeadLettersAsync(string uri, string endpointName)
    {
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();

        var dlqName = $"{endpointName}.dead-letter";
        var records = new List<DeadLetterRecord>();

        while (true)
        {
            var get = await ch.BasicGetAsync(dlqName, autoAck: true);
            if (get is null)
            {
                break;
            }

            var headers = get.BasicProperties.Headers;
            var reason = ReadHeaderString(headers, "aster-dead-letter-reason") ?? string.Empty;
            var exceptionType = ReadHeaderString(headers, "aster-exception-type");
            var createdAt = ReadHeaderString(headers, "aster-created-at") is { } iso && DateTimeOffset.TryParse(iso, out var dto)
                ? dto
                : DateTimeOffset.FromUnixTimeSeconds(get.BasicProperties.Timestamp.UnixTime);
            var schemaVersion = ReadHeaderString(headers, "aster-schema-version") is { } sv && int.TryParse(sv, out var v) ? v : 1;

            var envelope = new MessageEnvelope(
                MessageId: get.BasicProperties.MessageId ?? string.Empty,
                MessageType: get.BasicProperties.Type ?? string.Empty,
                SchemaVersion: schemaVersion,
                ContentType: get.BasicProperties.ContentType ?? "application/json",
                CreatedAtUtc: createdAt,
                CorrelationId: get.BasicProperties.CorrelationId,
                CausationId: ReadHeaderString(headers, "aster-causation-id"),
                TraceParent: ReadHeaderString(headers, "traceparent"),
                TenantId: ReadHeaderString(headers, "aster-tenant-id"),
                PartitionKey: ReadHeaderString(headers, "aster-partition-key"),
                Headers: new Dictionary<string, string>(StringComparer.Ordinal),
                Body: get.Body.ToArray());

            var msg = new TransportMessage(envelope, "default", endpointName, deliveryCount: 1);
            records.Add(new DeadLetterRecord(msg, reason, exceptionType));
        }

        return records;
    }

    private static string? ReadHeaderString(IDictionary<string, object?>? headers, string key)
    {
        if (headers is null || !headers.TryGetValue(key, out var raw) || raw is null)
        {
            return null;
        }

        return raw switch
        {
            string s => s,
            byte[] b => Encoding.UTF8.GetString(b),
            ReadOnlyMemory<byte> m => Encoding.UTF8.GetString(m.Span),
            _ => raw.ToString(),
        };
    }
}

public sealed class RabbitMqContractTestFramework : XunitTestFramework
{
    public RabbitMqContractTestFramework(IMessageSink messageSink)
        : base(messageSink)
    {
    }

    protected override ITestFrameworkDiscoverer CreateDiscoverer(IAssemblyInfo assemblyInfo) =>
        new RabbitMqContractTestFrameworkDiscoverer(assemblyInfo, SourceInformationProvider, DiagnosticMessageSink);
}

internal sealed class RabbitMqContractTestFrameworkDiscoverer : XunitTestFrameworkDiscoverer
{
    public RabbitMqContractTestFrameworkDiscoverer(
        IAssemblyInfo assemblyInfo,
        ISourceInformationProvider sourceProvider,
        IMessageSink diagnosticMessageSink,
        IXunitTestCollectionFactory? collectionFactory = null)
        : base(assemblyInfo, sourceProvider, diagnosticMessageSink, collectionFactory)
    {
    }

    protected override bool FindTestsForMethod(
        ITestMethod testMethod,
        bool includeSourceInformation,
        IMessageBus messageBus,
        ITestFrameworkDiscoveryOptions discoveryOptions)
    {
        if (string.Equals(testMethod.TestClass.Class.Name, typeof(RabbitMqTransportContractTests).FullName, StringComparison.Ordinal)
            && RabbitMqTransportContractTests.ContractSkipReasons.TryGetValue(testMethod.Method.Name, out var skipReason))
        {
            var testCase = new SkippedContractTestCase(
                DiagnosticMessageSink,
                discoveryOptions.MethodDisplayOrDefault(),
                discoveryOptions.MethodDisplayOptionsOrDefault(),
                testMethod,
                skipReason);

            return ReportDiscoveredTestCase(testCase, includeSourceInformation, messageBus);
        }

        return base.FindTestsForMethod(testMethod, includeSourceInformation, messageBus, discoveryOptions);
    }
}

public sealed class SkippedContractTestCase : XunitTestCase
{
    private string _customSkipReason = string.Empty;

    [Obsolete("Called by xUnit deserializer.", error: false)]
    public SkippedContractTestCase()
    {
    }

    public SkippedContractTestCase(
        IMessageSink diagnosticMessageSink,
        TestMethodDisplay defaultMethodDisplay,
        TestMethodDisplayOptions defaultMethodDisplayOptions,
        ITestMethod testMethod,
        string skipReason)
        : base(diagnosticMessageSink, defaultMethodDisplay, defaultMethodDisplayOptions, testMethod)
    {
        _customSkipReason = skipReason;
    }

    protected override string GetSkipReason(IAttributeInfo factAttribute) => _customSkipReason;

    public override void Serialize(IXunitSerializationInfo data)
    {
        base.Serialize(data);
        data.AddValue("CustomSkipReason", _customSkipReason);
    }

    public override void Deserialize(IXunitSerializationInfo data)
    {
        _customSkipReason = data.GetValue<string>("CustomSkipReason");
        base.Deserialize(data);
    }
}
