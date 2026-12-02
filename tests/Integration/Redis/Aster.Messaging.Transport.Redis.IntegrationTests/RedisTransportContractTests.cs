using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Reflection;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.ContractTests;
using StackExchange.Redis;
using Xunit.Abstractions;
using Xunit.Sdk;

[assembly: TestFramework(
    "Aster.Messaging.Transport.Redis.IntegrationTests.RedisContractTestFramework",
    "Aster.Messaging.Transport.Redis.IntegrationTests")]

namespace Aster.Messaging.Transport.Redis.IntegrationTests;

/// <summary>
/// Custom xUnit test framework enforcing the Redis contract suite skip whitelist
/// from tech-design-p10.md §7.6 so every skipped base contract test is explicitly justified and tracked.
/// </summary>
public sealed class RedisContractTestFramework(IMessageSink messageSink) : XunitTestFramework(messageSink)
{
    protected override ITestFrameworkExecutor CreateExecutor(AssemblyName assemblyName) =>
        new RedisContractTestFrameworkExecutor(assemblyName, SourceInformationProvider, DiagnosticMessageSink);
}

internal sealed class RedisContractTestFrameworkExecutor(
    AssemblyName assemblyName,
    ISourceInformationProvider sourceInformationProvider,
    IMessageSink diagnosticMessageSink)
    : XunitTestFrameworkExecutor(assemblyName, sourceInformationProvider, diagnosticMessageSink)
{
    protected override async void RunTestCases(
        IEnumerable<IXunitTestCase> testCases,
        IMessageSink executionMessageSink,
        ITestFrameworkExecutionOptions executionOptions)
    {
        var contractClassName = typeof(RedisTransportContractTests).FullName;
        var prepared = new List<IXunitTestCase>();

        foreach (var tc in testCases)
        {
            var isContractTest = string.Equals(
                tc.TestMethod.TestClass.Class.Name,
                contractClassName,
                StringComparison.Ordinal);

            if (isContractTest)
            {
                var methodName = tc.TestMethod.Method.Name;
                if (RedisTransportContractTests.ContractSkipWhitelist.TryGetValue(methodName, out var skipReason))
                {
                    RedisTransportContractTests.SkippedContractMethods.TryAdd(methodName, 0);
                    prepared.Add(new SkippedContractTestCase(tc, skipReason));
                    continue;
                }

                if (!string.IsNullOrEmpty(tc.SkipReason))
                {
                    RedisTransportContractTests.SkippedContractMethods.TryAdd(methodName, 0);
                }
            }

            prepared.Add(tc);
        }

        using var runner = new XunitTestAssemblyRunner(
            TestAssembly,
            prepared,
            DiagnosticMessageSink,
            executionMessageSink,
            executionOptions);
        await runner.RunAsync();
    }

    private sealed class SkippedContractTestCase
        : LongLivedMarshalByRefObject, IXunitTestCase
    {
        private IXunitTestCase _inner = null!;
        private string _skipReason = string.Empty;

        public SkippedContractTestCase()
        {
        }

        public SkippedContractTestCase(IXunitTestCase inner, string skipReason)
        {
            _inner = inner;
            _skipReason = skipReason;
        }

        public Exception? InitializationException => _inner.InitializationException;
        public IMethodInfo Method => _inner.Method;
        public int Timeout => _inner.Timeout;
        public string DisplayName => _inner.DisplayName;
        public string? SkipReason => _skipReason;
        public ISourceInformation SourceInformation
        {
            get => _inner.SourceInformation;
            set => _inner.SourceInformation = value;
        }
        public ITestMethod TestMethod => _inner.TestMethod;
        public object[] TestMethodArguments => _inner.TestMethodArguments;
        public Dictionary<string, List<string>> Traits => _inner.Traits;
        public string UniqueID => _inner.UniqueID;

        public void Deserialize(IXunitSerializationInfo info) => _inner.Deserialize(info);
        public void Serialize(IXunitSerializationInfo info) => _inner.Serialize(info);

        public Task<RunSummary> RunAsync(
            IMessageSink diagnosticMessageSink,
            IMessageBus messageBus,
            object[] constructorArguments,
            ExceptionAggregator aggregator,
            CancellationTokenSource cancellationTokenSource)
        {
            var test = new XunitTest(this, DisplayName);
            if (!messageBus.QueueMessage(new TestCaseStarting(this)))
            {
                cancellationTokenSource.Cancel();
            }

            if (!messageBus.QueueMessage(new TestStarting(test)))
            {
                cancellationTokenSource.Cancel();
            }

            if (!messageBus.QueueMessage(new TestSkipped(test, _skipReason)))
            {
                cancellationTokenSource.Cancel();
            }

            if (!messageBus.QueueMessage(new TestFinished(test, 0m, string.Empty)))
            {
                cancellationTokenSource.Cancel();
            }

            if (!messageBus.QueueMessage(new TestCaseFinished(this, 0m, 1, 0, 1)))
            {
                cancellationTokenSource.Cancel();
            }

            return Task.FromResult(new RunSummary { Total = 1, Skipped = 1 });
        }
    }
}

[Collection(RedisTestGroup.Name)]
public sealed class RedisTransportContractTests(RedisSharedContainerFixture fixture)
    : TransportContractTests
{
    private readonly string _keyPrefix = RedisSharedContainerFixture.NewPrefix();

    internal static readonly FrozenDictionary<string, string> ContractSkipWhitelist =
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            [nameof(Queue_Full_PublishWaits_ResumesAfterConsume)] =
                "Redis Streams are broker-backed without client-bounded QueueCapacity backpressure; covered by prefetch bounds and throughput tests.",
            [nameof(Queue_Full_PublishWaits_CancellationUnblocks)] =
                "Redis Streams are broker-backed without client-bounded QueueCapacity backpressure.",
            [nameof(Stop_QueuedNotStarted_Discarded)] =
                "Replaced by Redis_Stop_QueuedNotStarted_RedeliveredAfterRestart because Redis Streams persist entries on the server across consumer Stop.",
            [nameof(Provision_Idempotent_SameSet_NoDuplicateBindings)] =
                "Replaced by Redis_Provision_Idempotent_SameSet_NoDuplicateGroups because Redis transport creates consumer groups rather than broker bindings.",
        }.ToFrozenDictionary(StringComparer.Ordinal);

    internal static readonly ConcurrentDictionary<string, byte> SkippedContractMethods =
        new(StringComparer.Ordinal);

    private static readonly (string Skipped, string Replacement)[] ExpectedReplacements =
    [
        (nameof(Stop_QueuedNotStarted_Discarded), nameof(Redis_Stop_QueuedNotStarted_RedeliveredAfterRestart)),
        (nameof(Provision_Idempotent_SameSet_NoDuplicateBindings), nameof(Redis_Provision_Idempotent_SameSet_NoDuplicateGroups)),
    ];

    private static readonly TimeSpan RedisSafetyTimeout = RedisSharedContainerFixture.SafetyTimeout;

    protected override IMessageTransport CreateTransport(int? queueCapacity = null)
    {
        var transport = fixture.CreateTransport(_keyPrefix);
        transport.ClaimIdleTime = TimeSpan.FromSeconds(5);
        transport.ClaimInterval = TimeSpan.FromSeconds(1);
        return transport;
    }

    protected override IReadOnlyList<DeadLetterRecord>? GetDeadLetters(IMessageTransport transport, string endpointName)
    {
        // Query Redis directly so post-Stop contract assertions still inspect persisted DLQ entries.
        using var admin = fixture.ConnectAdminAsync().GetAwaiter().GetResult();
        var dlqKey = RedisValidation.FormatDeadLetterStreamKey(_keyPrefix, endpointName);
        var entries = admin.GetDatabase().StreamRange(dlqKey, "-", "+", 1_000);
        if (entries.Length == 0)
        {
            return [];
        }

        return entries
            .Select(entry =>
            {
                var info = RedisEnvelopeMapper.ToDeadLetterMessageInfo(entry);
                return new DeadLetterRecord(
                    new TransportMessage(
                        new MessageEnvelope(
                            info.MessageId,
                            info.MessageType,
                            info.SchemaVersion,
                            "application/octet-stream",
                            info.CreatedAtUtc,
                            info.CorrelationId,
                            null,
                            null,
                            null,
                            null,
                            new Dictionary<string, string>(),
                            Array.Empty<byte>()),
                        "redis",
                        endpointName,
                        1),
                    info.Reason ?? string.Empty,
                    info.ExceptionType);
            })
            .ToArray();
    }

    [Fact]
    public async Task Redis_Stop_QueuedNotStarted_RedeliveredAfterRestart()
    {
        var contract = new MessageContractId("orders.redis.stop-redeliver", 1);
        const string endpointName = "stop-redeliver-ep";
        var contractStreamKey = RedisValidation.FormatContractStreamKey(_keyPrefix, contract);

        var t1Handled = new ConcurrentQueue<string>();
        var firstEntered = NewTcs();
        var releaseFirst = NewTcs();

        await using var t1 = CreateTransport();
        await t1.Start("redis");
        var endpoint = new EndpointDefinition(endpointName, "redis", [contract], PrefetchCount: 4, ConcurrentMessageLimit: 1, Durable: true);
        await t1.Provisioner.Provision(endpoint);

        // Create and start consumer on t1 so prefetched entries actually enter t1's PEL while queued (not started).
        var c1 = t1.CreateConsumer(endpoint, async (msg, _) =>
        {
            t1Handled.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "inflight-1")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task;
            }
        });
        await c1.Start();

        await t1.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "inflight-1"));
        await firstEntered.Task.WaitAsync(RedisSafetyTimeout);

        await t1.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-1"));
        await t1.Publisher.Publish(CreateEnvelope(contract.Name, contract.Version, messageId: "queued-2"));

        // Wait until all 3 entries are read into t1's PEL (1 in-flight + 2 prefetched queued-not-started).
        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var db = admin.GetDatabase();
            var pelDeadline = DateTime.UtcNow + RedisSafetyTimeout;
            while (DateTime.UtcNow < pelDeadline)
            {
                var pending = await db.StreamPendingAsync(contractStreamKey, endpointName);
                if (pending.PendingMessageCount >= 3)
                {
                    break;
                }

                await Task.Delay(25);
            }

            Assert.Equal(3, (await db.StreamPendingAsync(contractStreamKey, endpointName)).PendingMessageCount);
        }

        // Stop t1 while releasing inflight-1; queued-1 and queued-2 must NOT run on t1 and stay in PEL.
        var stopTask = t1.Stop();
        releaseFirst.TrySetResult();
        await stopTask.WaitAsync(RedisSafetyTimeout);

        Assert.Equal(["inflight-1"], t1Handled.ToArray());

        // Advance PEL idle time past ClaimIdleTime (R10-15) while keeping entries on t1's consumer in PEL.
        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var db = admin.GetDatabase();
            var remaining = await db.StreamPendingMessagesAsync(contractStreamKey, endpointName, 10, RedisValue.Null);
            Assert.Equal(2, remaining.Length);
            foreach (var entry in remaining)
            {
                await db.ExecuteAsync(
                    "XCLAIM",
                    contractStreamKey,
                    endpointName,
                    entry.ConsumerName!,
                    0,
                    entry.MessageId,
                    "IDLE",
                    10_000);
            }
        }

        // Start a fresh transport against the same key prefix and consumer group; both PEL entries are reclaimed and delivered.
        var delivered = new ConcurrentQueue<string>();
        var allDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var t2 = CreateTransport();
        await t2.Start("redis");
        await t2.Provisioner.Provision(endpoint);
        var consumer = t2.CreateConsumer(endpoint, (msg, _) =>
        {
            delivered.Enqueue(msg.Envelope.MessageId);
            if (delivered.Count >= 2)
            {
                allDelivered.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        await ((RedisTransport)t2).RunClaimOnceAsync();
        await allDelivered.Task.WaitAsync(RedisSafetyTimeout);
        await consumer.Stop();
        await t2.Stop();

        Assert.Equal(["queued-1", "queued-2"], delivered.ToArray());
    }

    [Fact]
    public async Task Redis_Provision_Idempotent_SameSet_NoDuplicateGroups()
    {
        var c1 = new MessageContractId("orders.redis.prov-a", 1);
        var c2 = new MessageContractId("orders.redis.prov-b", 1);
        const string endpointName = "prov-idempotent-ep";

        await using var transport = fixture.CreateTransport(_keyPrefix);
        await transport.Start("redis");

        var endpoint = new EndpointDefinition(endpointName, "redis", [c1, c2], 4, 1, true);
        await transport.Provisioner.Provision(endpoint);
        await transport.Provisioner.Provision(endpoint);

        await using var admin = await fixture.ConnectAdminAsync();
        var db = admin.GetDatabase();

        foreach (var key in new[]
        {
            RedisValidation.FormatEndpointStreamKey(_keyPrefix, endpointName),
            RedisValidation.FormatContractStreamKey(_keyPrefix, c1),
            RedisValidation.FormatContractStreamKey(_keyPrefix, c2),
        })
        {
            var groups = await db.StreamGroupInfoAsync(key);
            Assert.Single(groups);
            Assert.Equal(endpointName, groups[0].Name);
        }

        await transport.Stop();
    }

    [Fact]
    public void Redis_SkipWhitelist_Exact()
    {
        var expected = new HashSet<string>(StringComparer.Ordinal)
        {
            nameof(Queue_Full_PublishWaits_ResumesAfterConsume),
            nameof(Queue_Full_PublishWaits_CancellationUnblocks),
            nameof(Stop_QueuedNotStarted_Discarded),
            nameof(Provision_Idempotent_SameSet_NoDuplicateBindings),
        };

        Assert.Equal(expected, ContractSkipWhitelist.Keys.ToHashSet(StringComparer.Ordinal));

        string[] forbiddenSkips =
        [
            nameof(PublishConsume_RoundTrip),
            nameof(HandlerThrows_DeadLetteredOnce_NoHotLoop),
            nameof(DeadLetter_ReasonAndExceptionType_NoExceptionMessage),
            nameof(Send_TargetsExactlyOneEndpoint),
            nameof(Send_UnknownEndpoint_RoutedFalse),
            nameof(Provision_SameNameDifferentSet_Throws),
            nameof(HandlerCancelledOnStop_Abandoned_NotDeadLettered),
            nameof(DisposeAsync_WaitsForHandlerAsyncFinallyCleanup),
            nameof(PublishRacingStop_EitherDeliveredDiscardedOrThrows_NoDeadLetter),
        ];

        foreach (var forbidden in forbiddenSkips)
        {
            Assert.False(ContractSkipWhitelist.ContainsKey(forbidden), $"'{forbidden}' must never be skipped.");
            Assert.False(SkippedContractMethods.ContainsKey(forbidden), $"'{forbidden}' was skipped unexpectedly.");
        }

        var baseMethods = typeof(TransportContractTests)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Select(m => m.Name)
            .ToArray();

        foreach (var nonWhitelisted in baseMethods.Except(ContractSkipWhitelist.Keys, StringComparer.Ordinal))
        {
            Assert.False(SkippedContractMethods.ContainsKey(nonWhitelisted), $"Contract test '{nonWhitelisted}' was skipped unexpectedly.");
        }
    }

    [Fact]
    public void Redis_EveryReplacementExists()
    {
        foreach (var (skipped, replacement) in ExpectedReplacements)
        {
            Assert.True(ContractSkipWhitelist.ContainsKey(skipped), $"'{skipped}' has a replacement but is not in ContractSkipWhitelist.");
            var method = typeof(RedisTransportContractTests).GetMethod(
                replacement,
                BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly);
            Assert.NotNull(method);
            var fact = method!.GetCustomAttribute<FactAttribute>();
            Assert.NotNull(fact);
            Assert.True(string.IsNullOrEmpty(fact!.Skip), $"Replacement test '{replacement}' must not be skipped.");
            Assert.Contains(replacement, ContractSkipWhitelist[skipped], StringComparison.Ordinal);
        }
    }
}
