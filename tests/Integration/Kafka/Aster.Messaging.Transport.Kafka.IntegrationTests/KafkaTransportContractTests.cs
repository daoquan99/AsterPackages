using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Reflection;
using System.Text;
using Aster.Messaging.Transport.ContractTests;
using Confluent.Kafka;
using Xunit.Abstractions;
using Xunit.Sdk;

[assembly: TestFramework(
    "Aster.Messaging.Transport.Kafka.IntegrationTests.KafkaContractTestFramework",
    "Aster.Messaging.Transport.Kafka.IntegrationTests")]

namespace Aster.Messaging.Transport.Kafka.IntegrationTests;

/// <summary>
/// Skips strictly the 5 whitelisted base contract tests (4 measuring bounded in-process queues/unstarted-discard/per-partition
/// concurrency, plus <c>Provision_Idempotent_SameSet_NoDuplicateBindings</c> per Decision Log R3-K1) and records discovery
/// coverage for assertion in meta-tests.
/// </summary>
public sealed class KafkaContractTestFramework(IMessageSink messageSink) : XunitTestFramework(messageSink)
{
    protected override ITestFrameworkExecutor CreateExecutor(AssemblyName assemblyName) =>
        new KafkaContractTestFrameworkExecutor(assemblyName, SourceInformationProvider, DiagnosticMessageSink);
}

internal sealed class KafkaContractTestFrameworkExecutor(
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
        var contractClassName = typeof(KafkaTransportContractTests).FullName;
        var prepared = new List<IXunitTestCase>();

        foreach (var tc in testCases)
        {
            if (string.Equals(tc.TestMethod.TestClass.Class.Name, contractClassName, StringComparison.Ordinal))
            {
                var methodName = tc.TestMethod.Method.Name;
                KafkaTransportContractTests.DiscoveredContractMethods.TryAdd(methodName, 0);

                if (KafkaTransportContractTests.ContractSkipWhitelist.TryGetValue(methodName, out var skipReason))
                {
                    KafkaTransportContractTests.SkippedContractMethods.TryAdd(methodName, 0);
                    prepared.Add(new SkippedContractTestCase(tc, skipReason));
                    continue;
                }

                if (!string.IsNullOrEmpty(tc.SkipReason))
                {
                    KafkaTransportContractTests.SkippedContractMethods.TryAdd(methodName, 0);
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

[Collection(KafkaSharedFixtures.Name)]
public sealed class KafkaTransportContractTests(KafkaSharedContainerFixture fixture)
    : TransportContractTests, IAsyncLifetime
{
    internal static readonly FrozenDictionary<string, string> ContractSkipWhitelist =
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            [nameof(Queue_Full_PublishWaits_ResumesAfterConsume)] =
                "Kafka brokers persist append-only logs; bounded in-memory queue backpressure is unsupported (Capabilities.Prefetch == false).",
            [nameof(Queue_Full_PublishWaits_CancellationUnblocks)] =
                "Kafka brokers persist append-only logs; bounded in-memory queue backpressure is unsupported (Capabilities.Prefetch == false).",
            [nameof(ConcurrencyLimit_N_ReachesAndNeverExceedsN)] =
                "Kafka orders strictly sequentially within each partition; multi-consumer concurrency requires distinct PartitionKeys across partitions (verified by Kafka_ConcurrencyLimit_KeyedAcrossPartitions).",
            [nameof(Stop_QueuedNotStarted_Discarded)] =
                "Kafka retains uncommitted records durably on broker log; records are redelivered rather than discarded after Stop (verified by Kafka_Stop_QueuedNotStarted_RedeliveredAfterRestart).",
            [nameof(Provision_Idempotent_SameSet_NoDuplicateBindings)] =
                "Kafka does not order records across topics; the base test's sentinel on a second contract topic can overtake the target (Decision Log R3-K1; verified by Kafka_Provision_Idempotent_SameSet_NoDuplicateBindings).",
        }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>Whitelisted base test -> mandatory Kafka replacement test (§3.8, Decision Log R3-K1).</summary>
    internal static readonly FrozenDictionary<string, string> MandatoryReplacements =
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            [nameof(ConcurrencyLimit_N_ReachesAndNeverExceedsN)] = nameof(Kafka_ConcurrencyLimit_KeyedAcrossPartitions),
            [nameof(Stop_QueuedNotStarted_Discarded)] = nameof(Kafka_Stop_QueuedNotStarted_RedeliveredAfterRestart),
            [nameof(Provision_Idempotent_SameSet_NoDuplicateBindings)] = nameof(Kafka_Provision_Idempotent_SameSet_NoDuplicateBindings),
        }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>§3.8 "cấm skip" list.</summary>
    internal static readonly string[] ForbiddenSkips =
    [
        nameof(Send_UnknownEndpoint_RoutedFalse),
        nameof(PublishRacingStop_EitherDeliveredDiscardedOrThrows_NoDeadLetter),
        nameof(HandlerThrows_DeadLetteredOnce_NoHotLoop),
        nameof(Ack_Success_NotRedelivered),
        nameof(Ordering_Limit1_PreservesFifo),
    ];

    internal static readonly ConcurrentDictionary<string, byte> DiscoveredContractMethods = new(StringComparer.Ordinal);
    internal static readonly ConcurrentDictionary<string, byte> SkippedContractMethods = new(StringComparer.Ordinal);

    private readonly List<KafkaTransport> _createdTransports = [];

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var t in _createdTransports)
        {
            try
            {
                // Bounded so a failed test that left a handler blocked cannot hang the whole collection.
                await t.DisposeAsync().AsTask().WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
            }
            catch
            {
            }
        }

        _createdTransports.Clear();
        await fixture.DeleteAllNonInternalTopicsAsync();
    }

    protected override IMessageTransport CreateTransport(int? queueCapacity = null)
    {
        _ = queueCapacity;
        // Contract base tests publish without PartitionKey (null) and verify FIFO ordering; 1 partition models per-partition FIFO.
        var transport = fixture.CreateTransport(
            t =>
            {
                t.CommitInterval = TimeSpan.FromMilliseconds(200);
            },
            defaultPartitionCount: 1);

        _createdTransports.Add(transport);
        return transport;
    }

    protected override IReadOnlyList<DeadLetterRecord> GetDeadLetters(IMessageTransport transport, string endpointName)
    {
        var dlqTopic = $"{endpointName}.dead-letter";
        using var admin = fixture.CreateAdminClient();
        var meta = admin.GetMetadata(dlqTopic, TimeSpan.FromSeconds(5));
        var topicMeta = meta.Topics.FirstOrDefault(t => string.Equals(t.Topic, dlqTopic, StringComparison.Ordinal));
        if (topicMeta is null || topicMeta.Error.Code == ErrorCode.UnknownTopicOrPart || topicMeta.Partitions.Count == 0)
        {
            return [];
        }

        var cfg = new ConsumerConfig
        {
            BootstrapServers = fixture.BootstrapServers,
            GroupId = $"ct-dlq-read.{Guid.NewGuid():N}",
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            IsolationLevel = IsolationLevel.ReadCommitted,
            EnablePartitionEof = true,
            AllowAutoCreateTopics = false,
        };

        using var consumer = new ConsumerBuilder<byte[]?, byte[]>(cfg).Build();
        var targets = new List<(TopicPartition Partition, long Low, long High)>();
        foreach (var p in topicMeta.Partitions.OrderBy(static p => p.PartitionId))
        {
            var tp = new TopicPartition(dlqTopic, p.PartitionId);
            var wm = consumer.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(5));
            if (wm.High.Value > wm.Low.Value)
            {
                targets.Add((tp, wm.Low.Value, wm.High.Value));
            }
        }

        if (targets.Count == 0)
        {
            return [];
        }

        consumer.Assign(targets.Select(static t => new TopicPartitionOffset(t.Partition, new Offset(t.Low))));
        var remaining = targets.ToDictionary(static t => t.Partition, static t => t.High);
        var records = new List<DeadLetterRecord>();
        var nullPolls = 0;

        while (remaining.Count > 0)
        {
            var cr = consumer.Consume(TimeSpan.FromSeconds(2));
            if (cr is null)
            {
                if (++nullPolls >= 3)
                {
                    break;
                }

                continue;
            }

            nullPolls = 0;
            if (cr.IsPartitionEOF)
            {
                remaining.Remove(cr.TopicPartition);
                continue;
            }

            if (!remaining.TryGetValue(cr.TopicPartition, out var high))
            {
                continue;
            }

            if (cr.Offset.Value >= high)
            {
                remaining.Remove(cr.TopicPartition);
                continue;
            }

            if (cr.Message is not null)
            {
                var tm = KafkaEnvelopeMapper.FromConsumeResult(cr, transportName: "kafka", endpointName: endpointName, deliveryCount: 1);
                var reason = ReadUtf8Header(cr.Message.Headers, AsterHeaders.DeadLetterReason) ?? string.Empty;
                var exType = ReadUtf8Header(cr.Message.Headers, AsterHeaders.ExceptionType);
                if (string.IsNullOrEmpty(exType))
                {
                    exType = null;
                }

                records.Add(new DeadLetterRecord(tm, reason, exType));
            }

            if (cr.Offset.Value + 1 >= high)
            {
                remaining.Remove(cr.TopicPartition);
            }
        }

        return records;
    }

    [Fact]
    public void ContractSuite_SkippedTests_MatchWhitelist()
    {
        var expected = new HashSet<string>(StringComparer.Ordinal)
        {
            nameof(Queue_Full_PublishWaits_ResumesAfterConsume),
            nameof(Queue_Full_PublishWaits_CancellationUnblocks),
            nameof(ConcurrencyLimit_N_ReachesAndNeverExceedsN),
            nameof(Stop_QueuedNotStarted_Discarded),
            nameof(Provision_Idempotent_SameSet_NoDuplicateBindings),
        };

        Assert.Equal(expected, ContractSkipWhitelist.Keys.ToHashSet(StringComparer.Ordinal));

        var baseContractMethods = typeof(TransportContractTests)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Select(static m => m.Name)
            .ToHashSet(StringComparer.Ordinal);

        Assert.Subset(baseContractMethods, expected);

        // When the full class/assembly runs, confirm the runner skipped literally the exact whitelist.
        if (DiscoveredContractMethods.Count >= baseContractMethods.Count)
        {
            Assert.Equal(expected, SkippedContractMethods.Keys.ToHashSet(StringComparer.Ordinal));
        }
        else
        {
            Assert.Subset(expected, SkippedContractMethods.Keys.ToHashSet(StringComparer.Ordinal));
        }
    }

    [Fact]
    public void ReplacedContractTests_HaveMandatoryReplacementFacts()
    {
        foreach (var (skipped, replacement) in MandatoryReplacements)
        {
            Assert.True(ContractSkipWhitelist.ContainsKey(skipped), $"'{skipped}' has a replacement but is not whitelisted.");

            var method = typeof(KafkaTransportContractTests).GetMethod(
                replacement,
                BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly);
            Assert.True(method is not null, $"Mandatory replacement '{replacement}' for '{skipped}' is missing.");
            Assert.NotNull(method!.GetCustomAttribute<FactAttribute>());
            Assert.Null(method.GetCustomAttribute<FactAttribute>()!.Skip);
            Assert.Contains(replacement, ContractSkipWhitelist[skipped], StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ForbiddenSkips_NotSkipped()
    {
        foreach (var forbidden in ForbiddenSkips)
        {
            Assert.False(ContractSkipWhitelist.ContainsKey(forbidden), $"'{forbidden}' is on the §3.8 forbidden-skip list.");
            Assert.False(SkippedContractMethods.ContainsKey(forbidden), $"'{forbidden}' was skipped.");
        }

        var baseContractMethods = typeof(TransportContractTests)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Select(static m => m.Name)
            .ToHashSet(StringComparer.Ordinal);

        var nonWhitelisted = baseContractMethods.Except(ContractSkipWhitelist.Keys, StringComparer.Ordinal).ToArray();
        Assert.NotEmpty(nonWhitelisted);

        foreach (var methodName in nonWhitelisted)
        {
            Assert.False(ContractSkipWhitelist.ContainsKey(methodName), $"Contract test '{methodName}' must not be in skip whitelist.");
            Assert.False(SkippedContractMethods.ContainsKey(methodName), $"Contract test '{methodName}' was skipped unexpectedly.");
        }
    }

    /// <summary>
    /// Kafka form of <c>Provision_Idempotent_SameSet_NoDuplicateBindings</c>. The base test uses a sentinel on a second
    /// contract topic, but Kafka gives no ordering across topics, so that sentinel can overtake the target. Here the sentinel
    /// follows the target on the same single-partition contract topic (FIFO), which proves "delivered exactly once after a
    /// repeated Provision" deterministically. Mandatory whitelist replacement (Decision Log R3-K1).
    /// </summary>
    [Fact]
    public async Task Kafka_Provision_Idempotent_SameSet_NoDuplicateBindings()
    {
        var transport = CreateTransport();
        await transport.Start("default");

        var c1 = new MessageContractId("idem.a", 1);
        var c2 = new MessageContractId("idem.b", 1);
        var ep1 = new EndpointDefinition("idem-ep", "default", [c1, c2], null, 1, null);
        var ep2 = new EndpointDefinition("idem-ep", "default", [c2, c1], null, 1, null);
        await transport.Provisioner.Provision(ep1);
        await transport.Provisioner.Provision(ep2);

        var count = 0;
        var sentinelDone = NewTcs();
        var secondSentinelDone = NewTcs();
        await using var consumer = transport.CreateConsumer(ep1, (m, _) =>
        {
            if (m.Envelope.MessageId == "target")
            {
                Interlocked.Increment(ref count);
            }
            else if (m.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
            else if (m.Envelope.MessageId == "sentinel-2")
            {
                secondSentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Publish(CreateEnvelope(c1.Name, c1.Version, messageId: "target"));
        await transport.Publisher.Publish(CreateEnvelope(c1.Name, c1.Version, messageId: "sentinel"));

        await sentinelDone.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref count));

        // Second sentinel on the same partition (FIFO) ensures no trailing duplicate delivery arrived after the first sentinel.
        await transport.Publisher.Publish(CreateEnvelope(c1.Name, c1.Version, messageId: "sentinel-2"));
        await secondSentinelDone.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref count));

        await transport.Stop();
    }

    [Fact]
    public async Task Kafka_ConcurrencyLimit_KeyedAcrossPartitions()
    {
        await using var transport = fixture.CreateTransport(defaultPartitionCount: 4);
        await transport.Start("kafka");

        var ep = new EndpointDefinition("conc-keyed", "kafka", [new MessageContractId("orders.created", 1)], null, ConcurrentMessageLimit: 2, null);
        await transport.Provisioner.Provision(ep);

        var current = 0;
        var maxObserved = 0;
        var enteredTwo = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseAll = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var processed = 0;
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            var c = Interlocked.Increment(ref current);
            int prev;
            do
            {
                prev = Volatile.Read(ref maxObserved);
                if (c <= prev)
                {
                    break;
                }
            } while (Interlocked.CompareExchange(ref maxObserved, c, prev) != prev);

            if (c == 2)
            {
                enteredTwo.TrySetResult();
            }

            await releaseAll.Task.WaitAsync(ct);
            Interlocked.Decrement(ref current);
            if (Interlocked.Increment(ref processed) == 8)
            {
                allDone.TrySetResult();
            }
        });
        await consumer.Start();

        // Publish 8 messages with 8 distinct partition keys to hit >= 2 distinct partitions.
        for (var i = 0; i < 8; i++)
        {
            var env = new MessageEnvelope(
                $"msg-{i}",
                "orders.created",
                1,
                "application/json",
                DateTimeOffset.UtcNow,
                null,
                null,
                null,
                null,
                $"distinct-key-{i}-{Guid.NewGuid():N}",
                new Dictionary<string, string>(),
                "{}"u8.ToArray());

            await transport.Publisher.Send(env, "conc-keyed");
        }

        await enteredTwo.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.True(Volatile.Read(ref maxObserved) <= 2);

        releaseAll.TrySetResult();
        await allDone.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        Assert.Equal(2, Volatile.Read(ref maxObserved));
        await transport.Stop();
    }

    [Fact]
    public async Task Kafka_Stop_QueuedNotStarted_RedeliveredAfterRestart()
    {
        var groupPrefix = $"redeliv.{Guid.NewGuid():N}.";
        var ep = new EndpointDefinition("stop-redeliver", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);

        var firstEntered = NewTcs();
        var releaseFirst = NewTcs();
        var t1StartedIds = new ConcurrentQueue<string>();

        await using (var t1 = fixture.CreateTransport(
            t =>
            {
                t.ConsumerGroupPrefix = groupPrefix;
                t.CommitInterval = TimeSpan.FromMilliseconds(200);
            },
            defaultPartitionCount: 1))
        {
            await t1.Start("kafka");
            await t1.Provisioner.Provision(ep);

            await using var c1 = t1.CreateConsumer(ep, async (msg, _) =>
            {
                t1StartedIds.Enqueue(msg.Envelope.MessageId);
                if (msg.Envelope.MessageId == "inflight-1")
                {
                    firstEntered.TrySetResult();
                    await releaseFirst.Task;
                }
            });
            await c1.Start();

            var firstRes = await t1.Publisher.Send(
                CreateEnvelope("orders.created", 1, messageId: "inflight-1", partitionKey: "pk"),
                "stop-redeliver");
            Assert.True(firstRes.Confirmed);
            await firstEntered.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

            // Publish 3 additional messages to the same partition while inflight-1 blocks the worker.
            for (var i = 1; i <= 3; i++)
            {
                var queuedRes = await t1.Publisher.Send(
                    CreateEnvelope("orders.created", 1, messageId: $"queued-{i}", partitionKey: "pk"),
                    "stop-redeliver");
                Assert.True(queuedRes.Confirmed);
            }

            // Stop t1 while inflight-1 is still in flight; unstarted queued messages must not start on t1.
            var stopTask = t1.Stop();
            Assert.False(stopTask.IsCompleted);

            releaseFirst.TrySetResult();
            await stopTask.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
            Assert.Equal(["inflight-1"], t1StartedIds.ToArray());
        }

        var t2ReceivedIds = new ConcurrentQueue<string>();
        var threeQueuedReceived = NewTcs();
        var sentinelReceived = NewTcs();
        var queuedCount = 0;

        await using var t2 = fixture.CreateTransport(
            t =>
            {
                t.ConsumerGroupPrefix = groupPrefix;
                t.CommitInterval = TimeSpan.FromMilliseconds(200);
            },
            defaultPartitionCount: 1);
        await t2.Start("kafka");
        await t2.Provisioner.Provision(ep);

        await using var c2 = t2.CreateConsumer(ep, (msg, _) =>
        {
            t2ReceivedIds.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId.StartsWith("queued-", StringComparison.Ordinal))
            {
                if (Interlocked.Increment(ref queuedCount) == 3)
                {
                    threeQueuedReceived.TrySetResult();
                }
            }
            else if (msg.Envelope.MessageId == "sentinel-after")
            {
                sentinelReceived.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await c2.Start();

        await threeQueuedReceived.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        await t2.Publisher.Send(
            CreateEnvelope("orders.created", 1, messageId: "sentinel-after", partitionKey: "pk"),
            "stop-redeliver");
        await sentinelReceived.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        Assert.Equal(["queued-1", "queued-2", "queued-3", "sentinel-after"], t2ReceivedIds.ToArray());
        Assert.Empty(GetDeadLetters(t2, "stop-redeliver"));
        await t2.Stop();
    }

    private static string? ReadUtf8Header(Headers? headers, string key)
    {
        if (headers is null)
        {
            return null;
        }

        foreach (var h in headers)
        {
            if (string.Equals(h.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                var bytes = h.GetValueBytes();
                return bytes is null ? null : Encoding.UTF8.GetString(bytes);
            }
        }

        return null;
    }
}
