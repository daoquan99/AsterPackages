using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Aster.Messaging.Transport.Kafka.IntegrationTests;

/// <summary>
/// Phase 10 P2 integration stress test under Docker Kafka with minimum prefetch queue depth
/// (<see cref="KafkaTransport.PartitionQueueCapacity"/> = 1) and randomly slow consumers.
/// </summary>
[Collection(KafkaSharedFixtures.Name)]
public sealed class KafkaQueueCapacityStressTests(KafkaSharedContainerFixture fixture)
{
    private static readonly TimeSpan StressTimeout = TimeSpan.FromSeconds(120);

    [Fact]
    public async Task QueueCapacityOne_UnderLoadWithSlowConsumers_NoMessageLossNoHangAndContiguousOffsets()
    {
        const int partitionCount = 4;
        const int keyCount = 64;
        const int totalMessages = 2_000;

        var messageType = $"it.kafka.qcap1.{Guid.NewGuid():N}";
        var epName = $"qcap1-ep-{Guid.NewGuid():N}";
        var storedByPartition = new ConcurrentDictionary<TopicPartition, ConcurrentQueue<long>>();
        var pauseCalls = 0;
        var resumeCalls = 0;
        var committedByPartition = new ConcurrentDictionary<int, List<long>>();

        await using var transport = fixture.CreateTransport(
            configure: t =>
            {
                t.PartitionQueueCapacity = 1;
                t.CommitInterval = TimeSpan.FromMilliseconds(200);
                t.ProducerLinger = TimeSpan.FromMilliseconds(5);
                t.ProducerBatchSizeBytes = 65536;
                t.ProducerCompression = KafkaCompression.Lz4;
                t.PortFactory = new ObservingKafkaPortFactory(
                    DefaultKafkaPortFactory.Instance,
                    storedByPartition,
                    onPause: () => Interlocked.Increment(ref pauseCalls),
                    onResume: () => Interlocked.Increment(ref resumeCalls));
                t.TestHooks = new KafkaTestHooks
                {
                    OnOffsetsCommitted = commits =>
                    {
                        foreach (var (_, partition, offset) in commits)
                        {
                            if (offset < 0)
                            {
                                continue;
                            }

                            var list = committedByPartition.GetOrAdd(partition, _ => []);
                            lock (list)
                            {
                                list.Add(offset);
                            }
                        }
                    },
                };
            },
            defaultPartitionCount: partitionCount);

        await transport.Start("kafka");

        var ep = new EndpointDefinition(
            epName,
            "kafka",
            [new MessageContractId(messageType, 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: 4,
            Durable: null);
        await transport.Provisioner.Provision(ep);

        var receivedIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var lastSeqPerKey = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var sequenceViolations = new ConcurrentQueue<string>();
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var pk = msg.Envelope.PartitionKey ?? string.Empty;
            var seq = int.Parse(msg.Envelope.CorrelationId!, CultureInfo.InvariantCulture);

            if (receivedIds.TryAdd(msg.Envelope.MessageId, 1))
            {
                lastSeqPerKey.AddOrUpdate(
                    pk,
                    seq,
                    (_, prev) =>
                    {
                        if (seq <= prev)
                        {
                            sequenceViolations.Enqueue($"{pk}: saw seq {seq} after {prev}");
                        }

                        return seq;
                    });

                // Exercise Pause/Resume hysteresis with deterministic jittered slow consumers (~6% delayed).
                var jitter = Math.Abs(HashCode.Combine(pk, seq)) & 0xF;
                if (jitter == 0)
                {
                    await Task.Delay(12, ct);
                }

                if (receivedIds.Count >= totalMessages)
                {
                    allDone.TrySetResult();
                }
            }
        });

        await consumer.Start();

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;
        var nextSeqByKey = new int[keyCount];
        var batch = new List<TransportBatchItem>(500);
        for (var i = 0; i < totalMessages; i++)
        {
            var keyIdx = i % keyCount;
            var key = $"pk-{keyIdx:D2}";
            var keySeq = ++nextSeqByKey[keyIdx];
            var env = new MessageEnvelope(
                MessageId: $"qcap1-{i:D5}",
                MessageType: messageType,
                SchemaVersion: 1,
                ContentType: "application/json",
                CreatedAtUtc: DateTimeOffset.UtcNow,
                CorrelationId: keySeq.ToString(CultureInfo.InvariantCulture),
                CausationId: null,
                TraceParent: null,
                TenantId: null,
                PartitionKey: key,
                Headers: new Dictionary<string, string>(StringComparer.Ordinal),
                Body: Encoding.UTF8.GetBytes($"{{\"i\":{i}}}"));
            batch.Add(new TransportBatchItem(env, Destination: null));

            if (batch.Count == 500 || i == totalMessages - 1)
            {
                var results = await batchPublisher.PublishBatch(batch);
                Assert.Equal(batch.Count, results.Count);
                Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));
                batch.Clear();
            }
        }

        await allDone.Task.WaitAsync(StressTimeout);

        // Flush final offset commit and wait for clean shutdown.
        await transport.CommitNow();
        await consumer.Stop();
        await transport.Stop();

        Assert.Equal(totalMessages, receivedIds.Count);
        Assert.Empty(sequenceViolations);
        Assert.True(Volatile.Read(ref pauseCalls) > 0, "Expected PartitionQueueCapacity=1 backpressure to trigger Pause.");
        Assert.True(Volatile.Read(ref resumeCalls) > 0, "Expected PartitionQueueCapacity=1 backpressure to trigger Resume.");

        var groupId = transport.ConsumerGroupPrefix + ep.Name;
        var topicPartitions = storedByPartition.Keys.OrderBy(tp => tp.Topic, StringComparer.Ordinal).ThenBy(tp => tp.Partition.Value).ToList();
        Assert.NotEmpty(topicPartitions);

        using var admin = fixture.CreateAdminClient();
        var committed = await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(groupId, topicPartitions)],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });

        var groupPartitions = Assert.Single(committed).Partitions;
        long totalCommitted = 0;

        foreach (var tp in topicPartitions)
        {
            var committedEntry = groupPartitions.Single(gp => gp.TopicPartition == tp);
            var storedList = storedByPartition[tp].ToArray();
            Assert.NotEmpty(storedList);

            // Offsets stored per partition must start at 1 (first message offset 0 + 1) and advance contiguously without gaps or duplicates.
            Assert.Equal(1L, storedList[0]);
            for (var k = 1; k < storedList.Length; k++)
            {
                Assert.Equal(storedList[k - 1] + 1, storedList[k]);
            }

            var expectedEnd = storedList[^1];
            Assert.Equal(expectedEnd, committedEntry.Offset.Value);
            totalCommitted += committedEntry.Offset.Value;

            if (committedByPartition.TryGetValue(tp.Partition.Value, out var commitHistory))
            {
                for (var k = 1; k < commitHistory.Count; k++)
                {
                    Assert.True(
                        commitHistory[k] >= commitHistory[k - 1],
                        $"Non-monotonic commit observed on partition {tp.Partition.Value}: {commitHistory[k - 1]} -> {commitHistory[k]}");
                }
            }
        }

        Assert.Equal(totalMessages, totalCommitted);
    }

    private sealed class ObservingKafkaPortFactory(
        IKafkaPortFactory inner,
        ConcurrentDictionary<TopicPartition, ConcurrentQueue<long>> storedByPartition,
        Action onPause,
        Action onResume) : IKafkaPortFactory
    {
        public IKafkaAdminPort CreateAdmin(AdminClientConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler) =>
            inner.CreateAdmin(config, errorHandler, logHandler);

        public IKafkaProducerPort CreateProducer(ProducerConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler) =>
            inner.CreateProducer(config, errorHandler, logHandler);

        public IKafkaConsumerPort CreateConsumer(
            ConsumerConfig config,
            Action<Error> errorHandler,
            Action<LogMessage> logHandler,
            Action<List<TopicPartition>>? assignedHandler,
            Action<List<TopicPartitionOffset>>? revokedHandler,
            Action<List<TopicPartitionOffset>>? lostHandler,
            Action<CommittedOffsets>? offsetsCommittedHandler)
        {
            var realConsumer = inner.CreateConsumer(
                config,
                errorHandler,
                logHandler,
                assignedHandler,
                revokedHandler,
                lostHandler,
                offsetsCommittedHandler);

            return new ObservingConsumerPort(realConsumer, storedByPartition, onPause, onResume);
        }
    }

    private sealed class ObservingConsumerPort(
        IKafkaConsumerPort inner,
        ConcurrentDictionary<TopicPartition, ConcurrentQueue<long>> storedByPartition,
        Action onPause,
        Action onResume) : IKafkaConsumerPort
    {
        public IReadOnlyList<TopicPartition> Assignment => inner.Assignment;

        public void Subscribe(IEnumerable<string> topics) => inner.Subscribe(topics);

        public void Assign(IEnumerable<TopicPartitionOffset> partitions) => inner.Assign(partitions);

        public void Assign(IEnumerable<TopicPartition> partitions) => inner.Assign(partitions);

        public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) =>
            inner.Consume(cancellationToken);

        public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout) => inner.Consume(timeout);

        public void StoreOffset(TopicPartitionOffset offset)
        {
            var q = storedByPartition.GetOrAdd(offset.TopicPartition, _ => new ConcurrentQueue<long>());
            q.Enqueue(offset.Offset.Value);
            inner.StoreOffset(offset);
        }

        public List<TopicPartitionOffset> Commit() => inner.Commit();

        public void Commit(IEnumerable<TopicPartitionOffset> offsets) => inner.Commit(offsets);

        public void Pause(IEnumerable<TopicPartition> partitions)
        {
            onPause();
            inner.Pause(partitions);
        }

        public void Resume(IEnumerable<TopicPartition> partitions)
        {
            onResume();
            inner.Resume(partitions);
        }

        public void Seek(TopicPartitionOffset tpo) => inner.Seek(tpo);

        public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
            inner.QueryWatermarkOffsets(topicPartition, timeout);

        public void Close() => inner.Close();

        public void Dispose() => inner.Dispose();
    }
}
