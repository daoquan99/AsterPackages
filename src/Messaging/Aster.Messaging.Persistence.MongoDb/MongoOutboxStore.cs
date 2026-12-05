using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal sealed class MongoOutboxStore : IOutboxStore, IOutboxBatchStore, IOutboxAdmin
{
    private const int MaxClaimRounds = 3;
    private static readonly TimeSpan NonUuidSkipWarnCooldown = TimeSpan.FromSeconds(30);
    private static readonly BsonDocument Step3Projection = new()
    {
        ["_id"] = 1,
        ["leaseToken"] = 1,
        ["attemptCount"] = 1,
        ["transportName"] = 1,
        ["destination"] = 1,
        ["routingKey"] = 1,
        ["env"] = 1
    };
    private readonly IMongoClient _client;
    private readonly AsterMongoMessagingOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MongoOutboxStore> _logger;
    private readonly MongoTestHooks? _hooks;
    private readonly string _collectionName;
    private long _lastNonUuidSkipWarnTimestamp = long.MinValue;
    private long _skippedNonUuidCount;

    public MongoOutboxStore(
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> options,
        TimeProvider? timeProvider = null,
        ILogger<MongoOutboxStore>? logger = null,
        MongoTestHooks? hooks = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);

        _client = client;
        _options = options.Value;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger<MongoOutboxStore>.Instance;
        _hooks = hooks;
        _collectionName = MongoCollectionNames.Outbox(_options.CollectionPrefix);
    }

    private IMongoCollection<BsonDocument> GetCollection()
        => _client.GetDatabase(_options.DatabaseName!)
            .GetCollection<BsonDocument>(_collectionName)
            .WithReadConcern(ReadConcern.Majority)
            .WithWriteConcern(WriteConcern.WMajority)
            .WithReadPreference(ReadPreference.Primary);

    private IMongoCollection<BsonDocument> GetTransactionalCollection()
        => _client.GetDatabase(_options.DatabaseName!)
            .GetCollection<BsonDocument>(_collectionName);

    public async Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
        int maxCount,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transports,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxCount, 1);
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "LeaseDuration must be positive.");
        }

        ArgumentNullException.ThrowIfNull(transports);
        var distinctTransports = transports
            .Where(t => !string.IsNullOrWhiteSpace(t))
            .Distinct(StringComparer.Ordinal)
            .ToArray();
        if (distinctTransports.Length == 0)
        {
            return Array.Empty<ClaimedOutboxDelivery>();
        }

        var collection = GetCollection();
        var claimToken = Guid.NewGuid();
        var claimTokenBson = MongoDocumentMapper.GuidToBson(claimToken);
        var leaseMs = Math.Max(1L, (long)Math.Ceiling(leaseDuration.TotalMilliseconds));

        var collected = new List<(DateTime NextAttempt, DateTime CreatedAt, Guid Id, ClaimedOutboxDelivery Delivery)>(maxCount);
        var excludedIds = new List<BsonValue>();
        var transportArray = new BsonArray(distinctTransports);
        IClientSessionHandle? causalSession = null;
        long claimSkippedNonUuid = 0;

        try
        {
            for (var round = 1; round <= MaxClaimRounds && collected.Count < maxCount; round++)
            {
                var remaining = maxCount - collected.Count;

                var idFilter = new BsonDocument("$type", "binData");
                if (excludedIds.Count > 0)
                {
                    idFilter["$nin"] = new BsonArray(excludedIds);
                }

                var step1Filter = new BsonDocument
                {
                    ["status"] = new BsonDocument("$lt", (int)OutboxDeliveryStatus.Published),
                    ["transportName"] = new BsonDocument
                    {
                        ["$type"] = "string",
                        ["$not"] = new BsonDocument("$type", "array"),
                        ["$in"] = transportArray
                    },
                    ["$expr"] = new BsonDocument("$lte", new BsonArray { "$nextAttemptAtUtc", "$$NOW" }),
                    ["_id"] = idFilter
                };

                var candidates = await collection
                    .Find(step1Filter)
                    .Sort(new BsonDocument { ["nextAttemptAtUtc"] = 1, ["createdAtUtc"] = 1, ["_id"] = 1 })
                    .Project(new BsonDocument { ["_id"] = 1, ["nextAttemptAtUtc"] = 1, ["createdAtUtc"] = 1 })
                    .Limit(remaining)
                    .ToListAsync(cancellationToken)
                    .ConfigureAwait(false);

                if (candidates.Count == 0)
                {
                    break;
                }

                _hooks?.OnClaimRound?.Invoke(round);

                var candidateIdArray = new BsonArray(candidates.Count);
                var prevOrder = new Dictionary<Guid, (DateTime NextAttempt, DateTime CreatedAt)>(candidates.Count);
                foreach (var c in candidates)
                {
                    var idVal = c.GetValue("_id", BsonNull.Value);
                    excludedIds.Add(idVal);
                    if (!MongoDocumentMapper.TryBsonToGuid(idVal, out var gid))
                    {
                        claimSkippedNonUuid++;
                        continue;
                    }

                    candidateIdArray.Add(idVal);
                    var nextAttempt = c.TryGetValue("nextAttemptAtUtc", out var na) && na.IsValidDateTime
                        ? na.ToUniversalTime()
                        : DateTime.MinValue;
                    var createdAt = c.TryGetValue("createdAtUtc", out var ca) && ca.IsValidDateTime
                        ? ca.ToUniversalTime()
                        : DateTime.MinValue;
                    prevOrder[gid] = (nextAttempt, createdAt);
                }

                if (candidateIdArray.Count > 0)
                {
                    // Run steps 2 and 3 in a causally-consistent session with ReadConcern.Majority so step 3 always
                    // observes step 2's lease write even across a primary failover. If the process terminates between
                    // step 2 and step 3, leased rows remain status=Leased with attemptCount+1 until lease expiry.
                    causalSession ??= await _client.StartSessionAsync(
                        new ClientSessionOptions { CausalConsistency = true },
                        cancellationToken).ConfigureAwait(false);

                    var step2Filter = new BsonDocument
                    {
                        ["_id"] = new BsonDocument("$in", candidateIdArray),
                        ["status"] = new BsonDocument("$lt", (int)OutboxDeliveryStatus.Published),
                        ["$expr"] = new BsonDocument("$lte", new BsonArray { "$nextAttemptAtUtc", "$$NOW" })
                    };

                    var leaseDeadlineExpr = new BsonDocument("$dateAdd", new BsonDocument
                    {
                        ["startDate"] = "$$NOW",
                        ["unit"] = "millisecond",
                        ["amount"] = leaseMs
                    });

                    var step2Update = new EmptyPipelineDefinition<BsonDocument>()
                        .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
                        {
                            ["status"] = (int)OutboxDeliveryStatus.Leased,
                            ["leaseToken"] = MongoDocumentMapper.WrapLiteral(claimTokenBson),
                            ["leaseUntilUtc"] = leaseDeadlineExpr,
                            ["nextAttemptAtUtc"] = leaseDeadlineExpr,
                            ["attemptCount"] = new BsonDocument("$cond", new BsonArray
                            {
                                new BsonDocument("$isNumber", "$attemptCount"),
                                new BsonDocument("$add", new BsonArray { "$attemptCount", 1 }),
                                1
                            })
                        }));

                    var updateResult = await collection.UpdateManyAsync(
                        causalSession,
                        step2Filter,
                        step2Update,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    if (updateResult.ModifiedCount > 0)
                    {
                        var step3Filter = new BsonDocument
                        {
                            ["_id"] = new BsonDocument("$in", candidateIdArray),
                            ["leaseToken"] = claimTokenBson,
                            ["status"] = (int)OutboxDeliveryStatus.Leased
                        };

                        var claimedDocs = await collection
                            .Find(causalSession, step3Filter)
                            .Project(Step3Projection)
                            .ToListAsync(cancellationToken)
                            .ConfigureAwait(false);

                        foreach (var doc in claimedDocs)
                        {
                            var delivery = MongoDocumentMapper.ReadClaimedDelivery(doc);
                            var (nextAttempt, createdAt) = prevOrder.TryGetValue(delivery.DeliveryId, out var order)
                                ? order
                                : (DateTime.MinValue, DateTime.MinValue);
                            collected.Add((nextAttempt, createdAt, delivery.DeliveryId, delivery));
                        }
                    }
                }

                if (candidates.Count < remaining)
                {
                    break;
                }
            }
        }
        finally
        {
            if (claimSkippedNonUuid > 0)
            {
                RecordAndMaybeWarnNonUuidSkipped(claimSkippedNonUuid, collection.CollectionNamespace.CollectionName);
            }

            causalSession?.Dispose();
        }

        if (collected.Count > 1)
        {
            collected.Sort(static (a, b) =>
            {
                var cmp = a.NextAttempt.CompareTo(b.NextAttempt);
                if (cmp != 0)
                {
                    return cmp;
                }

                cmp = a.CreatedAt.CompareTo(b.CreatedAt);
                return cmp != 0 ? cmp : a.Id.CompareTo(b.Id);
            });
        }

        var result = new List<ClaimedOutboxDelivery>(collected.Count);
        foreach (var item in collected)
        {
            result.Add(item.Delivery);
        }

        return result;
    }

    private void RecordAndMaybeWarnNonUuidSkipped(long skippedCount, string collectionName)
    {
        Interlocked.Add(ref _skippedNonUuidCount, skippedCount);
        var nowTimestamp = _timeProvider.GetTimestamp();

        while (true)
        {
            var lastTimestamp = Volatile.Read(ref _lastNonUuidSkipWarnTimestamp);
            if (lastTimestamp != long.MinValue &&
                _timeProvider.GetElapsedTime(lastTimestamp, nowTimestamp) < NonUuidSkipWarnCooldown)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _lastNonUuidSkipWarnTimestamp, nowTimestamp, lastTimestamp) == lastTimestamp)
            {
                var countToReport = Interlocked.Exchange(ref _skippedNonUuidCount, 0);
                if (countToReport > 0)
                {
                    MongoLog.SkippedNonUuidOutboxDocumentsWarning(_logger, collectionName, countToReport);
                }

                return;
            }
        }
    }

    public async Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default)
    {
        var tokenBson = MongoDocumentMapper.GuidToBson(leaseToken);
        var filter = new BsonDocument
        {
            ["_id"] = MongoDocumentMapper.GuidToBson(deliveryId),
            ["leaseToken"] = tokenBson,
            ["status"] = (int)OutboxDeliveryStatus.Leased
        };

        var update = new EmptyPipelineDefinition<BsonDocument>()
            .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
            {
                ["status"] = (int)OutboxDeliveryStatus.Published,
                ["leaseToken"] = BsonNull.Value,
                ["leaseUntilUtc"] = BsonNull.Value,
                ["publishedLeaseToken"] = MongoDocumentMapper.WrapLiteral(tokenBson),
                ["publishedAtUtc"] = "$$NOW",
                ["lastError"] = BsonNull.Value
            }));

        var res = await GetCollection().UpdateOneAsync(filter, update, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        return res.ModifiedCount == 1;
    }

    public async Task<IReadOnlyList<Guid>> MarkPublishedBatch(
        IReadOnlyList<OutboxLeaseRef> deliveries,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deliveries);
        if (deliveries.Count > MongoValidation.MaxBatchDeliveries)
        {
            throw new ArgumentOutOfRangeException(
                nameof(deliveries),
                deliveries.Count,
                $"MarkPublishedBatch accepts at most {MongoValidation.MaxBatchDeliveries} deliveries per call.");
        }

        if (deliveries.Count == 0)
        {
            return Array.Empty<Guid>();
        }

        var collection = GetCollection();
        var lost = new List<Guid>();
        using var causalSession = await _client.StartSessionAsync(
            new ClientSessionOptions { CausalConsistency = true },
            cancellationToken).ConfigureAwait(false);

        for (var offset = 0; offset < deliveries.Count; offset += MongoValidation.BatchChunkSize)
        {
            var chunkEnd = Math.Min(deliveries.Count, offset + MongoValidation.BatchChunkSize);
            var byToken = new Dictionary<Guid, List<OutboxLeaseRef>>();
            for (var i = offset; i < chunkEnd; i++)
            {
                var item = deliveries[i];
                if (!byToken.TryGetValue(item.LeaseToken, out var list))
                {
                    list = [];
                    byToken[item.LeaseToken] = list;
                }

                list.Add(item);
            }

            foreach (var (leaseToken, group) in byToken)
            {
                var tokenBson = MongoDocumentMapper.GuidToBson(leaseToken);
                var distinctIds = group.Select(g => g.DeliveryId).Distinct().ToList();
                var idArray = new BsonArray(distinctIds.Select(MongoDocumentMapper.GuidToBson));

                var filter = new BsonDocument
                {
                    ["_id"] = new BsonDocument("$in", idArray),
                    ["leaseToken"] = tokenBson,
                    ["status"] = (int)OutboxDeliveryStatus.Leased
                };

                var update = new EmptyPipelineDefinition<BsonDocument>()
                    .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
                    {
                        ["status"] = (int)OutboxDeliveryStatus.Published,
                        ["leaseToken"] = BsonNull.Value,
                        ["leaseUntilUtc"] = BsonNull.Value,
                        ["publishedLeaseToken"] = MongoDocumentMapper.WrapLiteral(tokenBson),
                        ["publishedAtUtc"] = "$$NOW",
                        ["lastError"] = BsonNull.Value
                    }));

                var res = await collection.UpdateManyAsync(causalSession, filter, update, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);

                if (res.ModifiedCount == distinctIds.Count && group.Count == distinctIds.Count)
                {
                    continue;
                }

                if (res.ModifiedCount == 0)
                {
                    foreach (var item in group)
                    {
                        lost.Add(item.DeliveryId);
                    }

                    continue;
                }

                // Identify exact deliveries published by this token via publishedLeaseToken (immune to concurrent/same-ms publishes).
                var checkFilter = new BsonDocument
                {
                    ["_id"] = new BsonDocument("$in", idArray),
                    ["status"] = (int)OutboxDeliveryStatus.Published,
                    ["publishedLeaseToken"] = tokenBson
                };

                var succeededDocs = await collection
                    .Find(causalSession, checkFilter)
                    .Project(new BsonDocument("_id", 1))
                    .ToListAsync(cancellationToken)
                    .ConfigureAwait(false);

                var succeededIds = new HashSet<Guid>(succeededDocs.Count);
                foreach (var doc in succeededDocs)
                {
                    if (MongoDocumentMapper.TryBsonToGuid(doc.GetValue("_id", BsonNull.Value), out var gid))
                    {
                        succeededIds.Add(gid);
                    }
                }

                var consumedSuccess = new HashSet<Guid>();
                foreach (var item in group)
                {
                    if (!succeededIds.Contains(item.DeliveryId) || !consumedSuccess.Add(item.DeliveryId))
                    {
                        lost.Add(item.DeliveryId);
                    }
                }
            }
        }

        return lost;
    }

    public async Task<bool> Reschedule(
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (delay < TimeSpan.Zero)
        {
            delay = TimeSpan.Zero;
        }

        var delayMs = (long)Math.Ceiling(delay.TotalMilliseconds);
        var truncatedError = MongoValidation.TruncateError(error);

        var filter = new BsonDocument
        {
            ["_id"] = MongoDocumentMapper.GuidToBson(deliveryId),
            ["leaseToken"] = MongoDocumentMapper.GuidToBson(leaseToken),
            ["status"] = (int)OutboxDeliveryStatus.Leased
        };

        var nextAttemptExpr = delayMs == 0
            ? (BsonValue)"$$NOW"
            : new BsonDocument("$dateAdd", new BsonDocument
            {
                ["startDate"] = "$$NOW",
                ["unit"] = "millisecond",
                ["amount"] = delayMs
            });

        var update = new EmptyPipelineDefinition<BsonDocument>()
            .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
            {
                ["status"] = (int)OutboxDeliveryStatus.Pending,
                ["leaseToken"] = BsonNull.Value,
                ["leaseUntilUtc"] = BsonNull.Value,
                ["nextAttemptAtUtc"] = nextAttemptExpr,
                ["lastError"] = MongoDocumentMapper.WrapLiteral((BsonValue)truncatedError)
            }));

        var res = await GetCollection().UpdateOneAsync(filter, update, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        return res.ModifiedCount == 1;
    }

    public async Task<bool> MarkDeadLettered(
        Guid deliveryId,
        Guid leaseToken,
        string error,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(error);
        var truncatedError = MongoValidation.TruncateError(error);

        var filter = new BsonDocument
        {
            ["_id"] = MongoDocumentMapper.GuidToBson(deliveryId),
            ["leaseToken"] = MongoDocumentMapper.GuidToBson(leaseToken),
            ["status"] = (int)OutboxDeliveryStatus.Leased
        };

        var update = new EmptyPipelineDefinition<BsonDocument>()
            .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
            {
                ["status"] = (int)OutboxDeliveryStatus.DeadLettered,
                ["leaseToken"] = BsonNull.Value,
                ["leaseUntilUtc"] = BsonNull.Value,
                ["deadLetteredAtUtc"] = "$$NOW",
                ["lastError"] = MongoDocumentMapper.WrapLiteral((BsonValue)truncatedError)
            }));

        var res = await GetCollection().UpdateOneAsync(filter, update, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        return res.ModifiedCount == 1;
    }

    public async Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default)
    {
        var filter = new BsonDocument
        {
            ["_id"] = MongoDocumentMapper.GuidToBson(deliveryId),
            ["leaseToken"] = MongoDocumentMapper.GuidToBson(leaseToken),
            ["status"] = (int)OutboxDeliveryStatus.Leased
        };

        var update = new EmptyPipelineDefinition<BsonDocument>()
            .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
            {
                ["status"] = (int)OutboxDeliveryStatus.Pending,
                ["attemptCount"] = new BsonDocument("$max", new BsonArray
                {
                    0,
                    new BsonDocument("$subtract", new BsonArray { "$attemptCount", 1 })
                }),
                ["leaseToken"] = BsonNull.Value,
                ["leaseUntilUtc"] = BsonNull.Value,
                ["nextAttemptAtUtc"] = "$$NOW"
            }));

        var res = await GetCollection().UpdateOneAsync(filter, update, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        return res.ModifiedCount == 1;
    }

    public async Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default)
    {
        var collection = GetCollection();

        var pendingTask = collection.CountDocumentsAsync(
            new BsonDocument("status", (int)OutboxDeliveryStatus.Pending),
            cancellationToken: cancellationToken);
        var leasedTask = collection.CountDocumentsAsync(
            new BsonDocument("status", (int)OutboxDeliveryStatus.Leased),
            cancellationToken: cancellationToken);
        var dlqTask = collection.CountDocumentsAsync(
            new BsonDocument("status", (int)OutboxDeliveryStatus.DeadLettered),
            cancellationToken: cancellationToken);

        var oldestPipeline = new EmptyPipelineDefinition<BsonDocument>()
            .Match(new BsonDocument
            {
                ["status"] = (int)OutboxDeliveryStatus.Pending,
                ["$expr"] = new BsonDocument("$lte", new BsonArray { "$nextAttemptAtUtc", "$$NOW" })
            })
            .Sort(new BsonDocument("nextAttemptAtUtc", 1))
            .Limit(1)
            .Project(new BsonDocument
            {
                ["_id"] = 0,
                ["ageMs"] = new BsonDocument("$subtract", new BsonArray { "$$NOW", "$nextAttemptAtUtc" })
            });

        var oldestTask = collection.Aggregate(oldestPipeline, cancellationToken: cancellationToken)
            .FirstOrDefaultAsync(cancellationToken);

        await Task.WhenAll(pendingTask, leasedTask, dlqTask, oldestTask).ConfigureAwait(false);

        TimeSpan? oldestPendingAge = null;
        var oldestDoc = await oldestTask.ConfigureAwait(false);
        if (oldestDoc is not null &&
            oldestDoc.TryGetValue("ageMs", out var ageVal) &&
            (ageVal.IsInt64 || ageVal.IsInt32 || ageVal.IsDouble))
        {
            var ms = ageVal.ToDouble();
            oldestPendingAge = ms <= 0 ? TimeSpan.Zero : TimeSpan.FromMilliseconds(ms);
        }

        return new OutboxStatistics(
            Pending: await pendingTask.ConfigureAwait(false),
            Leased: await leasedTask.ConfigureAwait(false),
            DeadLettered: await dlqTask.ConfigureAwait(false),
            OldestPendingAge: oldestPendingAge);
    }

    public async Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(
        int maxCount = 100,
        CancellationToken cancellationToken = default)
    {
        if (maxCount < 1 || maxCount > MongoValidation.MaxAdminQueryCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxCount),
                maxCount,
                $"maxCount must be between 1 and {MongoValidation.MaxAdminQueryCount}.");
        }

        var docs = await GetCollection()
            .Find(new BsonDocument("status", (int)OutboxDeliveryStatus.DeadLettered))
            .Sort(new BsonDocument { ["deadLetteredAtUtc"] = 1, ["createdAtUtc"] = 1, ["_id"] = 1 })
            .Limit(maxCount)
            .ToListAsync(cancellationToken)
            .ConfigureAwait(false);

        var result = new List<OutboxDeadLetteredDelivery>(docs.Count);
        foreach (var doc in docs)
        {
            result.Add(MongoDocumentMapper.ReadDeadLetteredDelivery(doc));
        }

        return result;
    }

    public async Task<int> Replay(IReadOnlyCollection<Guid> deliveryIds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deliveryIds);
        if (deliveryIds.Count > MongoValidation.MaxAdminQueryCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(deliveryIds),
                deliveryIds.Count,
                $"Replay accepts at most {MongoValidation.MaxAdminQueryCount} delivery IDs per call.");
        }

        if (deliveryIds.Count == 0)
        {
            return 0;
        }

        var idArray = new BsonArray(deliveryIds.Distinct().Select(MongoDocumentMapper.GuidToBson));
        var filter = new BsonDocument
        {
            ["_id"] = new BsonDocument("$in", idArray),
            ["status"] = (int)OutboxDeliveryStatus.DeadLettered
        };

        var update = new EmptyPipelineDefinition<BsonDocument>()
            .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
            {
                ["status"] = (int)OutboxDeliveryStatus.Pending,
                ["attemptCount"] = 0,
                ["leaseToken"] = BsonNull.Value,
                ["leaseUntilUtc"] = BsonNull.Value,
                ["deadLetteredAtUtc"] = BsonNull.Value,
                ["lastError"] = BsonNull.Value,
                ["nextAttemptAtUtc"] = "$$NOW"
            }));

        var res = await GetCollection().UpdateManyAsync(filter, update, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        return (int)res.ModifiedCount;
    }

    public async Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        if (messageId.Length > MongoValidation.MaxMessageIdLength)
        {
            return false;
        }

        using var session = await _client.StartSessionAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
        session.StartTransaction(new TransactionOptions(
            readConcern: ReadConcern.Snapshot,
            writeConcern: WriteConcern.WMajority,
            readPreference: ReadPreference.Primary));

        try
        {
            var txCollection = GetTransactionalCollection();
            var matched = await txCollection
                .Find(session, new BsonDocument("env.id", messageId))
                .Project(new BsonDocument { ["outboxMessageId"] = 1, ["status"] = 1 })
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);

            if (matched.Count == 0)
            {
                await MongoTransactionHelper.TryAbortTransactionAsync(session).ConfigureAwait(false);
                return false;
            }

            var outboxMessageIds = new List<BsonValue>();
            var seenMsgIds = new HashSet<Guid>();
            foreach (var doc in matched)
            {
                if (doc.TryGetValue("status", out var statusVal) &&
                    statusVal.ToInt32() != (int)OutboxDeliveryStatus.Pending)
                {
                    await MongoTransactionHelper.TryAbortTransactionAsync(session).ConfigureAwait(false);
                    return false;
                }

                if (doc.TryGetValue("outboxMessageId", out var msgIdVal) &&
                    MongoDocumentMapper.TryBsonToGuid(msgIdVal, out var msgGuid) &&
                    seenMsgIds.Add(msgGuid))
                {
                    outboxMessageIds.Add(msgIdVal);
                }
            }

            BsonDocument targetFilter;
            if (outboxMessageIds.Count > 0)
            {
                var msgIdArray = new BsonArray(outboxMessageIds);
                var allSiblings = await txCollection
                    .Find(session, new BsonDocument("outboxMessageId", new BsonDocument("$in", msgIdArray)))
                    .Project(new BsonDocument("status", 1))
                    .ToListAsync(cancellationToken)
                    .ConfigureAwait(false);

                if (allSiblings.Count == 0 || allSiblings.Any(s => s["status"].ToInt32() != (int)OutboxDeliveryStatus.Pending))
                {
                    await MongoTransactionHelper.TryAbortTransactionAsync(session).ConfigureAwait(false);
                    return false;
                }

                targetFilter = new BsonDocument
                {
                    ["$or"] = new BsonArray
                    {
                        new BsonDocument("outboxMessageId", new BsonDocument("$in", msgIdArray)),
                        new BsonDocument("env.id", messageId)
                    }
                };
            }
            else
            {
                targetFilter = new BsonDocument("env.id", messageId);
            }

            var delRes = await txCollection.DeleteManyAsync(
                session,
                targetFilter,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            if (delRes.DeletedCount == 0)
            {
                await MongoTransactionHelper.TryAbortTransactionAsync(session).ConfigureAwait(false);
                return false;
            }

            await MongoTransactionHelper.CommitWithUnknownResultRetryAsync(
                session,
                _logger,
                static (l, attempt, max) => MongoLog.OutboxCancelCommitRetry(l, attempt, max)).ConfigureAwait(false);
            return true;
        }
        catch
        {
            await MongoTransactionHelper.TryAbortTransactionAsync(session).ConfigureAwait(false);
            throw;
        }
    }
}
