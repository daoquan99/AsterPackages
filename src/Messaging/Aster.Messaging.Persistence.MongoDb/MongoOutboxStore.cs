using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal sealed class MongoOutboxStore : IOutboxStore, IOutboxBatchStore, IOutboxAdmin
{
    private const int MaxClaimRounds = 3;
    private readonly IMongoClient _client;
    private readonly AsterMongoMessagingOptions _options;
    private readonly ILogger<MongoOutboxStore> _logger;
    private readonly MongoTestHooks? _hooks;
    private readonly string _collectionName;

    public MongoOutboxStore(
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> options,
        TimeProvider _,
        ILogger<MongoOutboxStore> logger,
        MongoTestHooks? hooks = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _client = client;
        _options = options.Value;
        _logger = logger;
        _hooks = hooks;
        _collectionName = MongoCollectionNames.OutboxDeliveries(_options.CollectionPrefix);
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
        var eligibleStatuses = new BsonArray { (int)OutboxDeliveryStatus.Pending, (int)OutboxDeliveryStatus.Leased };
        var transportArray = new BsonArray(distinctTransports);

        for (var round = 1; round <= MaxClaimRounds && collected.Count < maxCount; round++)
        {
            var remaining = maxCount - collected.Count;

            var step1Filter = new BsonDocument
            {
                ["status"] = new BsonDocument("$in", eligibleStatuses),
                ["transportName"] = new BsonDocument("$in", transportArray),
                ["$expr"] = new BsonDocument("$lte", new BsonArray { "$nextAttemptAtUtc", "$$NOW" })
            };
            if (excludedIds.Count > 0)
            {
                step1Filter["_id"] = new BsonDocument("$nin", new BsonArray(excludedIds));
            }

            var candidates = await collection
                .Find(step1Filter)
                .Sort(new BsonDocument { ["nextAttemptAtUtc"] = 1, ["createdAtUtc"] = 1 })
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
                var idVal = c["_id"];
                candidateIdArray.Add(idVal);
                excludedIds.Add(idVal);
                var gid = MongoDocumentMapper.BsonToGuid(idVal);
                prevOrder[gid] = (
                    c["nextAttemptAtUtc"].ToUniversalTime(),
                    c["createdAtUtc"].ToUniversalTime());
            }

            var step2Filter = new BsonDocument
            {
                ["_id"] = new BsonDocument("$in", candidateIdArray),
                ["status"] = new BsonDocument("$in", eligibleStatuses),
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
                    ["attemptCount"] = new BsonDocument("$add", new BsonArray { "$attemptCount", 1 })
                }));

            var updateResult = await collection.UpdateManyAsync(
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
                    .Find(step3Filter)
                    .ToListAsync(cancellationToken)
                    .ConfigureAwait(false);

                foreach (var doc in claimedDocs)
                {
                    var delivery = MongoDocumentMapper.ReadClaimedDelivery(doc);
                    var (nextAttempt, createdAt) = prevOrder[delivery.DeliveryId];
                    collected.Add((nextAttempt, createdAt, delivery.DeliveryId, delivery));
                }
            }

            if (candidates.Count < remaining)
            {
                break;
            }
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

    public async Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default)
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
                ["status"] = (int)OutboxDeliveryStatus.Published,
                ["leaseToken"] = BsonNull.Value,
                ["leaseUntilUtc"] = BsonNull.Value,
                ["publishedAtUtc"] = "$$NOW"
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
                        ["publishedAtUtc"] = "$$NOW"
                    }));

                var res = await collection.UpdateManyAsync(filter, update, cancellationToken: cancellationToken)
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

                // R10-12: verify partial batch losses with find({_id ∈ ids, leaseToken ≠ token}).
                var checkFilter = new BsonDocument
                {
                    ["_id"] = new BsonDocument("$in", idArray),
                    ["leaseToken"] = new BsonDocument("$ne", tokenBson)
                };

                var returnedDocs = await collection
                    .Find(checkFilter)
                    .Project(new BsonDocument { ["_id"] = 1, ["status"] = 1, ["publishedAtUtc"] = 1 })
                    .ToListAsync(cancellationToken)
                    .ConfigureAwait(false);

                var publishedCandidates = new List<(Guid Id, DateTime PublishedAt)>();
                foreach (var doc in returnedDocs)
                {
                    if (doc["status"].AsInt32 == (int)OutboxDeliveryStatus.Published)
                    {
                        var pubAt = doc.TryGetValue("publishedAtUtc", out var pa) && pa.IsValidDateTime
                            ? pa.ToUniversalTime()
                            : DateTime.MinValue;
                        publishedCandidates.Add((MongoDocumentMapper.BsonToGuid(doc["_id"]), pubAt));
                    }
                }

                var succeededIds = publishedCandidates
                    .OrderByDescending(x => x.PublishedAt)
                    .Take((int)res.ModifiedCount)
                    .Select(x => x.Id)
                    .ToHashSet();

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
        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delay), delay, "Reschedule delay cannot be negative.");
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
                ["lastError"] = truncatedError is null ? BsonNull.Value : MongoDocumentMapper.WrapLiteral((BsonValue)truncatedError)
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
                ["lastError"] = truncatedError is null ? BsonNull.Value : MongoDocumentMapper.WrapLiteral((BsonValue)truncatedError)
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
            .Match(new BsonDocument("status", (int)OutboxDeliveryStatus.Pending))
            .Group(new BsonDocument
            {
                ["_id"] = BsonNull.Value,
                ["minCreatedAtUtc"] = new BsonDocument("$min", "$createdAtUtc"),
                ["serverNow"] = new BsonDocument("$first", "$$NOW")
            });

        var oldestTask = collection.Aggregate(oldestPipeline, cancellationToken: cancellationToken)
            .FirstOrDefaultAsync(cancellationToken);

        await Task.WhenAll(pendingTask, leasedTask, dlqTask, oldestTask).ConfigureAwait(false);

        TimeSpan? oldestPendingAge = null;
        var oldestDoc = await oldestTask.ConfigureAwait(false);
        if (oldestDoc is not null &&
            oldestDoc.TryGetValue("minCreatedAtUtc", out var minVal) && minVal.IsValidDateTime &&
            oldestDoc.TryGetValue("serverNow", out var nowVal) && nowVal.IsValidDateTime)
        {
            var age = nowVal.ToUniversalTime() - minVal.ToUniversalTime();
            oldestPendingAge = age < TimeSpan.Zero ? TimeSpan.Zero : age;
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
            .Sort(new BsonDocument("deadLetteredAtUtc", -1))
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

        using var session = await _client.StartSessionAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
        session.StartTransaction(new TransactionOptions(
            readConcern: ReadConcern.Snapshot,
            writeConcern: WriteConcern.WMajority,
            readPreference: ReadPreference.Primary));

        try
        {
            var txCollection = GetTransactionalCollection();
            var allForMessage = new BsonDocument("messageId", messageId);
            var statuses = await txCollection
                .Find(session, allForMessage)
                .Project(new BsonDocument("status", 1))
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);

            if (statuses.Count == 0 || statuses.Any(s => s["status"].AsInt32 != (int)OutboxDeliveryStatus.Pending))
            {
                await TryAbortAsync(session).ConfigureAwait(false);
                return false;
            }

            var delRes = await txCollection.DeleteManyAsync(
                session,
                new BsonDocument
                {
                    ["messageId"] = messageId,
                    ["status"] = (int)OutboxDeliveryStatus.Pending
                },
                cancellationToken: cancellationToken).ConfigureAwait(false);

            if (delRes.DeletedCount == 0)
            {
                await TryAbortAsync(session).ConfigureAwait(false);
                return false;
            }

            await session.CommitTransactionAsync(CancellationToken.None).ConfigureAwait(false);
            return true;
        }
        catch
        {
            await TryAbortAsync(session).ConfigureAwait(false);
            throw;
        }
    }

    private static async Task TryAbortAsync(IClientSessionHandle session)
    {
        if (!session.IsInTransaction)
        {
            return;
        }

        try
        {
            await session.AbortTransactionAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (MongoException)
        {
            // Best-effort abort.
        }
    }
}
