using System.Collections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal sealed class MongoMessagingRegistrationMarker;
internal sealed class MongoInboxRegistrationMarker;
internal sealed class MongoSagaStoreRegistrationMarker;

internal sealed class MongoMessagingStartupValidator : IHostedService
{
    private const string OutboxClaimIndexName = "ix_claim";
    private const string OutboxMsgIndexName = "ix_msg";
    private const string OutboxDlqIndexName = "ix_dlq";
    private const string OutboxTtlIndexName = "ix_ttl_published";
    private const string InboxTtlIndexName = "ix_ttl_inbox";
    private const string SagaTtlIndexName = "ix_ttl_sagas";

    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<MongoMessagingStartupValidator> _logger;

    public MongoMessagingStartupValidator(
        IServiceProvider serviceProvider,
        ILogger<MongoMessagingStartupValidator> logger)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _serviceProvider = serviceProvider;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var messagingMarker = _serviceProvider.GetService<MongoMessagingRegistrationMarker>();
        var inboxMarker = _serviceProvider.GetService<MongoInboxRegistrationMarker>();
        var sagaMarker = _serviceProvider.GetService<MongoSagaStoreRegistrationMarker>();

        if (messagingMarker is null && (inboxMarker is not null || sagaMarker is not null))
        {
            var feature = inboxMarker is not null ? "AddAsterMongoInbox" : "AddAsterMongoSagaStore";
            MongoLog.MissingMongoMessagingRegistration(_logger, feature);
            throw new MessagingConfigurationException(
                [$"{feature} requires AddAsterMongoMessaging to be registered."]);
        }

        var client = _serviceProvider.GetService<IMongoClient>()
            ?? throw new MessagingConfigurationException(
                ["IMongoClient must be registered in the service collection before starting ASTER MongoDB persistence."]);

        var options = _serviceProvider.GetRequiredService<IOptions<AsterMongoMessagingOptions>>().Value;
        MongoValidation.ValidateCollectionNamespaces(options.DatabaseName, options.CollectionPrefix);

        await ValidateReplicaSetTopologyAsync(client, options.DatabaseName!, cancellationToken).ConfigureAwait(false);

        CheckRetentionVsHorizon(options);
        CheckInboxAttemptTimeouts();

        await EnsureOrValidateIndexesAsync(client, options, cancellationToken).ConfigureAwait(false);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private async Task ValidateReplicaSetTopologyAsync(
        IMongoClient client,
        string databaseName,
        CancellationToken cancellationToken)
    {
        var adminDb = client.GetDatabase("admin");
        var hello = await adminDb.RunCommandAsync<BsonDocument>(
            new BsonDocument("hello", 1),
            cancellationToken: cancellationToken).ConfigureAwait(false);

        var isReplicaSet = hello.TryGetValue("setName", out var setNameVal)
            && setNameVal.IsString
            && !string.IsNullOrEmpty(setNameVal.AsString);
        var isMongos = hello.TryGetValue("msg", out var msgVal)
            && msgVal.IsString
            && string.Equals(msgVal.AsString, "isdbgrid", StringComparison.Ordinal);

        if (!isReplicaSet && !isMongos)
        {
            MongoLog.StandaloneTopologyNotSupported(_logger, databaseName);
            throw new MessagingConfigurationException(
                [$"MongoDB database '{databaseName}' is standalone and does not support multi-document transactions; configure a replica set or sharded cluster."]);
        }
    }

    private void CheckRetentionVsHorizon(AsterMongoMessagingOptions options)
    {
        var effectiveHorizon = options.ReplayHorizon;
        if (options.ProcessedInboxRetention is { } inboxRetention && inboxRetention < effectiveHorizon)
        {
            MongoLog.InboxRetentionShorterThanHorizon(
                _logger,
                inboxRetention.TotalSeconds,
                effectiveHorizon.TotalSeconds);
        }
    }

    private void CheckInboxAttemptTimeouts()
    {
        var inboxOpts = _serviceProvider.GetService<IOptions<AsterMongoInboxOptions>>()?.Value;
        if (inboxOpts is null || inboxOpts.Consumers.Count == 0)
        {
            return;
        }

        foreach (var (consumerType, attemptTimeout) in MongoRuntimeConfigurationInspector.ReadConsumerAttemptTimeouts(_serviceProvider))
        {
            if (inboxOpts.Consumers.Contains(consumerType) &&
                attemptTimeout.TotalSeconds > MongoValidation.SafeAttemptTimeoutSecondsThreshold)
            {
                MongoLog.AttemptTimeoutExceedsSafeTransactionWindow(
                    _logger,
                    consumerType.FullName ?? consumerType.Name,
                    attemptTimeout.TotalSeconds);
            }
        }
    }

    private async Task EnsureOrValidateIndexesAsync(
        IMongoClient client,
        AsterMongoMessagingOptions options,
        CancellationToken cancellationToken)
    {
        var db = client.GetDatabase(options.DatabaseName!);
        var existingCollections = await (await db.ListCollectionNamesAsync(cancellationToken: cancellationToken).ConfigureAwait(false))
            .ToListAsync(cancellationToken).ConfigureAwait(false);
        var collectionSet = new HashSet<string>(existingCollections, StringComparer.Ordinal);

        var outboxCollName = MongoCollectionNames.OutboxDeliveries(options.CollectionPrefix);
        var inboxCollName = MongoCollectionNames.Inbox(options.CollectionPrefix);
        var sagasCollName = MongoCollectionNames.Sagas(options.CollectionPrefix);

        var outboxSpecs = new List<IndexSpec>
        {
            new(
                OutboxClaimIndexName,
                new BsonDocument { ["status"] = 1, ["nextAttemptAtUtc"] = 1, ["transportName"] = 1, ["createdAtUtc"] = 1 },
                PartialFilter: null),
            new(
                OutboxMsgIndexName,
                new BsonDocument("messageId", 1),
                PartialFilter: null),
            new(
                OutboxDlqIndexName,
                new BsonDocument { ["status"] = 1, ["deadLetteredAtUtc"] = -1 },
                PartialFilter: new BsonDocument("status", (int)OutboxDeliveryStatus.DeadLettered))
        };

        await SyncCollectionIndexesAsync(
            db,
            options,
            outboxCollName,
            collectionSet.Contains(outboxCollName),
            outboxSpecs,
            new TtlSpec(OutboxTtlIndexName, new BsonDocument("publishedAtUtc", 1), options.PublishedOutboxRetention, new BsonDocument("status", (int)OutboxDeliveryStatus.Published)),
            cancellationToken).ConfigureAwait(false);

        await SyncCollectionIndexesAsync(
            db,
            options,
            inboxCollName,
            collectionSet.Contains(inboxCollName),
            [],
            new TtlSpec(InboxTtlIndexName, new BsonDocument("processedAtUtc", 1), options.ProcessedInboxRetention, PartialFilter: null),
            cancellationToken).ConfigureAwait(false);

        await SyncCollectionIndexesAsync(
            db,
            options,
            sagasCollName,
            collectionSet.Contains(sagasCollName),
            [],
            new TtlSpec(SagaTtlIndexName, new BsonDocument("completedAtUtc", 1), options.CompletedSagaRetention, PartialFilter: null),
            cancellationToken).ConfigureAwait(false);
    }

    private async Task SyncCollectionIndexesAsync(
        IMongoDatabase db,
        AsterMongoMessagingOptions options,
        string collectionName,
        bool collectionExists,
        IReadOnlyList<IndexSpec> requiredIndexes,
        TtlSpec ttlSpec,
        CancellationToken cancellationToken)
    {
        if (!collectionExists && !options.CreateIndexes)
        {
            if (requiredIndexes.Count > 0 || ttlSpec.Retention is not null)
            {
                var missingName = requiredIndexes.Count > 0 ? requiredIndexes[0].Name : ttlSpec.Name;
                MongoLog.RequiredIndexMissing(_logger, missingName, collectionName, options.DatabaseName!);
                throw new MessagingConfigurationException(
                    [$"MongoDB collection '{collectionName}' and required index '{missingName}' are missing while CreateIndexes is false."]);
            }

            return;
        }

        var coll = db.GetCollection<BsonDocument>(collectionName);
        var existingByName = new Dictionary<string, BsonDocument>(StringComparer.Ordinal);
        if (collectionExists)
        {
            var existingList = await (await coll.Indexes.ListAsync(cancellationToken).ConfigureAwait(false))
                .ToListAsync(cancellationToken).ConfigureAwait(false);
            foreach (var idx in existingList)
            {
                if (idx.TryGetValue("name", out var n) && n.IsString)
                {
                    existingByName[n.AsString] = idx;
                }
            }
        }

        foreach (var req in requiredIndexes)
        {
            if (!existingByName.TryGetValue(req.Name, out var existing))
            {
                if (!options.CreateIndexes)
                {
                    MongoLog.RequiredIndexMissing(_logger, req.Name, collectionName, options.DatabaseName!);
                    throw new MessagingConfigurationException(
                        [$"Required MongoDB index '{req.Name}' on collection '{collectionName}' is missing while CreateIndexes is false."]);
                }

                var model = CreateIndexModel(req.Name, req.Keys, req.PartialFilter, expireAfter: null);
                await coll.Indexes.CreateOneAsync(model, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            else if (!IndexKeysMatch(existing, req.Keys) && !options.CreateIndexes)
            {
                MongoLog.RequiredIndexMissing(_logger, req.Name, collectionName, options.DatabaseName!);
                throw new MessagingConfigurationException(
                    [$"MongoDB index '{req.Name}' on collection '{collectionName}' has mismatched keys while CreateIndexes is false."]);
            }
        }

        await SyncTtlIndexAsync(db, coll, options, collectionName, existingByName, ttlSpec, cancellationToken).ConfigureAwait(false);
    }

    private async Task SyncTtlIndexAsync(
        IMongoDatabase db,
        IMongoCollection<BsonDocument> coll,
        AsterMongoMessagingOptions options,
        string collectionName,
        Dictionary<string, BsonDocument> existingByName,
        TtlSpec ttl,
        CancellationToken cancellationToken)
    {
        var hasExisting = existingByName.TryGetValue(ttl.Name, out var existingDoc);

        if (ttl.Retention is { } retention)
        {
            var expectedSeconds = (long)Math.Round(retention.TotalSeconds);
            if (!hasExisting)
            {
                if (!options.CreateIndexes)
                {
                    MongoLog.RequiredIndexMissing(_logger, ttl.Name, collectionName, options.DatabaseName!);
                    throw new MessagingConfigurationException(
                        [$"Required MongoDB TTL index '{ttl.Name}' on collection '{collectionName}' is missing while CreateIndexes is false."]);
                }

                var model = CreateIndexModel(ttl.Name, ttl.Keys, ttl.PartialFilter, TimeSpan.FromSeconds(expectedSeconds));
                await coll.Indexes.CreateOneAsync(model, cancellationToken: cancellationToken).ConfigureAwait(false);
                return;
            }

            var currentSeconds = existingDoc!.TryGetValue("expireAfterSeconds", out var expVal)
                ? expVal.ToInt64()
                : -1L;

            if (currentSeconds != expectedSeconds)
            {
                if (!options.CreateIndexes)
                {
                    MongoLog.RequiredIndexMissing(_logger, ttl.Name, collectionName, options.DatabaseName!);
                    throw new MessagingConfigurationException(
                        [$"MongoDB TTL index '{ttl.Name}' on collection '{collectionName}' has expireAfterSeconds={currentSeconds} instead of {expectedSeconds} while CreateIndexes is false."]);
                }

                await db.RunCommandAsync<BsonDocument>(
                    new BsonDocument
                    {
                        ["collMod"] = collectionName,
                        ["index"] = new BsonDocument
                        {
                            ["name"] = ttl.Name,
                            ["expireAfterSeconds"] = expectedSeconds
                        }
                    },
                    cancellationToken: cancellationToken).ConfigureAwait(false);

                MongoLog.TtlIndexModified(_logger, ttl.Name, collectionName, options.DatabaseName!, expectedSeconds);
            }
        }
        else if (hasExisting && options.CreateIndexes)
        {
            await coll.Indexes.DropOneAsync(ttl.Name, cancellationToken).ConfigureAwait(false);
        }
    }

    private static CreateIndexModel<BsonDocument> CreateIndexModel(
        string name,
        BsonDocument keys,
        BsonDocument? partialFilter,
        TimeSpan? expireAfter)
    {
        var opts = new CreateIndexOptions<BsonDocument>
        {
            Name = name,
            ExpireAfter = expireAfter
        };

        if (partialFilter is not null)
        {
            opts.PartialFilterExpression = new BsonDocumentFilterDefinition<BsonDocument>(partialFilter);
        }

        return new CreateIndexModel<BsonDocument>(new BsonDocumentIndexKeysDefinition<BsonDocument>(keys), opts);
    }

    private static bool IndexKeysMatch(BsonDocument existing, BsonDocument expectedKeys)
        => existing.TryGetValue("key", out var keyVal) &&
           keyVal is BsonDocument existingKeys &&
           existingKeys.Equals(expectedKeys);

    private sealed record IndexSpec(string Name, BsonDocument Keys, BsonDocument? PartialFilter);
    private sealed record TtlSpec(string Name, BsonDocument Keys, TimeSpan? Retention, BsonDocument? PartialFilter);
}

internal static class MongoRuntimeConfigurationInspector
{
    public static IReadOnlyList<(Type ConsumerType, TimeSpan AttemptTimeout)> ReadConsumerAttemptTimeouts(IServiceProvider sp)
    {
        try
        {
            var cfgType = Type.GetType("Aster.Messaging.MessagingRuntimeConfiguration, Aster.Messaging", throwOnError: false);
            if (cfgType is null)
            {
                return [];
            }

            var cfg = sp.GetService(cfgType);
            if (cfg is null)
            {
                return [];
            }

            var bindingsObj = cfgType.GetProperty("EndpointBindings")?.GetValue(cfg) as IEnumerable;
            if (bindingsObj is null)
            {
                return [];
            }

            var list = new List<(Type, TimeSpan)>();
            foreach (var binding in bindingsObj)
            {
                if (binding is null)
                {
                    continue;
                }

                var bt = binding.GetType();
                if (bt.GetProperty("ConsumerType")?.GetValue(binding) is not Type consumerType)
                {
                    continue;
                }

                var attemptTimeout = bt.GetProperty("AttemptTimeout")?.GetValue(binding) as TimeSpan?;
                if (attemptTimeout is null)
                {
                    var retryPolicy = bt.GetProperty("RetryPolicy")?.GetValue(binding);
                    if (retryPolicy is not null)
                    {
                        attemptTimeout = retryPolicy.GetType().GetProperty(
                            "AttemptTimeout",
                            System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)
                            ?.GetValue(retryPolicy) as TimeSpan?;
                    }
                }

                if (attemptTimeout is { } timeout)
                {
                    list.Add((consumerType, timeout));
                }
            }

            return list;
        }
        catch
        {
            // Fail open: timeout diagnostics are advisory warnings.
            return [];
        }
    }
}
