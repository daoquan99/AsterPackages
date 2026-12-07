using System.Globalization;
using Aster.BenchTools;

namespace Aster.LoadHarness;

public enum PublishMode
{
    Individual = 0,
    Batch = 1,
}

public enum KafkaCompressionMode
{
    None = 0,
    Lz4 = 1,
    Zstd = 2,
    Gzip = 3,
    Snappy = 4,
}

public enum InboxCheckMode
{
    InsertFirst = 0,
    CheckFirst = 1,
}

public enum ChaosTarget
{
    Auto = 0,
    Broker = 1,
    Db = 2,
    Both = 3,
}

public sealed record LoadOptions
{
    public string Scenario { get; init; } = string.Empty;
    public int Messages { get; init; } = 100_000;
    public int Warmup { get; init; } = 5_000;
    public int PayloadBytes { get; init; } = 512;
    public int Producers { get; init; } = 16;
    public int ConsumerConcurrency { get; init; } = 16;
    public int Prefetch { get; init; } = 64;
    public int Repeat { get; init; } = 3;
    public TimeSpan MaxDuration { get; init; } = TimeSpan.FromSeconds(600);
    public PublishMode PublishMode { get; init; } = PublishMode.Individual;
    public int BatchSize { get; init; } = 100;
    public int OutboxConcurrency { get; init; } = 1;
    public int OutboxBatch { get; init; } = 50;
    public int? KafkaLingerMs { get; init; }
    public int? KafkaBatchBytes { get; init; }
    public KafkaCompressionMode KafkaCompression { get; init; } = KafkaCompressionMode.None;
    public double InboxDuplicates { get; init; }
    public InboxCheckMode InboxCheck { get; init; } = InboxCheckMode.InsertFirst;
    public string Affinity { get; init; } = "auto";
    public bool? RabbitSeparateConnections { get; init; }
    public int? RabbitPublisherChannels { get; init; }
    public bool RabbitAutoPrefetch { get; init; }
    public long? RabbitPrefetchBudgetBytes { get; init; }
    public int? RabbitMaxMessageBytes { get; init; }
    public string? OutDirectory { get; init; }
    public TimeSpan? SoakDuration { get; init; }
    public TimeSpan? SoakWarmup { get; init; }
    public TimeSpan SampleInterval { get; init; } = TimeSpan.FromMinutes(1);
    public double? TargetRate { get; init; }
    public double MaxRssGrowthPercentPerHour { get; init; } = 10.0;
    public string ChaosFaults { get; init; } = "all";
    public int ChaosPauseSeconds { get; init; } = 30;
    public int ChaosRounds { get; init; } = 1;
    public TimeSpan ChaosInterval { get; init; } = TimeSpan.FromSeconds(10);
    public TimeSpan ChaosRecoveryTimeout { get; init; } = TimeSpan.FromSeconds(120);
    public ChaosTarget ChaosTarget { get; init; } = ChaosTarget.Auto;
    public double ChaosMaxDuplicateRatio { get; init; } = 0.50;
    public int? SqlMemoryMb { get; init; }
    public int? ContainerMemoryMb { get; init; }
    public int? SoakInFlight { get; init; }
    internal bool PrefetchSpecified { get; init; }
    internal bool OutboxConcurrencySpecified { get; init; }
    internal bool OutboxBatchSpecified { get; init; }

    internal int ResolveContainerMemoryMb() => ContainerMemoryMb ?? 2048;

    internal int ResolveSqlMemoryMb() => SqlMemoryMb ?? (int)(ResolveContainerMemoryMb() * 5L / 8L);

    internal int ResolveSoakInFlight(int scenarioDefault) => SoakInFlight ?? scenarioDefault;

    internal int ResolveOutboxConcurrency() => OutboxConcurrencySpecified
        ? OutboxConcurrency
        : Scenario switch
        {
            "soak.outbox.sqlserver.rabbitmq" or "chaos.outbox.sqlserver.rabbitmq" or "chaos.outbox.postgresql.rabbitmq" => 4,
            _ => OutboxConcurrency,
        };

    internal int ResolveOutboxBatch() => OutboxBatchSpecified
        ? OutboxBatch
        : Scenario switch
        {
            "soak.outbox.sqlserver.rabbitmq" => 100,
            "chaos.outbox.sqlserver.rabbitmq" or "chaos.outbox.postgresql.rabbitmq" => 50,
            _ => OutboxBatch,
        };

    internal int? ResolveRabbitPrefetch(int? scenarioDefault) =>
        RabbitAutoPrefetch ? null : (PrefetchSpecified ? Prefetch : scenarioDefault);

    internal string FormatEffectivePrefetch()
    {
        if (RabbitAutoPrefetch)
        {
            return "auto";
        }

        if (PrefetchSpecified)
        {
            return Prefetch.ToString(CultureInfo.InvariantCulture);
        }

        return Scenario switch
        {
            "rabbitmq.e2e" => "auto",
            "soak.rabbitmq.e2e" or "soak.outbox.sqlserver.rabbitmq" => "1024",
            "chaos.rabbitmq.e2e" or "chaos.outbox.sqlserver.rabbitmq" or "chaos.outbox.postgresql.rabbitmq" => "256",
            _ => Prefetch.ToString(CultureInfo.InvariantCulture),
        };
    }
}

public enum ParseOutcome
{
    Ok = 0,
    Help = 1,
    InvalidArgs = 2,
}

public sealed record ParseResult(ParseOutcome Outcome, LoadOptions? Options, string? ErrorMessage)
{
    public static readonly HashSet<string> KnownScenarioIds = new(StringComparer.Ordinal)
    {
        "rabbitmq.publish",
        "rabbitmq.e2e",
        "kafka.publish",
        "kafka.e2e",
        "outbox.sqlserver.enqueue",
        "outbox.sqlserver.enqueue-batch",
        "outbox.sqlserver.rabbitmq",
        "outbox.sqlserver.dapper.rabbitmq",
        "outbox.sqlserver.kafka",
        "inbox.sqlserver",
        "inbox.sqlserver.dapper",
        "outbox.postgresql.enqueue",
        "outbox.postgresql.enqueue-batch",
        "outbox.postgresql.rabbitmq",
        "outbox.postgresql.dapper.rabbitmq",
        "redis.publish",
        "redis.e2e",
        "outbox.mongodb.enqueue",
        "outbox.mongodb.enqueue-batch",
        "outbox.mongodb.rabbitmq",
        "compare.rabbitmq.e2e.aster",
        "compare.rabbitmq.e2e.masstransit",
        "compare.rabbitmq.e2e.wolverine",
        "compare.rabbitmq.mediator.aster",
        "compare.rabbitmq.mediator.masstransit",
        "compare.rabbitmq.mediator.wolverine",
        "soak.rabbitmq.e2e",
        "soak.kafka.e2e",
        "soak.outbox.sqlserver.rabbitmq",
        "chaos.rabbitmq.e2e",
        "chaos.kafka.e2e",
        "chaos.redis.e2e",
        "chaos.outbox.sqlserver.rabbitmq",
        "chaos.outbox.postgresql.rabbitmq",
    };

    private static readonly HashSet<string> ValidChaosFaultTokens = new(StringComparer.OrdinalIgnoreCase)
    {
        "kill-connection",
        "pause",
        "restart",
    };

    public static IReadOnlyList<string> ParseChaosFaultList(string raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            throw new ArgumentException("Chaos faults cannot be empty.");
        }

        var trimmed = raw.Trim();
        if (string.Equals(trimmed, "all", StringComparison.OrdinalIgnoreCase))
        {
            return ["kill-connection", "pause", "restart"];
        }

        var list = new List<string>();
        foreach (var part in trimmed.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (!ValidChaosFaultTokens.Contains(part))
            {
                throw new ArgumentException(
                    $"Invalid --chaos-faults token '{part}' (expected all or comma-separated kill-connection, pause, restart).");
            }

            var normalized = part.ToLowerInvariant();
            if (!list.Contains(normalized, StringComparer.Ordinal))
            {
                list.Add(normalized);
            }
        }

        if (list.Count == 0)
        {
            throw new ArgumentException("At least one chaos fault must be specified.");
        }

        return list;
    }

    public static ParseResult Parse(string[] args)
    {
        if (args.Length == 0 || args.Any(a => a is "--help" or "-h"))
        {
            return new ParseResult(ParseOutcome.Help, null, null);
        }

        string? scenario = null;
        var messages = 100_000;
        var warmup = 5_000;
        var payloadBytes = 512;
        var producers = 16;
        var consumerConcurrency = 16;
        var prefetch = 64;
        var repeat = 3;
        var maxDuration = TimeSpan.FromSeconds(600);
        var maxDurationSpecified = false;
        var publishMode = PublishMode.Individual;
        var batchSize = 100;
        var outboxConcurrency = 1;
        var outboxBatch = 50;
        int? kafkaLingerMs = null;
        int? kafkaBatchBytes = null;
        var kafkaCompression = KafkaCompressionMode.None;
        var inboxDuplicates = 0.0;
        var inboxCheck = InboxCheckMode.InsertFirst;
        var affinity = "auto";
        bool? rabbitSeparateConnections = null;
        int? rabbitPublisherChannels = null;
        var rabbitAutoPrefetch = false;
        long? rabbitPrefetchBudgetBytes = null;
        int? rabbitMaxMessageBytes = null;
        string? outDir = null;
        TimeSpan? soakDuration = null;
        TimeSpan? soakWarmup = null;
        var sampleInterval = TimeSpan.FromMinutes(1);
        double? targetRate = null;
        var maxRssGrowthPct = 10.0;
        var chaosFaults = "all";
        var chaosPauseSeconds = 30;
        var chaosRounds = 1;
        var chaosInterval = TimeSpan.FromSeconds(10);
        var chaosRecoveryTimeout = TimeSpan.FromSeconds(120);
        var chaosTarget = ChaosTarget.Auto;
        var chaosMaxDupRatio = 0.50;
        int? sqlMemoryMb = null;
        int? containerMemoryMb = null;
        int? soakInFlight = null;
        var prefetchSpecified = false;
        var outboxConcurrencySpecified = false;
        var outboxBatchSpecified = false;

        for (var i = 0; i < args.Length; i++)
        {
            var flag = args[i];
            if (!TryNextValue(args, ref i, flag, out var val, out var err))
            {
                return Invalid(err!);
            }

            switch (flag)
            {
                case "--scenario":
                    scenario = val;
                    break;
                case "--messages":
                    if (!TryParsePositiveInt(val, flag, 1, int.MaxValue, out messages, out err)) return Invalid(err!);
                    break;
                case "--warmup":
                    if (!TryParsePositiveInt(val, flag, 0, int.MaxValue, out warmup, out err)) return Invalid(err!);
                    break;
                case "--payload-bytes":
                    if (!TryParsePositiveInt(val, flag, 1, 64 * 1024 * 1024, out payloadBytes, out err)) return Invalid(err!);
                    break;
                case "--producers":
                    if (!TryParsePositiveInt(val, flag, 1, 1024, out producers, out err)) return Invalid(err!);
                    break;
                case "--consumer-concurrency":
                    if (!TryParsePositiveInt(val, flag, 1, 1024, out consumerConcurrency, out err)) return Invalid(err!);
                    break;
                case "--prefetch":
                    if (string.Equals(val, "auto", StringComparison.OrdinalIgnoreCase))
                    {
                        rabbitAutoPrefetch = true;
                    }
                    else
                    {
                        rabbitAutoPrefetch = false;
                        if (!TryParsePositiveInt(val, flag, 1, 65535, out prefetch, out err)) return Invalid(err!);
                    }
                    prefetchSpecified = true;
                    break;
                case "--repeat":
                    if (!TryParsePositiveInt(val, flag, 1, 100, out repeat, out err)) return Invalid(err!);
                    break;
                case "--max-duration":
                    if (!TryParseDuration(val, out maxDuration))
                    {
                        return Invalid($"Invalid --max-duration value '{val}' (expected e.g. 600s, 10m, or 600).");
                    }
                    maxDurationSpecified = true;
                    break;
                case "--publish-mode":
                    publishMode = val switch
                    {
                        "single" => PublishMode.Individual,
                        "batch" => PublishMode.Batch,
                        _ => (PublishMode)(-1),
                    };
                    if (!Enum.IsDefined(publishMode)) return Invalid($"Invalid --publish-mode '{val}' (expected single|batch).");
                    break;
                case "--batch-size":
                    if (!TryParsePositiveInt(val, flag, 1, 1000, out batchSize, out err)) return Invalid(err!);
                    break;
                case "--outbox-concurrency":
                    if (!TryParsePositiveInt(val, flag, 1, 256, out outboxConcurrency, out err)) return Invalid(err!);
                    outboxConcurrencySpecified = true;
                    break;
                case "--outbox-batch":
                    if (!TryParsePositiveInt(val, flag, 1, 5000, out outboxBatch, out err)) return Invalid(err!);
                    outboxBatchSpecified = true;
                    break;
                case "--kafka-linger-ms":
                    if (!TryParsePositiveInt(val, flag, 0, 1000, out var linger, out err)) return Invalid(err!);
                    kafkaLingerMs = linger;
                    break;
                case "--kafka-batch-bytes":
                    if (!TryParsePositiveInt(val, flag, 1024, 104_857_600, out var batchBytes, out err)) return Invalid(err!);
                    kafkaBatchBytes = batchBytes;
                    break;
                case "--kafka-compression":
                    kafkaCompression = val switch
                    {
                        "none" => KafkaCompressionMode.None,
                        "lz4" => KafkaCompressionMode.Lz4,
                        "zstd" => KafkaCompressionMode.Zstd,
                        "gzip" => KafkaCompressionMode.Gzip,
                        "snappy" => KafkaCompressionMode.Snappy,
                        _ => (KafkaCompressionMode)(-1),
                    };
                    if (!Enum.IsDefined(kafkaCompression)) return Invalid($"Invalid --kafka-compression '{val}' (expected none|lz4|zstd|gzip|snappy).");
                    break;
                case "--inbox-duplicates":
                    if (!double.TryParse(val, NumberStyles.Float, CultureInfo.InvariantCulture, out inboxDuplicates)
                        || double.IsNaN(inboxDuplicates) || inboxDuplicates < 0.0 || inboxDuplicates > 1.0)
                    {
                        return Invalid($"Invalid --inbox-duplicates '{val}' (expected 0.0..1.0).");
                    }
                    break;
                case "--inbox-check":
                    inboxCheck = val switch
                    {
                        "insert-first" => InboxCheckMode.InsertFirst,
                        "check-first" => InboxCheckMode.CheckFirst,
                        _ => (InboxCheckMode)(-1),
                    };
                    if (!Enum.IsDefined(inboxCheck)) return Invalid($"Invalid --inbox-check '{val}' (expected insert-first|check-first).");
                    break;
                case "--affinity":
                    try
                    {
                        _ = CpuTopologyDetector.ResolveAffinity(val, new CpuTopologyInfo());
                        affinity = val.Trim();
                    }
                    catch (ArgumentException ex)
                    {
                        return Invalid(ex.Message);
                    }
                    break;
                case "--rabbit-separate-connections":
                    if (!bool.TryParse(val, out var separate))
                    {
                        return Invalid($"Invalid --rabbit-separate-connections '{val}' (expected true|false).");
                    }
                    rabbitSeparateConnections = separate;
                    break;
                case "--rabbit-publisher-channels":
                    if (!TryParsePositiveInt(val, flag, 1, 128, out var pubChannels, out err)) return Invalid(err!);
                    rabbitPublisherChannels = pubChannels;
                    break;
                case "--rabbit-prefetch-budget-bytes":
                    if (string.Equals(val, "none", StringComparison.OrdinalIgnoreCase)
                        || string.Equals(val, "unlimited", StringComparison.OrdinalIgnoreCase))
                    {
                        rabbitPrefetchBudgetBytes = 0L;
                    }
                    else if (!long.TryParse(val, NumberStyles.Integer, CultureInfo.InvariantCulture, out var budgetBytes) || budgetBytes <= 0)
                    {
                        return Invalid($"Option '{flag}' expects a positive integer byte budget or 'none'/'unlimited' (got '{val}').");
                    }
                    else
                    {
                        rabbitPrefetchBudgetBytes = budgetBytes;
                    }
                    break;
                case "--rabbit-max-message-bytes":
                    if (!TryParsePositiveInt(val, flag, 1, int.MaxValue, out var maxMsgBytes, out err)) return Invalid(err!);
                    rabbitMaxMessageBytes = maxMsgBytes;
                    break;
                case "--out":
                    if (string.IsNullOrWhiteSpace(val)) return Invalid("--out cannot be empty.");
                    outDir = val;
                    break;
                case "--soak-duration":
                    if (!TryParseDuration(val, out var parsedSoak) || parsedSoak > TimeSpan.FromHours(24))
                    {
                        return Invalid($"Invalid --soak-duration '{val}' (expected > 0 and <= 24h, e.g. 5m, 1h, 24h).");
                    }
                    soakDuration = parsedSoak;
                    break;
                case "--soak-warmup":
                    if (!TryParseDuration(val, allowZero: true, out var parsedSoakWarmup) || parsedSoakWarmup > TimeSpan.FromHours(24))
                    {
                        return Invalid($"Invalid --soak-warmup '{val}' (expected >= 0 and <= 24h).");
                    }
                    soakWarmup = parsedSoakWarmup;
                    break;
                case "--sample-interval":
                    if (!TryParseDuration(val, out sampleInterval) || sampleInterval < TimeSpan.FromSeconds(1) || sampleInterval > TimeSpan.FromHours(1))
                    {
                        return Invalid($"Invalid --sample-interval '{val}' (expected 1s..1h).");
                    }
                    break;
                case "--target-rate":
                    if (!double.TryParse(val, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsedRate)
                        || double.IsNaN(parsedRate) || double.IsInfinity(parsedRate) || parsedRate <= 0.0 || parsedRate > 1_000_000.0)
                    {
                        return Invalid($"Invalid --target-rate '{val}' (expected > 0 and <= 1000000).");
                    }
                    targetRate = parsedRate;
                    break;
                case "--max-rss-growth-pct":
                    if (!double.TryParse(val, NumberStyles.Float, CultureInfo.InvariantCulture, out maxRssGrowthPct)
                        || double.IsNaN(maxRssGrowthPct) || double.IsInfinity(maxRssGrowthPct) || maxRssGrowthPct <= 0.0 || maxRssGrowthPct > 1000.0)
                    {
                        return Invalid($"Invalid --max-rss-growth-pct '{val}' (expected > 0 and <= 1000).");
                    }
                    break;
                case "--chaos-faults":
                    try
                    {
                        _ = ParseChaosFaultList(val);
                        chaosFaults = val.Trim();
                    }
                    catch (ArgumentException ex)
                    {
                        return Invalid(ex.Message);
                    }
                    break;
                case "--chaos-pause-seconds":
                    if (!TryParsePositiveInt(val, flag, 1, 300, out chaosPauseSeconds, out err)) return Invalid(err!);
                    break;
                case "--chaos-rounds":
                    if (!TryParsePositiveInt(val, flag, 1, 50, out chaosRounds, out err)) return Invalid(err!);
                    break;
                case "--chaos-interval":
                    if (!TryParseDuration(val, out chaosInterval) || chaosInterval < TimeSpan.FromSeconds(1) || chaosInterval > TimeSpan.FromHours(1))
                    {
                        return Invalid($"Invalid --chaos-interval '{val}' (expected 1s..1h).");
                    }
                    break;
                case "--chaos-recovery-timeout":
                    if (!TryParseDuration(val, out chaosRecoveryTimeout) || chaosRecoveryTimeout < TimeSpan.FromSeconds(5) || chaosRecoveryTimeout > TimeSpan.FromMinutes(30))
                    {
                        return Invalid($"Invalid --chaos-recovery-timeout '{val}' (expected 5s..30m).");
                    }
                    break;
                case "--chaos-target":
                    chaosTarget = val.Trim().ToLowerInvariant() switch
                    {
                        "auto" => ChaosTarget.Auto,
                        "broker" => ChaosTarget.Broker,
                        "db" => ChaosTarget.Db,
                        "both" => ChaosTarget.Both,
                        _ => (ChaosTarget)(-1),
                    };
                    if (!Enum.IsDefined(chaosTarget)) return Invalid($"Invalid --chaos-target '{val}' (expected auto|broker|db|both).");
                    break;
                case "--chaos-max-dup-ratio":
                    if (!double.TryParse(val, NumberStyles.Float, CultureInfo.InvariantCulture, out chaosMaxDupRatio)
                        || double.IsNaN(chaosMaxDupRatio) || double.IsInfinity(chaosMaxDupRatio) || chaosMaxDupRatio < 0.0 || chaosMaxDupRatio > 10.0)
                    {
                        return Invalid($"Invalid --chaos-max-dup-ratio '{val}' (expected 0.0..10.0).");
                    }
                    break;
                case "--sql-memory-mb":
                    if (!TryParsePositiveInt(val, flag, 256, 65536, out var parsedSqlMem, out err)) return Invalid(err!);
                    sqlMemoryMb = parsedSqlMem;
                    break;
                case "--container-memory-mb":
                    if (!TryParsePositiveInt(val, flag, 512, 65536, out var parsedContainerMem, out err)) return Invalid(err!);
                    containerMemoryMb = parsedContainerMem;
                    break;
                case "--soak-in-flight":
                    if (!TryParsePositiveInt(val, flag, 1, 256, out var parsedSoakInFlight, out err)) return Invalid(err!);
                    soakInFlight = parsedSoakInFlight;
                    break;
                default:
                    return Invalid($"Unknown option '{flag}'.");
            }
        }

        if (string.IsNullOrWhiteSpace(scenario))
        {
            return Invalid("--scenario <id> is required.");
        }

        var effectiveContainerMb = containerMemoryMb ?? 2048;
        if (sqlMemoryMb is { } requestedSqlMb && requestedSqlMb > effectiveContainerMb)
        {
            return Invalid($"--sql-memory-mb ({requestedSqlMb}) cannot exceed container memory ({effectiveContainerMb} MiB).");
        }

        var isSoakScenario = scenario.StartsWith("soak.", StringComparison.Ordinal);
        var isChaosScenario = scenario.StartsWith("chaos.", StringComparison.Ordinal);
        var effectiveSoakDuration = soakDuration ?? (isSoakScenario ? TimeSpan.FromHours(1) : (TimeSpan?)null);

        if (soakWarmup is { } sw && effectiveSoakDuration is { } sd && sw >= sd)
        {
            return Invalid($"--soak-warmup ({sw}) must be strictly less than --soak-duration ({sd}).");
        }

        if (!maxDurationSpecified)
        {
            if (effectiveSoakDuration is { } effSoak)
            {
                maxDuration = effSoak + TimeSpan.FromMinutes(15);
            }
            else if (isChaosScenario)
            {
                var faultCount = ParseChaosFaultList(chaosFaults).Count;
                var estimated = TimeSpan.FromSeconds(chaosRounds * faultCount * (chaosPauseSeconds + chaosInterval.TotalSeconds + chaosRecoveryTimeout.TotalSeconds))
                    + TimeSpan.FromMinutes(5);
                maxDuration = estimated > TimeSpan.FromMinutes(15) ? estimated : TimeSpan.FromMinutes(15);
            }
        }

        return new ParseResult(
            ParseOutcome.Ok,
            new LoadOptions
            {
                Scenario = scenario,
                Messages = messages,
                Warmup = warmup,
                PayloadBytes = payloadBytes,
                Producers = producers,
                ConsumerConcurrency = consumerConcurrency,
                Prefetch = prefetch,
                Repeat = repeat,
                MaxDuration = maxDuration,
                PublishMode = publishMode,
                BatchSize = batchSize,
                OutboxConcurrency = outboxConcurrency,
                OutboxBatch = outboxBatch,
                KafkaLingerMs = kafkaLingerMs,
                KafkaBatchBytes = kafkaBatchBytes,
                KafkaCompression = kafkaCompression,
                InboxDuplicates = inboxDuplicates,
                InboxCheck = inboxCheck,
                Affinity = affinity,
                RabbitSeparateConnections = rabbitSeparateConnections,
                RabbitPublisherChannels = rabbitPublisherChannels,
                RabbitAutoPrefetch = rabbitAutoPrefetch,
                RabbitPrefetchBudgetBytes = rabbitPrefetchBudgetBytes,
                RabbitMaxMessageBytes = rabbitMaxMessageBytes,
                OutDirectory = outDir,
                SoakDuration = soakDuration,
                SoakWarmup = soakWarmup,
                SampleInterval = sampleInterval,
                TargetRate = targetRate,
                MaxRssGrowthPercentPerHour = maxRssGrowthPct,
                ChaosFaults = chaosFaults,
                ChaosPauseSeconds = chaosPauseSeconds,
                ChaosRounds = chaosRounds,
                ChaosInterval = chaosInterval,
                ChaosRecoveryTimeout = chaosRecoveryTimeout,
                ChaosTarget = chaosTarget,
                ChaosMaxDuplicateRatio = chaosMaxDupRatio,
                SqlMemoryMb = sqlMemoryMb,
                ContainerMemoryMb = containerMemoryMb,
                SoakInFlight = soakInFlight,
                PrefetchSpecified = prefetchSpecified,
                OutboxConcurrencySpecified = outboxConcurrencySpecified,
                OutboxBatchSpecified = outboxBatchSpecified,
            },
            null);
    }

    private static ParseResult Invalid(string message) => new(ParseOutcome.InvalidArgs, null, message);

    private static bool TryNextValue(string[] args, ref int index, string flag, out string value, out string? error)
    {
        if (!flag.StartsWith("--", StringComparison.Ordinal))
        {
            value = string.Empty;
            error = $"Unexpected positional argument '{flag}'.";
            return false;
        }

        if (index + 1 >= args.Length)
        {
            value = string.Empty;
            error = $"Missing value for option '{flag}'.";
            return false;
        }

        value = args[++index];
        error = null;
        return true;
    }

    private static bool TryParsePositiveInt(string raw, string flag, int min, int max, out int value, out string? error)
    {
        if (!int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out value) || value < min || value > max)
        {
            error = $"Option '{flag}' expects an integer in [{min}, {max}] (got '{raw}').";
            return false;
        }

        error = null;
        return true;
    }

    private static bool TryParseDuration(string raw, out TimeSpan duration) =>
        TryParseDuration(raw, allowZero: false, out duration);

    private static bool TryParseDuration(string raw, bool allowZero, out TimeSpan duration)
    {
        duration = TimeSpan.Zero;
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }

        static bool IsValidScalar(double val, bool zeroAllowed) =>
            !double.IsNaN(val) && !double.IsInfinity(val) && (zeroAllowed ? val >= 0 : val > 0);

        raw = raw.Trim();
        try
        {
            if (raw.EndsWith("ms", StringComparison.OrdinalIgnoreCase)
                && double.TryParse(raw[..^2], NumberStyles.Float, CultureInfo.InvariantCulture, out var ms)
                && IsValidScalar(ms, allowZero))
            {
                duration = TimeSpan.FromMilliseconds(ms);
                return true;
            }

            if (raw.EndsWith('s')
                && double.TryParse(raw[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out var sec)
                && IsValidScalar(sec, allowZero))
            {
                duration = TimeSpan.FromSeconds(sec);
                return true;
            }

            if (raw.EndsWith('m')
                && double.TryParse(raw[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out var min)
                && IsValidScalar(min, allowZero))
            {
                duration = TimeSpan.FromMinutes(min);
                return true;
            }

            if (raw.EndsWith('h')
                && double.TryParse(raw[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out var hr)
                && IsValidScalar(hr, allowZero))
            {
                duration = TimeSpan.FromHours(hr);
                return true;
            }

            if (double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var plainSec)
                && IsValidScalar(plainSec, allowZero))
            {
                duration = TimeSpan.FromSeconds(plainSec);
                return true;
            }
        }
        catch (OverflowException)
        {
            return false;
        }

        return false;
    }
}
