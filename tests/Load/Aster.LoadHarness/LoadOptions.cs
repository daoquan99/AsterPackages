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
        "outbox.sqlserver.kafka",
        "inbox.sqlserver",
        "outbox.postgresql.enqueue",
        "outbox.postgresql.enqueue-batch",
        "outbox.postgresql.rabbitmq",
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
    };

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
                    break;
                case "--repeat":
                    if (!TryParsePositiveInt(val, flag, 1, 100, out repeat, out err)) return Invalid(err!);
                    break;
                case "--max-duration":
                    if (!TryParseDuration(val, out maxDuration))
                    {
                        return Invalid($"Invalid --max-duration value '{val}' (expected e.g. 600s, 10m, or 600).");
                    }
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
                    break;
                case "--outbox-batch":
                    if (!TryParsePositiveInt(val, flag, 1, 5000, out outboxBatch, out err)) return Invalid(err!);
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
                default:
                    return Invalid($"Unknown option '{flag}'.");
            }
        }

        if (string.IsNullOrWhiteSpace(scenario))
        {
            return Invalid("--scenario <id> is required.");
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

    private static bool TryParseDuration(string raw, out TimeSpan duration)
    {
        duration = TimeSpan.Zero;
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }

        raw = raw.Trim();
        if (raw.EndsWith("ms", StringComparison.OrdinalIgnoreCase)
            && double.TryParse(raw[..^2], NumberStyles.Float, CultureInfo.InvariantCulture, out var ms) && ms > 0)
        {
            duration = TimeSpan.FromMilliseconds(ms);
            return true;
        }

        if (raw.EndsWith('s')
            && double.TryParse(raw[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out var sec) && sec > 0)
        {
            duration = TimeSpan.FromSeconds(sec);
            return true;
        }

        if (raw.EndsWith('m')
            && double.TryParse(raw[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out var min) && min > 0)
        {
            duration = TimeSpan.FromMinutes(min);
            return true;
        }

        if (raw.EndsWith('h')
            && double.TryParse(raw[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out var hr) && hr > 0)
        {
            duration = TimeSpan.FromHours(hr);
            return true;
        }

        if (double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var plainSec) && plainSec > 0)
        {
            duration = TimeSpan.FromSeconds(plainSec);
            return true;
        }

        return false;
    }
}
