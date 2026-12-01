using System.Reflection;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Preflight checks ensuring unimplemented Phase 10 modes exit cleanly with code 3
/// instead of silently falling back to single/sequential behavior (tech-design-p10 §3.1).
/// </summary>
public static class LoadCapabilities
{
    public static void EnsurePublishModeSupported(
        PublishMode publishMode,
        bool requireNativeRabbitMqBatch = false,
        bool requireNativeKafkaBatch = false)
    {
        if (publishMode != PublishMode.Batch)
        {
            return;
        }

        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<HarnessLocalTransport>("local");
            m.AddMessageContract<LoadTestMessage>();
        });

        using var sp = services.BuildServiceProvider();
        var batchEndpoint = sp.GetService<IBatchPublishEndpoint>();
        var envelopeBatchPublisher = sp.GetService<ITransportEnvelopePublisher>() as ITransportEnvelopeBatchPublisher;
        if (batchEndpoint is null || envelopeBatchPublisher is null)
        {
            throw new NotImplementedException(
                "Publish mode 'batch' is not implemented on this commit (missing IBatchPublishEndpoint / ITransportEnvelopeBatchPublisher).");
        }

        if (requireNativeRabbitMqBatch)
        {
            var rmq = new RabbitMqTransport();
            if (rmq.Publisher is not ITransportBatchPublisher)
            {
                throw new NotImplementedException(
                    "RabbitMQ native batch publish is not implemented on this commit (missing ITransportBatchPublisher).");
            }
        }

        if (requireNativeKafkaBatch)
        {
            var kafka = new KafkaTransport();
            if (kafka.Publisher is not ITransportBatchPublisher)
            {
                throw new NotImplementedException(
                    "Kafka native batch publish is not implemented on this commit (missing ITransportBatchPublisher).");
            }
        }
    }

    public static void EnsureOutboxConcurrencySupported(int outboxConcurrency)
    {
        if (outboxConcurrency <= 1)
        {
            return;
        }

        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<HarnessLocalTransport>("local");
            m.AddMessageContract<LoadTestMessage>();
        });
        services.AddAsterSqlServerOutboxStore(
            "Server=127.0.0.1,1433;Database=aster_probe;User Id=sa;Password=Probe!Passw0rd1;Encrypt=false;TrustServerCertificate=true;");

        using var sp = services.BuildServiceProvider();
        if (sp.GetService<IOutboxBatchStore>() is null)
        {
            throw new NotImplementedException(
                "Outbox concurrency > 1 is not implemented on this commit (SQL Server store does not implement IOutboxBatchStore).");
        }
    }

    public static void EnsureInboxCheckSupported(InboxCheckMode inboxCheck)
    {
        if (inboxCheck != InboxCheckMode.CheckFirst)
        {
            return;
        }

        var efCoreAssembly = typeof(AsterInboxOptions).Assembly;
        var holderType = efCoreAssembly.GetType("Aster.Messaging.Persistence.EntityFrameworkCore.InboxOptionsHolder`1");
        var middlewareType = efCoreAssembly.GetType("Aster.Messaging.Persistence.EntityFrameworkCore.InboxConsumeMiddleware`1");

        const BindingFlags flags = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static;
        var holderKnowsDuplicateCheck = holderType is not null
            && (holderType.GetProperties(flags).Any(p => p.PropertyType == typeof(InboxDuplicateCheck) || p.PropertyType == typeof(AsterInboxOptions))
                || holderType.GetFields(flags).Any(f => f.FieldType == typeof(InboxDuplicateCheck) || f.FieldType == typeof(AsterInboxOptions)));

        var middlewareKnowsDuplicateCheck = middlewareType is not null
            && (middlewareType.GetProperties(flags).Any(p => p.PropertyType == typeof(InboxDuplicateCheck) || p.PropertyType == typeof(AsterInboxOptions))
                || middlewareType.GetFields(flags).Any(f => f.FieldType == typeof(InboxDuplicateCheck) || f.FieldType == typeof(AsterInboxOptions)));

        if (!holderKnowsDuplicateCheck && !middlewareKnowsDuplicateCheck)
        {
            throw new NotImplementedException(
                "Inbox check mode 'check-first' is not implemented on this commit.");
        }
    }

    public static void EnsureKafkaTuningSupported(LoadOptions options)
    {
        var hasTuning = options.KafkaLingerMs.HasValue
            || options.KafkaBatchBytes.HasValue
            || options.KafkaCompression != KafkaCompressionMode.None;

        if (!hasTuning)
        {
            return;
        }

        // On base commits before w2-throughput-core, ProducerLinger setter is an unvalidated stub (R10-19g).
        var probe = new KafkaTransport();
        try
        {
            probe.ProducerLinger = TimeSpan.FromMilliseconds(-1);
            throw new NotImplementedException(
                "Kafka producer tuning flags (--kafka-linger-ms / --kafka-batch-bytes / --kafka-compression) are not implemented on this commit.");
        }
        catch (ArgumentOutOfRangeException)
        {
            // Expected once w2-throughput-core enforces §1.7 bounds and wires BuildProducerConfig.
        }
    }

    public static void ApplyKafkaOptions(KafkaTransport transport, LoadOptions options)
    {
        if (options.KafkaLingerMs.HasValue)
        {
            transport.ProducerLinger = TimeSpan.FromMilliseconds(options.KafkaLingerMs.Value);
        }

        if (options.KafkaBatchBytes.HasValue)
        {
            transport.ProducerBatchSizeBytes = options.KafkaBatchBytes.Value;
        }

        if (options.KafkaCompression != KafkaCompressionMode.None)
        {
            transport.ProducerCompression = options.KafkaCompression switch
            {
                KafkaCompressionMode.Gzip => KafkaCompression.Gzip,
                KafkaCompressionMode.Snappy => KafkaCompression.Snappy,
                KafkaCompressionMode.Lz4 => KafkaCompression.Lz4,
                KafkaCompressionMode.Zstd => KafkaCompression.Zstd,
                _ => KafkaCompression.None,
            };
        }
    }
}
