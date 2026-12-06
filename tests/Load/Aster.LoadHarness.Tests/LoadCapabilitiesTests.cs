using System.Reflection;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Tests;

public sealed class LoadCapabilitiesTests
{
    [Fact]
    public void TargetNames_MatchLoadedAssemblies_WhenTypesExist()
    {
        var asterAssemblies = LoadReferencedAsterAssemblies();

        (string ConstantFullName, string SimpleName, Assembly PreferredAssembly, Action UnsupportedCheck)[] targets =
        [
            (
                LoadCapabilities.TargetNames.BatchPublishEndpoint,
                "IBatchPublishEndpoint",
                typeof(IBatchPublishEndpoint).Assembly,
                () => LoadCapabilities.EnsurePublishModeSupported(PublishMode.Batch)),
            (
                LoadCapabilities.TargetNames.TransportEnvelopeBatchPublisher,
                "ITransportEnvelopeBatchPublisher",
                typeof(ITransportEnvelopeBatchPublisher).Assembly,
                () => LoadCapabilities.EnsurePublishModeSupported(PublishMode.Batch)),
            (
                LoadCapabilities.TargetNames.TransportBatchPublisher,
                "ITransportBatchPublisher",
                typeof(ITransportBatchPublisher).Assembly,
                () => LoadCapabilities.EnsurePublishModeSupported(PublishMode.Batch, requireNativeRabbitMqBatch: true)),
            (
                LoadCapabilities.TargetNames.OutboxBatchStore,
                "IOutboxBatchStore",
                typeof(IOutboxBatchStore).Assembly,
                () => LoadCapabilities.EnsureOutboxConcurrencySupported(4)),
            (
                LoadCapabilities.TargetNames.InboxOptionsHolder,
                "InboxOptionsHolder`1",
                typeof(AsterInboxOptions).Assembly,
                () => LoadCapabilities.EnsureInboxCheckSupported(InboxCheckMode.CheckFirst)),
            (
                LoadCapabilities.TargetNames.InboxConsumeMiddleware,
                "InboxConsumeMiddleware`1",
                typeof(AsterInboxOptions).Assembly,
                () => LoadCapabilities.EnsureInboxCheckSupported(InboxCheckMode.CheckFirst)),
            (
                LoadCapabilities.TargetNames.KafkaTransport,
                "KafkaTransport",
                typeof(KafkaTransport).Assembly,
                () => LoadCapabilities.EnsureKafkaTuningSupported(new LoadOptions { KafkaLingerMs = 5 })),
            (
                LoadCapabilities.TargetNames.OutboxDispatcher,
                "OutboxDispatcher",
                typeof(OutboxDispatcherOptions).Assembly,
                static () => throw new NotImplementedException("OutboxDispatcher type missing.")),
        ];

        foreach (var (constantFullName, simpleName, preferredAssembly, unsupportedCheck) in targets)
        {
            var found = FindTypeBySimpleName(preferredAssembly, simpleName)
                ?? asterAssemblies.Select(a => FindTypeBySimpleName(a, simpleName)).FirstOrDefault(t => t is not null);

            if (found is null)
            {
                Assert.Throws<NotImplementedException>(unsupportedCheck);
                continue;
            }

            Assert.Equal(constantFullName, found.FullName);
            Assert.Same(found, found.Assembly.GetType(constantFullName, throwOnError: false));
            Assert.Same(found, Type.GetType($"{constantFullName}, {found.Assembly.FullName}", throwOnError: false));
        }

        var kafkaType = Type.GetType(
            $"{LoadCapabilities.TargetNames.KafkaTransport}, {typeof(KafkaTransport).Assembly.FullName}",
            throwOnError: false);
        Assert.NotNull(kafkaType);

        var lingerProp = kafkaType.GetProperty(
            LoadCapabilities.TargetNames.ProducerLingerProperty,
            BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance);
        if (lingerProp is null)
        {
            Assert.Throws<NotImplementedException>(
                () => LoadCapabilities.EnsureKafkaTuningSupported(new LoadOptions { KafkaLingerMs = 5 }));
        }
        else
        {
            Assert.Equal(LoadCapabilities.TargetNames.ProducerLingerProperty, lingerProp.Name);
            Assert.True(lingerProp.SetMethod is { IsPublic: true });
        }
    }

    [Fact]
    public void PreflightChecks_MatchCurrentCapabilityAvailability()
    {
        // 1. Batch publish
        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<HarnessLocalTransport>("local");
            m.AddMessageContract<LoadTestMessage>();
        });
        using var sp = services.BuildServiceProvider();
        var hasBatchRuntime = sp.GetService<IBatchPublishEndpoint>() is not null
            && sp.GetService<ITransportEnvelopePublisher>() is ITransportEnvelopeBatchPublisher;
        var hasRabbitBatch = new RabbitMqTransport().Publisher is ITransportBatchPublisher;
        var hasKafkaBatch = new KafkaTransport().Publisher is ITransportBatchPublisher;

        if (hasBatchRuntime && hasRabbitBatch && hasKafkaBatch)
        {
            LoadCapabilities.EnsurePublishModeSupported(PublishMode.Batch, requireNativeRabbitMqBatch: true, requireNativeKafkaBatch: true);
        }
        else
        {
            var ex = Assert.Throws<NotImplementedException>(() =>
                LoadCapabilities.EnsurePublishModeSupported(
                    PublishMode.Batch,
                    requireNativeRabbitMqBatch: !hasRabbitBatch || !hasBatchRuntime,
                    requireNativeKafkaBatch: !hasKafkaBatch && hasRabbitBatch && hasBatchRuntime));
            Assert.Contains("not implemented", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        // 2. Outbox concurrency > 1 (IOutboxBatchStore)
        var outboxServices = new ServiceCollection();
        outboxServices.AddAsterMessaging(m =>
        {
            m.AddTransport<HarnessLocalTransport>("local");
            m.AddMessageContract<LoadTestMessage>();
        });
        outboxServices.AddAsterSqlServerOutboxStore(
            $"Server=127.0.0.1,1433;Database=aster_probe;User Id=sa;Password={LoadContainerHelpers.CreateEphemeralPassword()};Encrypt=false;TrustServerCertificate=true;");
        using var outboxSp = outboxServices.BuildServiceProvider();
        if (outboxSp.GetService<IOutboxBatchStore>() is not null)
        {
            LoadCapabilities.EnsureOutboxConcurrencySupported(4);
        }
        else
        {
            var ex = Assert.Throws<NotImplementedException>(() => LoadCapabilities.EnsureOutboxConcurrencySupported(4));
            Assert.Contains("not implemented", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        // 3. Inbox check-first (reflection check on InboxOptionsHolder<> / InboxConsumeMiddleware<>)
        var efCoreAssembly = typeof(AsterInboxOptions).Assembly;
        var holderType = efCoreAssembly.GetType(LoadCapabilities.TargetNames.InboxOptionsHolder);
        var middlewareType = efCoreAssembly.GetType(LoadCapabilities.TargetNames.InboxConsumeMiddleware);
        if (LoadCapabilities.HasInboxDuplicateCheckMember(holderType)
            || LoadCapabilities.HasInboxDuplicateCheckMember(middlewareType))
        {
            LoadCapabilities.EnsureInboxCheckSupported(InboxCheckMode.CheckFirst);
        }
        else
        {
            var ex = Assert.Throws<NotImplementedException>(() => LoadCapabilities.EnsureInboxCheckSupported(InboxCheckMode.CheckFirst));
            Assert.Contains("not implemented", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        // 4. Kafka producer tuning (ProducerLinger setter validation)
        if (HasValidatedProducerLingerSetter())
        {
            LoadCapabilities.EnsureKafkaTuningSupported(new LoadOptions { KafkaLingerMs = 5 });
        }
        else
        {
            var ex = Assert.Throws<NotImplementedException>(() =>
                LoadCapabilities.EnsureKafkaTuningSupported(new LoadOptions { KafkaLingerMs = 5 }));
            Assert.Contains("not implemented", ex.Message, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void PreflightChecks_BaselineModes_DoNotThrow()
    {
        LoadCapabilities.EnsurePublishModeSupported(PublishMode.Individual);
        LoadCapabilities.EnsureOutboxConcurrencySupported(1);
        LoadCapabilities.EnsureInboxCheckSupported(InboxCheckMode.InsertFirst);
        LoadCapabilities.EnsureKafkaTuningSupported(new LoadOptions());
    }

    private static Assembly[] LoadReferencedAsterAssemblies() =>
        typeof(LoadCapabilities).Assembly
            .GetReferencedAssemblies()
            .Where(a => a.Name is not null && a.Name.StartsWith("Aster.", StringComparison.Ordinal))
            .Select(Assembly.Load)
            .Distinct()
            .ToArray();

    private static Type? FindTypeBySimpleName(Assembly assembly, string simpleName)
    {
        Type[] types;
        try
        {
            types = assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            types = ex.Types.OfType<Type>().ToArray();
        }

        return types.SingleOrDefault(t => string.Equals(t.Name, simpleName, StringComparison.Ordinal));
    }

    private static bool HasValidatedProducerLingerSetter()
    {
        var probe = new KafkaTransport();
        try
        {
            probe.ProducerLinger = TimeSpan.FromMilliseconds(-1);
            return false;
        }
        catch (ArgumentOutOfRangeException)
        {
            return true;
        }
    }
}
