using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka.Tests;

public sealed class KafkaValidationAndConfigTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    private static KafkaTransport CreateStartedFakeTransport(
        CapturingLogger<KafkaTransport>? logger = null,
        Action<KafkaTransport>? configure = null,
        FakeKafkaPortFactory? ports = null)
    {
        var transport = new KafkaTransport(logger)
            .BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports ?? new FakeKafkaPortFactory();
        configure?.Invoke(transport);
        transport.Start("kafka").GetAwaiter().GetResult();
        return transport;
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("localhost")]
    [InlineData("localhost:0")]
    [InlineData("localhost:65536")]
    [InlineData("localhost:abc")]
    [InlineData(":9092")]
    [InlineData("http://localhost:9092")]
    [InlineData("plaintext://localhost:9092")]
    [InlineData("user:ASTER-SECRET-SENTINEL@localhost:9092")]
    [InlineData("localhost:9092,")]
    [InlineData(",localhost:9092")]
    public async Task BootstrapServers_MissingOrInvalid_ConfigError_NeverLeaksSecret(string? servers)
    {
        await using var transport = new KafkaTransport();
        transport.PortFactory = new FakeKafkaPortFactory();
        if (servers is not null)
        {
            transport.BootstrapServers(servers);
        }

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
        Assert.NotEmpty(ex.Errors);
        Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("localhost", ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task BootstrapServers_NullArgument_ThrowsArgumentNull()
    {
        await using var transport = new KafkaTransport();
        Assert.Throws<ArgumentNullException>(() => transport.BootstrapServers(null!));
        Assert.Throws<ArgumentNullException>(() => transport.ConfigureSecurity(null!));
    }

    [Fact]
    public async Task Properties_SetAfterStart_ThrowInvalidOperationException()
    {
        await using var transport = CreateStartedFakeTransport();

        Assert.Throws<InvalidOperationException>(() => transport.BootstrapServers("127.0.0.1:9093"));
        Assert.Throws<InvalidOperationException>(() => transport.ConfigureSecurity(_ => { }));
        Assert.Throws<InvalidOperationException>(() => transport.ClientId = "new-id");
        Assert.Throws<InvalidOperationException>(() => transport.ConsumerGroupPrefix = "new.");
        Assert.Throws<InvalidOperationException>(() => transport.StartupConnectMode = KafkaStartupConnectMode.Background);
        Assert.Throws<InvalidOperationException>(() => transport.InitialConnectRetryDelay = TimeSpan.FromSeconds(2));
        Assert.Throws<InvalidOperationException>(() => transport.PublishTimeout = TimeSpan.FromSeconds(10));
        Assert.Throws<InvalidOperationException>(() => transport.MaxMessageBytes = 2_000_000);
        Assert.Throws<InvalidOperationException>(() => transport.DefaultPartitionCount = 6);
        Assert.Throws<InvalidOperationException>(() => transport.ReplicationFactor = 1);
        Assert.Throws<InvalidOperationException>(() => transport.CreateTopics = false);
        Assert.Throws<InvalidOperationException>(() => transport.CommitInterval = TimeSpan.FromSeconds(2));
        Assert.Throws<InvalidOperationException>(() => transport.HealthInterval = TimeSpan.FromSeconds(10));
        Assert.Throws<InvalidOperationException>(() => transport.PartitionQueueCapacity = 64);
        Assert.Throws<InvalidOperationException>(() => transport.ClientProperties["compression.type"] = "gzip");
        Assert.Throws<InvalidOperationException>(() => transport.ClientProperties.Add("compression.type", "gzip"));
        Assert.Throws<InvalidOperationException>(() => transport.ClientProperties.Clear());

        await transport.Stop();
    }

    [Theory]
    [InlineData(1_376_255)]
    [InlineData(104_857_601)]
    public async Task MaxMessageBytes_OutOfRange_ConfigError(int value)
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.MaxMessageBytes = value;

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(1001)]
    public async Task DefaultPartitionCount_OutOfRange_ConfigError(int value)
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.DefaultPartitionCount = value;

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
    }

    [Theory]
    [InlineData((short)0)]
    [InlineData((short)-2)]
    public async Task ReplicationFactor_OutOfRange_ConfigError(short value)
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.ReplicationFactor = value;

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
    }

    [Theory]
    [InlineData(99)]
    [InlineData(60_001)]
    public async Task CommitInterval_OutOfRange_ConfigError(int ms)
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.CommitInterval = TimeSpan.FromMilliseconds(ms);

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task HealthAndRetryAndPublishIntervals_NonPositive_ConfigError(int ms)
    {
        await using var t1 = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        t1.PortFactory = new FakeKafkaPortFactory();
        t1.HealthInterval = TimeSpan.FromMilliseconds(ms);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => t1.Start("kafka"));

        await using var t2 = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        t2.PortFactory = new FakeKafkaPortFactory();
        t2.InitialConnectRetryDelay = TimeSpan.FromMilliseconds(ms);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => t2.Start("kafka"));

        await using var t3 = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        t3.PortFactory = new FakeKafkaPortFactory();
        t3.PublishTimeout = TimeSpan.FromMilliseconds(ms);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => t3.Start("kafka"));
    }

    [Theory]
    [InlineData("bootstrap.servers")]
    [InlineData("BOOTSTRAP.SERVERS")]
    [InlineData("group.id")]
    [InlineData("enable.auto.commit")]
    [InlineData("enable.auto.offset.store")]
    [InlineData("acks")]
    [InlineData("enable.idempotence")]
    [InlineData("isolation.level")]
    [InlineData("security.protocol")]
    [InlineData("sasl.mechanism")]
    [InlineData("sasl.username")]
    [InlineData("sasl.password")]
    [InlineData("SASL.JAAS.CONFIG")]
    [InlineData("ssl.key.password")]
    [InlineData("ssl.keystore.password")]
    [InlineData("enable.ssl.certificate.verification")]
    [InlineData("ssl.endpoint.identification.algorithm")]
    [InlineData("message.max.bytes")]
    [InlineData("transactional.id")]
    [InlineData("partition.assignment.strategy")]
    [InlineData("group.instance.id")]
    [InlineData("ssl.key.pem")]
    [InlineData("ssl.certificate.pem")]
    [InlineData("ssl_key")]
    [InlineData("plugin.library.paths")]
    [InlineData("allow.auto.create.topics")]
    [InlineData("auto.offset.reset")]
    [InlineData("ssl.engine.location")]
    public async Task ClientProperties_ForbiddenKey_ConfigError_AndValueNeverInException(string forbiddenKey)
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.ClientProperties[forbiddenKey] = Sentinel;

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
        Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ClientProperties_DebugKey_AllowedAndWarns2411_ValueNotLogged()
    {
        var logger = new CapturingLogger<KafkaTransport>();
        await using var transport = CreateStartedFakeTransport(
            logger,
            t =>
            {
                t.ConsumerGroupPrefix = "svc.";
                t.ClientProperties["debug"] = Sentinel;
                t.ClientProperties["socket.timeout.ms"] = "5000";
            });

        var warning = Assert.Single(logger.Entries, e => e.EventId.Id == 2411);
        Assert.Equal(LogLevel.Warning, warning.Level);
        Assert.DoesNotContain(Sentinel, warning.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains(Sentinel, StringComparison.Ordinal));

        await transport.Stop();
    }

    [Fact]
    public async Task PrefixNull_Warns2412()
    {
        var logger = new CapturingLogger<KafkaTransport>();
        await using var transport = CreateStartedFakeTransport(logger);

        var warning = Assert.Single(logger.Entries, e => e.EventId.Id == 2412);
        Assert.Equal(LogLevel.Warning, warning.Level);

        await transport.Stop();
    }

    [Theory]
    [InlineData("")]
    [InlineData("InvalidPrefix")]
    [InlineData("-bad.")]
    [InlineData("bad..prefix.")]
    [InlineData("bad_prefix.")]
    public async Task ConsumerGroupPrefix_InvalidRegex_ConfigError(string invalidPrefix)
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.ConsumerGroupPrefix = invalidPrefix;

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
    }

    [Theory]
    [InlineData("orders")]
    [InlineData("orders.")]
    [InlineData("prod.team-1.")]
    public async Task ConsumerGroupPrefix_ValidRegex_AcceptedWithout2412(string validPrefix)
    {
        var logger = new CapturingLogger<KafkaTransport>();
        await using var transport = CreateStartedFakeTransport(logger, t => t.ConsumerGroupPrefix = validPrefix);

        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 2412);
        await transport.Stop();
    }

    [Fact]
    public async Task Security_SaslPlainOverPlaintext_RequiresOptIn()
    {
        await using var disallowed = new KafkaTransport()
            .BootstrapServers("127.0.0.1:9092")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslPlaintext;
                o.SaslMechanism = KafkaSaslMechanism.Plain;
                o.SaslUsername = "aster";
                o.SaslPasswordProvider = () => Sentinel;
                o.AllowPlaintextCredentials = false;
            });
        disallowed.PortFactory = new FakeKafkaPortFactory();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => disallowed.Start("kafka"));
        Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);

        var ports = new FakeKafkaPortFactory();
        var providerCalls = 0;
        await using var allowed = new KafkaTransport()
            .BootstrapServers("127.0.0.1:9092")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslPlaintext;
                o.SaslMechanism = KafkaSaslMechanism.Plain;
                o.SaslUsername = "aster";
                o.SaslPasswordProvider = () =>
                {
                    providerCalls++;
                    return Sentinel;
                };
                o.AllowPlaintextCredentials = true;
            });
        allowed.PortFactory = ports;

        await allowed.Start("kafka");
        Assert.Equal(1, providerCalls);
        Assert.Equal(SecurityProtocol.SaslPlaintext, ports.AdminConfigs[0].SecurityProtocol);
        Assert.Equal(SaslMechanism.Plain, ports.AdminConfigs[0].SaslMechanism);
        Assert.Equal(Sentinel, ports.ProducerConfigs[0].SaslPassword);

        // Secret must not appear in ToString() of transport or options.
        Assert.DoesNotContain(Sentinel, allowed.ToString() ?? string.Empty, StringComparison.Ordinal);

        await allowed.Stop();
    }

    [Fact]
    public async Task Security_SslAndSaslSsl_AlwaysEnforceCertVerification()
    {
        var ports = new FakeKafkaPortFactory();
        await using var transport = new KafkaTransport()
            .BootstrapServers("127.0.0.1:9092")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslSsl;
                o.SaslMechanism = KafkaSaslMechanism.ScramSha512;
                o.SaslUsername = "aster";
                o.SaslPasswordProvider = () => Sentinel;
            });
        transport.PortFactory = ports;

        await transport.Start("kafka");

        var adminCfg = Assert.Single(ports.AdminConfigs);
        var prodCfg = Assert.Single(ports.ProducerConfigs);
        Assert.Equal(SecurityProtocol.SaslSsl, adminCfg.SecurityProtocol);
        Assert.True(adminCfg.EnableSslCertificateVerification);
        Assert.Equal(SslEndpointIdentificationAlgorithm.Https, adminCfg.SslEndpointIdentificationAlgorithm);
        Assert.True(prodCfg.EnableSslCertificateVerification);
        Assert.Equal(SslEndpointIdentificationAlgorithm.Https, prodCfg.SslEndpointIdentificationAlgorithm);

        await transport.Stop();
    }

    [Fact]
    public async Task Security_InvalidCombinations_ConfigError()
    {
        // Missing SaslPasswordProvider
        await using var missingPwd = new KafkaTransport()
            .BootstrapServers("127.0.0.1:9092")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslSsl;
                o.SaslMechanism = KafkaSaslMechanism.ScramSha256;
                o.SaslUsername = "aster";
            });
        missingPwd.PortFactory = new FakeKafkaPortFactory();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => missingPwd.Start("kafka"));

        // SASL options set when Plaintext
        await using var straySasl = new KafkaTransport()
            .BootstrapServers("127.0.0.1:9092")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.Plaintext;
                o.SaslUsername = "aster";
            });
        straySasl.PortFactory = new FakeKafkaPortFactory();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => straySasl.Start("kafka"));

        // Password provider throws sensitive message -> wrapped without leaking message
        await using var throwingProvider = new KafkaTransport()
            .BootstrapServers("127.0.0.1:9092")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslSsl;
                o.SaslMechanism = KafkaSaslMechanism.Plain;
                o.SaslUsername = "aster";
                o.SaslPasswordProvider = () => throw new InvalidOperationException(Sentinel);
            });
        throwingProvider.PortFactory = new FakeKafkaPortFactory();
        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => throwingProvider.Start("kafka"));
        Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Capabilities_DeclaredTruthfully()
    {
        await using var transport = CreateStartedFakeTransport();
        var caps = transport.Capabilities;

        Assert.True(caps.PublisherConfirms);
        Assert.True(caps.Durable);
        Assert.True(caps.Ordering);
        Assert.True(caps.Partitioning);
        Assert.True(caps.ConcurrentConsumers);
        Assert.False(caps.Prefetch);
        Assert.False(caps.NativeDeadLettering);
        Assert.False(caps.DelayedRedelivery);
        Assert.False(caps.DelayedDelivery);
        Assert.False(caps.TemporaryEndpoints);
        Assert.False(caps.Transactions);
        Assert.Equal(4_521_984 - 327_680, caps.MaxPayloadBytes);
        Assert.Null(caps.MaxHeaderCount);
        Assert.Equal("kafka", caps.MessagingSystem);

        await transport.Stop();
    }

    [Fact]
    public async Task UnsupportedEndpointOptions_ThrowUnsupportedTransportCapability()
    {
        await using var transport = CreateStartedFakeTransport();
        var contract = new MessageContractId("orders.created", 1);

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition("ep-1", "kafka", [contract], null, 1, Durable: false)));

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition("ep-2", "kafka", [contract], PrefetchCount: 10, 1, null)));

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition("ep-3", "kafka", [contract], null, 1, null) { Temporary = true }));

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition("ep-4", "kafka", [contract], null, 1, null)
            {
                RedeliveryIntervals = [TimeSpan.FromSeconds(5)],
            }));

        await transport.Stop();
    }

    // test-plan-p6-p9 §3 canonical names. Provision runs during bus start, so an Unsupported here fails the start.
    [Fact]
    public async Task Capabilities_RedeliveryConfigured_FailsAtStart()
    {
        await using var transport = CreateStartedFakeTransport();
        var ep = new EndpointDefinition("cap-redelivery", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null)
        {
            RedeliveryIntervals = [TimeSpan.FromSeconds(1)],
        };

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => transport.Provisioner.Provision(ep));
        Assert.False(transport.Capabilities.DelayedRedelivery);
        await transport.Stop();
    }

    [Fact]
    public async Task Capabilities_PrefetchSet_Unsupported()
    {
        await using var transport = CreateStartedFakeTransport();
        var ep = new EndpointDefinition("cap-prefetch", "kafka", [new MessageContractId("orders.created", 1)], PrefetchCount: 1, 1, null);

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => transport.Provisioner.Provision(ep));
        Assert.False(transport.Capabilities.Prefetch);
        await transport.Stop();
    }

    [Fact]
    public async Task Capabilities_DurableFalse_Unsupported()
    {
        await using var transport = CreateStartedFakeTransport();
        var ep = new EndpointDefinition("cap-durable", "kafka", [new MessageContractId("orders.created", 1)], null, 1, Durable: false);

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => transport.Provisioner.Provision(ep));
        await transport.Stop();
    }

    [Fact]
    public async Task Capabilities_RequestClient_Unsupported()
    {
        // Request/reply needs a temporary reply endpoint; Kafka declares TemporaryEndpoints=false and refuses one.
        await using var transport = CreateStartedFakeTransport();
        var ep = new EndpointDefinition("cap-reply", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null) { Temporary = true };

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => transport.Provisioner.Provision(ep));
        Assert.False(transport.Capabilities.TemporaryEndpoints);
        await transport.Stop();
    }

    [Theory]
    [InlineData("aster.orders")]
    [InlineData("ASTER.ORDERS")]
    [InlineData("orders.dead-letter")]
    [InlineData("orders.DEAD-LETTER")]
    [InlineData("BadUpperCase")]
    [InlineData("has space")]
    [InlineData(".")]
    [InlineData("..")]
    public async Task TopicNaming_InvalidEndpointNames_ThrowMessagingConfigurationException(string invalidEndpoint)
    {
        await using var transport = CreateStartedFakeTransport();
        var contract = new MessageContractId("orders.created", 1);

        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition(invalidEndpoint, "kafka", [contract], null, 1, null)));

        await transport.Stop();
    }

    [Fact]
    public async Task TopicNaming_LengthOver249_ThrowsMessagingConfigurationException()
    {
        await using var transport = CreateStartedFakeTransport();
        var contract = new MessageContractId("orders.created", 1);

        // 238 chars + ".dead-letter" (12 chars) = 250 > 249 -> invalid
        var tooLongEndpoint = new string('a', 238);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition(tooLongEndpoint, "kafka", [contract], null, 1, null)));

        // Contract topic "aster." + 241 chars + ".v1" = 250 > 249 -> invalid
        var tooLongContract = new MessageContractId(new string('b', 241), 1);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition("ok-ep", "kafka", [tooLongContract], null, 1, null)));

        // 237 chars + ".dead-letter" (12 chars) = 249 -> valid
        var exactMaxEndpoint = new string('c', 237);
        await transport.Provisioner.Provision(new EndpointDefinition(exactMaxEndpoint, "kafka", [contract], null, 1, null));

        await transport.Stop();
    }

    [Fact]
    public async Task Provision_CreateTopicsFalse_MissingTopic_ThrowsMessagingConfigurationException()
    {
        await using var transport = CreateStartedFakeTransport(configure: t => t.CreateTopics = false);
        var contract = new MessageContractId("orders.created", 1);

        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            transport.Provisioner.Provision(new EndpointDefinition("missing-ep", "kafka", [contract], null, 1, null)));

        await transport.Stop();
    }

    [Fact]
    public async Task Provision_ExistingTopicWithSmallerMaxBytes_LogsWarning2410()
    {
        var logger = new CapturingLogger<KafkaTransport>();
        var ports = new FakeKafkaPortFactory();
        ports.DefaultAdmin.ExistingTopics["orders"] = FakeKafkaAdminPort.CreateHealthyDescription("orders", 3);
        ports.DefaultAdmin.ExistingTopics["orders.dead-letter"] = FakeKafkaAdminPort.CreateHealthyDescription("orders.dead-letter", 3);
        ports.DefaultAdmin.ExistingTopics["aster.orders.created.v1"] = FakeKafkaAdminPort.CreateHealthyDescription("aster.orders.created.v1", 3);
        ports.DefaultAdmin.DescribeConfigsHandler = (resources, _) =>
        {
            var list = new List<Confluent.Kafka.Admin.DescribeConfigsResult>();
            foreach (var res in resources)
            {
                list.Add(new Confluent.Kafka.Admin.DescribeConfigsResult
                {
                    ConfigResource = res,
                    Entries = new Dictionary<string, Confluent.Kafka.Admin.ConfigEntryResult>(StringComparer.Ordinal)
                    {
                        ["max.message.bytes"] = new() { Name = "max.message.bytes", Value = "1048576" },
                    },
                });
            }

            return Task.FromResult(list);
        };

        await using var transport = CreateStartedFakeTransport(logger, t => t.ConsumerGroupPrefix = "svc.", ports);
        await transport.Provisioner.Provision(new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null));

        Assert.Contains(logger.Entries, e => e.EventId.Id == 2410 && e.Level == LogLevel.Warning);
        await transport.Stop();
    }
}
