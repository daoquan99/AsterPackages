using System.Net;
using System.Text.RegularExpressions;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Transport.Redis.Tests;

public sealed partial class RedisValidationAndKeysTests
{
    [Fact]
    public void Keys_HashTagged_Deterministic()
    {
        var contract = new MessageContractId("orders.created", 2);
        var contractKey1 = RedisValidation.FormatContractStreamKey("aster", contract);
        var contractKey2 = RedisValidation.FormatContractStreamKey("aster", contract);
        Assert.Equal(contractKey1, contractKey2);
        Assert.Equal("{aster}:{c:orders.created/v2}", contractKey1);

        var endpointKey = RedisValidation.FormatEndpointStreamKey("aster", "orders.processor");
        var dlqKey = RedisValidation.FormatDeadLetterStreamKey("aster", "orders.processor");
        Assert.Equal("{aster}:{e:orders.processor}", endpointKey);
        Assert.Equal("{aster}:{e:orders.processor}:dlq", dlqKey);

        // Same hash tag {prefix} ensures Redis Cluster slot affinity for Lua/batch ops within a prefix.
        Assert.StartsWith("{app-1.prod}:", RedisValidation.FormatContractStreamKey("app-1.prod", contract), StringComparison.Ordinal);
        Assert.StartsWith("{app-1.prod}:", RedisValidation.FormatEndpointStreamKey("app-1.prod", "ep1"), StringComparison.Ordinal);
        Assert.StartsWith("{app-1.prod}:", RedisValidation.FormatDeadLetterStreamKey("app-1.prod", "ep1"), StringComparison.Ordinal);
    }

    [Fact]
    public void Keys_TooLong_Throws()
    {
        var prefix = new string('a', 32);
        var longEndpoint = new string('b', 490);
        Assert.Throws<MessagingConfigurationException>(() =>
            RedisValidation.FormatEndpointStreamKey(prefix, longEndpoint));
        Assert.Throws<MessagingConfigurationException>(() =>
            RedisValidation.FormatDeadLetterStreamKey(prefix, longEndpoint));
        Assert.Throws<MessagingConfigurationException>(() =>
            RedisValidation.FormatContractStreamKey(prefix, new MessageContractId(new string('c', 490), 1)));

        // Braces forbidden in contract/endpoint names so hash tag cannot split unexpectedly.
        Assert.Throws<MessagingConfigurationException>(() =>
            RedisValidation.FormatEndpointStreamKey("aster", "orders{1}"));
        Assert.Throws<MessagingConfigurationException>(() =>
            RedisValidation.FormatEndpointStreamKey("aster", "orders}1"));
        Assert.Throws<MessagingConfigurationException>(() =>
            RedisValidation.FormatContractStreamKey("aster", new MessageContractId("orders.{v1}", 1)));
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("user:pass@localhost:6379")]
    [InlineData("redis://localhost:6379")]
    [InlineData("localhost:6379,password=ASTER-SECRET-SENTINEL")]
    [InlineData("localhost:6379?ssl=true")]
    [InlineData("localhost:6379;localhost:6380")]
    [InlineData("localhost:6379/0")]
    [InlineData("localhost:6379\\0")]
    [InlineData("localhost")]
    [InlineData("localhost:0")]
    [InlineData("localhost:65536")]
    [InlineData("localhost:abc")]
    [InlineData("[::1]")]
    [InlineData("local host:6379")]
    public void EndPoints_WithCredential_Rejected(string rawEndpoints)
    {
        var transport = new RedisTransport();
        var ex = Assert.Throws<MessagingConfigurationException>(() => transport.EndPoints(rawEndpoints));
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void EndPoints_ValidHostsAndIpv6_Accepted()
    {
        var parsed = RedisValidation.ParseAndValidateEndpoints("localhost:6379, [::1]:6380, redis.internal:6381");
        Assert.Collection(
            parsed,
            ep =>
            {
                Assert.Equal("localhost", ep.Host);
                Assert.Equal(6379, ep.Port);
            },
            ep =>
            {
                Assert.Equal("::1", ep.Host);
                Assert.Equal(6380, ep.Port);
            },
            ep =>
            {
                Assert.Equal("redis.internal", ep.Host);
                Assert.Equal(6381, ep.Port);
            });
    }

    [Fact]
    public async Task Plaintext_Credential_WithoutTls_StartFails()
    {
        await using var transport = new RedisTransport()
            .EndPoints("localhost:6379")
            .ConfigureSecurity(sec =>
            {
                sec.PasswordProvider = () => "ASTER-SECRET-SENTINEL";
                sec.UseTls = false;
                sec.AllowPlaintextCredentials = false;
            });

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("redis"));
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", ex.Message, StringComparison.Ordinal);

        // Missing endpoints at Start also throws MessagingConfigurationException.
        await using var noEndpoints = new RedisTransport();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => noEndpoints.Start("redis"));

        // ClaimInterval > ClaimIdleTime / 2 fails Start with MessagingConfigurationException.
        await using var badClaim = new RedisTransport()
            .EndPoints("localhost:6379")
            .ConfigureSecurity(sec => sec.AllowPlaintextCredentials = true);
        badClaim.ClaimIdleTime = TimeSpan.FromSeconds(8);
        badClaim.ClaimInterval = TimeSpan.FromSeconds(5);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => badClaim.Start("redis"));
    }

    [Fact]
    public async Task Plaintext_UsernameOnly_WithoutTls_StartFails_UnlessOptedIn()
    {
        await using var transport = new RedisTransport()
            .EndPoints("localhost:6379")
            .ConfigureSecurity(sec =>
            {
                sec.User = "aster-user";
                sec.UseTls = false;
                sec.AllowPlaintextCredentials = false;
            });

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("redis"));
    }

    [Fact]
    public async Task Options_Bounds()
    {
        var transport = new RedisTransport();

        // KeyPrefix: ^[a-z0-9]+([.-][a-z0-9]+)*$, <= 32
        Assert.ThrowsAny<ArgumentException>(() => transport.KeyPrefix = "");
        Assert.ThrowsAny<ArgumentException>(() => transport.KeyPrefix = "UPPER");
        Assert.ThrowsAny<ArgumentException>(() => transport.KeyPrefix = "bad_underscore");
        Assert.ThrowsAny<ArgumentException>(() => transport.KeyPrefix = ".leadingdot");
        Assert.ThrowsAny<ArgumentException>(() => transport.KeyPrefix = "trailingdot.");
        Assert.ThrowsAny<ArgumentException>(() => transport.KeyPrefix = "double..dot");
        Assert.ThrowsAny<ArgumentException>(() => transport.KeyPrefix = new string('a', 33));
        transport.KeyPrefix = "a1.b2-c3";
        transport.KeyPrefix = new string('z', 32);

        // Database: 0..255
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.Database = -1);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.Database = 256);
        transport.Database = 0;
        transport.Database = 255;

        // ClientName: null or <= 64, [A-Za-z0-9._-]
        Assert.ThrowsAny<ArgumentException>(() => transport.ClientName = "");
        Assert.ThrowsAny<ArgumentException>(() => transport.ClientName = "has space");
        Assert.ThrowsAny<ArgumentException>(() => transport.ClientName = "has:colon");
        Assert.ThrowsAny<ArgumentException>(() => transport.ClientName = new string('a', 65));
        transport.ClientName = null;
        transport.ClientName = "Service_1.node-A";

        // ConnectTimeout: 1s..60s
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ConnectTimeout = TimeSpan.FromMilliseconds(999));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ConnectTimeout = TimeSpan.FromSeconds(61));
        transport.ConnectTimeout = TimeSpan.FromSeconds(1);
        transport.ConnectTimeout = TimeSpan.FromSeconds(60);

        // PublishTimeout: 100ms..5m
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.PublishTimeout = TimeSpan.FromMilliseconds(99));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.PublishTimeout = TimeSpan.FromMinutes(5) + TimeSpan.FromMilliseconds(1));
        transport.PublishTimeout = TimeSpan.FromMilliseconds(100);
        transport.PublishTimeout = TimeSpan.FromMinutes(5);

        // MaxPollInterval: 10ms..5s
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxPollInterval = TimeSpan.FromMilliseconds(9));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxPollInterval = TimeSpan.FromMilliseconds(5001));
        transport.MaxPollInterval = TimeSpan.FromMilliseconds(10);
        transport.MaxPollInterval = TimeSpan.FromSeconds(5);

        // ClaimIdleTime: 5s..1h
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ClaimIdleTime = TimeSpan.FromMilliseconds(4999));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ClaimIdleTime = TimeSpan.FromHours(1) + TimeSpan.FromSeconds(1));
        transport.ClaimIdleTime = TimeSpan.FromSeconds(5);
        transport.ClaimIdleTime = TimeSpan.FromHours(1);

        // ClaimInterval: 1s..1h
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ClaimInterval = TimeSpan.FromMilliseconds(999));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ClaimInterval = TimeSpan.FromHours(1) + TimeSpan.FromSeconds(1));
        transport.ClaimInterval = TimeSpan.FromSeconds(1);
        transport.ClaimInterval = TimeSpan.FromHours(1);

        // MaxDeliveryCount: 2..1000
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxDeliveryCount = 1);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxDeliveryCount = 1001);
        transport.MaxDeliveryCount = 2;
        transport.MaxDeliveryCount = 1000;

        // MaxMessageBytes: 1024..67_108_864; Capabilities updates dynamically before Start.
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxMessageBytes = 1023);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxMessageBytes = 67_108_865);
        transport.MaxMessageBytes = 1024;
        Assert.Equal(0, transport.Capabilities.MaxPayloadBytes);
        transport.MaxMessageBytes = 67_108_864;
        Assert.Equal(67_108_864 - 8_192, transport.Capabilities.MaxPayloadBytes);

        // TrimInterval: Zero or 5s..1h
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.TrimInterval = TimeSpan.FromSeconds(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.TrimInterval = TimeSpan.FromSeconds(1));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.TrimInterval = TimeSpan.FromSeconds(4));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.TrimInterval = TimeSpan.FromHours(1) + TimeSpan.FromSeconds(1));
        transport.TrimInterval = TimeSpan.Zero;
        transport.TrimInterval = TimeSpan.FromSeconds(5);
        transport.TrimInterval = TimeSpan.FromHours(1);

        // DeadLetterMaxLength: null or 1000..1_000_000_000
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.DeadLetterMaxLength = 999);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.DeadLetterMaxLength = 1_000_000_001);
        transport.DeadLetterMaxLength = null;
        transport.DeadLetterMaxLength = 1_000;
        transport.DeadLetterMaxLength = 1_000_000_000;

        // HealthInterval: 1s..5m
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.HealthInterval = TimeSpan.FromMilliseconds(999));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.HealthInterval = TimeSpan.FromMinutes(5) + TimeSpan.FromMilliseconds(1));
        transport.HealthInterval = TimeSpan.FromSeconds(1);
        transport.HealthInterval = TimeSpan.FromMinutes(5);

        // All setters throw InvalidOperationException after Start.
        var fakeFactory = new FakePortFactory();
        await using var started = new RedisTransport(logger: null, new FakeTimeProvider(), fakeFactory)
            .EndPoints("localhost:6379");
        await started.Start("redis");

        Assert.Throws<InvalidOperationException>(() => started.EndPoints("localhost:6380"));
        Assert.Throws<InvalidOperationException>(() => started.ConfigureSecurity(_ => { }));
        Assert.Throws<InvalidOperationException>(() => started.KeyPrefix = "other");
        Assert.Throws<InvalidOperationException>(() => started.Database = 1);
        Assert.Throws<InvalidOperationException>(() => started.ClientName = "x");
        Assert.Throws<InvalidOperationException>(() => started.StartupConnectMode = RedisStartupConnectMode.Background);
        Assert.Throws<InvalidOperationException>(() => started.ConnectTimeout = TimeSpan.FromSeconds(2));
        Assert.Throws<InvalidOperationException>(() => started.PublishTimeout = TimeSpan.FromSeconds(2));
        Assert.Throws<InvalidOperationException>(() => started.MaxPollInterval = TimeSpan.FromMilliseconds(50));
        Assert.Throws<InvalidOperationException>(() => started.ClaimIdleTime = TimeSpan.FromSeconds(15));
        Assert.Throws<InvalidOperationException>(() => started.ClaimInterval = TimeSpan.FromSeconds(2));
        Assert.Throws<InvalidOperationException>(() => started.MaxDeliveryCount = 10);
        Assert.Throws<InvalidOperationException>(() => started.MaxMessageBytes = 4096);
        Assert.Throws<InvalidOperationException>(() => started.TrimInterval = TimeSpan.FromSeconds(10));
        Assert.Throws<InvalidOperationException>(() => started.DeadLetterMaxLength = 5000);
        Assert.Throws<InvalidOperationException>(() => started.HealthInterval = TimeSpan.FromSeconds(5));
    }

    [Fact]
    public void Configuration_NeverToString()
    {
        var repoRoot = FindRepoRoot();
        var redisDir = Path.Combine(repoRoot, "src", "Messaging", "Aster.Messaging.Transport.Redis");
        var files = Directory.GetFiles(redisDir, "*.cs", SearchOption.AllDirectories);
        Assert.NotEmpty(files);

        foreach (var file in files)
        {
            var content = File.ReadAllText(file);
            // ConfigurationOptions.ToString() / ToString(bool) leaks secrets; forbid calling ToString on config options.
            Assert.False(
                ConfigurationOptionsToStringRegex().IsMatch(content),
                $"Potential ConfigurationOptions.ToString() call detected in {file}.");
            Assert.False(
                OptionsVariableToStringRegex().IsMatch(content),
                $"Potential options/config ToString() call detected in {file}.");
        }
    }

    [GeneratedRegex(@"ConfigurationOptions.*\.ToString\s*\(", RegexOptions.IgnoreCase | RegexOptions.Compiled)]
    private static partial Regex ConfigurationOptionsToStringRegex();

    [GeneratedRegex(@"\b(config|configOptions|redisOptions|adminOptions|options)\.ToString\s*\(", RegexOptions.Compiled)]
    private static partial Regex OptionsVariableToStringRegex();

    [Fact]
    public void ResolvedRedisSecurity_ToString_RedactsPasswords()
    {
        const string passwordSecret = "ASTER-SECRET-PASSWORD-99";
        const string clientCertSecret = "ASTER-SECRET-PFX-99";

        var security = new ResolvedRedisSecurity(
            User: "aster-user",
            Password: passwordSecret,
            UseTls: true,
            TlsHost: "redis.internal",
            CaCertificatePath: "/etc/ssl/ca.pem",
            ClientCertificatePath: "/etc/ssl/client.pfx",
            ClientCertificatePassword: clientCertSecret,
            AllowPlaintextCredentials: false);

        var rendered = security.ToString();
        Assert.DoesNotContain(passwordSecret, rendered, StringComparison.Ordinal);
        Assert.DoesNotContain(clientCertSecret, rendered, StringComparison.Ordinal);
        Assert.Contains("[REDACTED]", rendered, StringComparison.Ordinal);
        Assert.Contains("redis.internal", rendered, StringComparison.Ordinal);
    }

    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Aster.slnx")))
            {
                return dir.FullName;
            }

            dir = dir.Parent;
        }

        throw new InvalidOperationException("Could not locate Aster.slnx from test output directory.");
    }
}
