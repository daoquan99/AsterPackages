using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using DotNet.Testcontainers.Containers;
using Testcontainers.Kafka;
using Testcontainers.MsSql;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;
using Testcontainers.Redis;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Container builders with pinned images, ADR-025 resource caps (2 CPU / 2 GiB), Ryuk enabled (R10-16),
/// and safe disposal helpers.
/// </summary>
public static class LoadContainerHelpers
{
    public const string RabbitMqImage = "rabbitmq:4.1-management";
    public const string KafkaImage = "confluentinc/cp-kafka:7.9.0";
    public const string SqlServerImage = "mcr.microsoft.com/mssql/server:2022-CU20-ubuntu-22.04";
    public const string PostgreSqlImage = "postgres:17-alpine";
    public const string RedisImage = "redis:7.4-alpine";

    internal const string RabbitMqUsername = "guest";
    internal static readonly string RabbitMqPassword = CreateEphemeralPassword();
    internal static readonly string SqlServerPassword = CreateEphemeralPassword();
    internal static readonly string PostgreSqlPassword = CreateEphemeralPassword();

    internal static string CreateEphemeralPassword()
    {
        Span<byte> randomBytes = stackalloc byte[12];
        RandomNumberGenerator.Fill(randomBytes);
        return $"A1!{Convert.ToHexString(randomBytes)}z";
    }

    public static int FindUnusedTcpPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    public static RabbitMqContainer BuildRabbitMqContainer() => BuildRabbitMqContainer(exposeManagement: false);

    public static RabbitMqContainer BuildRabbitMqContainer(bool exposeManagement, int? fixedAmqpPort = null, int? fixedManagementPort = null)
    {
        var builder = new RabbitMqBuilder(RabbitMqImage)
            .WithUsername(RabbitMqUsername)
            .WithPassword(RabbitMqPassword);
        if (fixedAmqpPort.HasValue)
        {
            builder = builder.WithPortBinding(fixedAmqpPort.Value, 5672);
        }

        if (exposeManagement)
        {
            builder = fixedManagementPort.HasValue
                ? builder.WithPortBinding(fixedManagementPort.Value, 15672)
                : builder.WithPortBinding(15672, assignRandomHostPort: true);
        }

        return LoadRunContext.ApplyContainerLimits<RabbitMqBuilder, RabbitMqContainer, RabbitMqConfiguration>(builder).Build();
    }

    public static KafkaContainer BuildKafkaContainer(int? fixedHostPort = null)
    {
        var builder = new KafkaBuilder(KafkaImage)
            .WithKRaft()
            .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
        if (fixedHostPort.HasValue)
        {
            builder = builder.WithPortBinding(fixedHostPort.Value, KafkaBuilder.KafkaPort);
        }

        return LoadRunContext.ApplyContainerLimits<KafkaBuilder, KafkaContainer, KafkaConfiguration>(builder).Build();
    }

    public static MsSqlContainer BuildSqlServerContainer(
        int? fixedHostPort = null,
        int? sqlMemoryMb = null,
        int? containerMemoryMb = null)
    {
        var effectiveContainerMb = containerMemoryMb ?? (int)(LoadRunContext.ContainerMemoryBytes / (1024L * 1024L));
        var effectiveMemoryBytes = effectiveContainerMb * 1024L * 1024L;
        var effectiveSqlMemoryMb = sqlMemoryMb ?? (int)(effectiveContainerMb * 3L / 4L);
        var builder = new MsSqlBuilder(SqlServerImage)
            .WithPassword(SqlServerPassword)
            .WithEnvironment("MSSQL_MEMORY_LIMIT_MB", effectiveSqlMemoryMb.ToString(CultureInfo.InvariantCulture));
        if (fixedHostPort.HasValue)
        {
            builder = builder.WithPortBinding(fixedHostPort.Value, MsSqlBuilder.MsSqlPort);
        }

        var limited = LoadRunContext.ApplyContainerLimits<MsSqlBuilder, MsSqlContainer, MsSqlConfiguration>(builder, effectiveMemoryBytes)
            .WithCreateParameterModifier(p =>
            {
                p.HostConfig ??= new();
                p.HostConfig.MemorySwap = effectiveMemoryBytes * 2;
                if (Environment.ProcessorCount >= 2)
                {
                    p.HostConfig.CpusetCpus = "0-1";
                }
            });
        return limited.Build();
    }

    public static PostgreSqlContainer BuildPostgreSqlContainer(int? fixedHostPort = null)
    {
        var builder = new PostgreSqlBuilder(PostgreSqlImage)
            .WithUsername("postgres")
            .WithPassword(PostgreSqlPassword)
            .WithDatabase("postgres");
        if (fixedHostPort.HasValue)
        {
            builder = builder.WithPortBinding(fixedHostPort.Value, PostgreSqlBuilder.PostgreSqlPort);
        }

        return LoadRunContext.ApplyContainerLimits<PostgreSqlBuilder, PostgreSqlContainer, PostgreSqlConfiguration>(builder)
            .Build();
    }

    public static RedisContainer BuildRedisContainer(int? fixedHostPort = null, bool appendOnly = false)
    {
        var builder = new RedisBuilder(RedisImage);
        if (fixedHostPort.HasValue)
        {
            builder = builder.WithPortBinding(fixedHostPort.Value, RedisBuilder.RedisPort);
        }

        if (appendOnly)
        {
            builder = builder.WithCommand("redis-server", "--appendonly", "yes", "--appendfsync", "everysec");
        }

        return LoadRunContext.ApplyContainerLimits<RedisBuilder, RedisContainer, RedisConfiguration>(builder)
            .Build();
    }

    public static async Task<TContainer> StartWithFixedPortRetryAsync<TContainer>(
        Func<int, TContainer> buildContainer,
        LoadRunContext context,
        CancellationToken cancellationToken)
        where TContainer : IContainer
    {
        Exception? lastError = null;
        for (var attempt = 0; attempt < 3; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var port = FindUnusedTcpPort();
            var container = buildContainer(port);
            try
            {
                await container.StartAsync(cancellationToken).ConfigureAwait(false);
                context.RegisterForDisposal(container);
                return container;
            }
            catch (Exception ex) when (attempt < 2 && !cancellationToken.IsCancellationRequested)
            {
                lastError = ex;
                await DisposeQuietlyAsync(container).ConfigureAwait(false);
                await Task.Delay(500, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                await DisposeQuietlyAsync(container).ConfigureAwait(false);
                throw;
            }
        }

        throw lastError ?? new InvalidOperationException("Failed to start container on a fixed host port.");
    }

    public static async Task<string> ResolveImageWithDigestAsync(string imageTag, CancellationToken cancellationToken)
    {
        try
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(5));

            var psi = new ProcessStartInfo("docker", $"image inspect --format \"{{{{index .RepoDigests 0}}}}\" {imageTag}")
            {
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };

            using var process = Process.Start(psi);
            if (process is not null)
            {
                var stdout = (await process.StandardOutput.ReadToEndAsync(timeoutCts.Token).ConfigureAwait(false)).Trim();
                await process.WaitForExitAsync(timeoutCts.Token).ConfigureAwait(false);
                if (process.ExitCode == 0 && !string.IsNullOrWhiteSpace(stdout))
                {
                    return $"{imageTag} ({stdout})";
                }
            }
        }
        catch
        {
            // Fall back to pinned image tag when docker CLI metadata lookup fails.
        }

        return imageTag;
    }

    public static async ValueTask DisposeQuietlyAsync(IAsyncDisposable? resource)
    {
        if (resource is null)
        {
            return;
        }

        try
        {
            await resource.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // Best-effort cleanup in finally even when stopping on Ctrl+C or --max-duration (R10-16).
        }
    }

    public static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        string failureMessage,
        CancellationToken cancellationToken)
    {
        using var timeoutCts = new CancellationTokenSource(timeout);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        while (!await condition().ConfigureAwait(false))
        {
            if (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(failureMessage);
            }

            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await Task.Delay(50, linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException(failureMessage);
            }
        }
    }
}
