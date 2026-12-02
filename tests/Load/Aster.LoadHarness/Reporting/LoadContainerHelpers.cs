using System.Diagnostics;
using Testcontainers.Kafka;
using Testcontainers.MsSql;
using Testcontainers.RabbitMq;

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

    internal const string RabbitMqUsername = "guest";
    internal const string RabbitMqPassword = "guest";
    internal const string SqlServerPassword = "AsterLoad!Passw0rd2026";

    public static RabbitMqContainer BuildRabbitMqContainer()
    {
        var builder = new RabbitMqBuilder(RabbitMqImage)
            .WithUsername(RabbitMqUsername)
            .WithPassword(RabbitMqPassword);
        return LoadRunContext.ApplyContainerLimits<RabbitMqBuilder, RabbitMqContainer, RabbitMqConfiguration>(builder).Build();
    }

    public static KafkaContainer BuildKafkaContainer()
    {
        var builder = new KafkaBuilder(KafkaImage)
            .WithKRaft()
            .WithEnvironment("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false");
        return LoadRunContext.ApplyContainerLimits<KafkaBuilder, KafkaContainer, KafkaConfiguration>(builder).Build();
    }

    public static MsSqlContainer BuildSqlServerContainer()
    {
        var builder = new MsSqlBuilder(SqlServerImage)
            .WithPassword(SqlServerPassword)
            .WithEnvironment("MSSQL_MEMORY_LIMIT_MB", "2048");
        var limited = LoadRunContext.ApplyContainerLimits<MsSqlBuilder, MsSqlContainer, MsSqlConfiguration>(builder)
            .WithCreateParameterModifier(p =>
            {
                p.HostConfig ??= new();
                p.HostConfig.MemorySwap = LoadRunContext.ContainerMemoryBytes * 2;
                if (Environment.ProcessorCount >= 2)
                {
                    p.HostConfig.CpusetCpus = "0-1";
                }
            });
        return limited.Build();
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
