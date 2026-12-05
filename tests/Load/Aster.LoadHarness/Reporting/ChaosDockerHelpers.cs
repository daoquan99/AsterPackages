using System.Diagnostics;
using System.Globalization;
using DotNet.Testcontainers.Containers;
using Microsoft.Data.SqlClient;
using Npgsql;
using Testcontainers.RabbitMq;
using Testcontainers.Redis;

namespace Aster.LoadHarness.Reporting;

internal static class ChaosDockerHelpers
{
    public static async Task PauseAndUnpauseContainerAsync(
        IContainer container,
        TimeSpan pauseDuration,
        CancellationToken cancellationToken)
    {
        var id = container.Id;
        await RunDockerCliAsync($"pause {id}", TimeSpan.FromSeconds(30), cancellationToken).ConfigureAwait(false);
        try
        {
            await Task.Delay(pauseDuration, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            // Always unpause even if cancelled so no paused container lingers.
            await RunDockerCliAsync($"unpause {id}", TimeSpan.FromSeconds(30), CancellationToken.None).ConfigureAwait(false);
        }
    }

    public static async Task RestartContainerAsync(IContainer container, CancellationToken cancellationToken)
    {
        await container.StopAsync(cancellationToken).ConfigureAwait(false);
        await container.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    public static async Task KillRabbitMqConnectionsAsync(RabbitMqContainer container, CancellationToken cancellationToken)
    {
        var result = await container.ExecAsync(["rabbitmqctl", "close_all_connections", "aster-chaos-kill"], cancellationToken)
            .ConfigureAwait(false);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"rabbitmqctl close_all_connections failed (exit={result.ExitCode}): {result.Stderr}");
        }
    }

    public static async Task KillRedisConnectionsAsync(RedisContainer container, CancellationToken cancellationToken)
    {
        var result = await container.ExecAsync(["redis-cli", "CLIENT", "KILL", "TYPE", "normal"], cancellationToken)
            .ConfigureAwait(false);
        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"redis-cli CLIENT KILL failed (exit={result.ExitCode}): {result.Stderr}");
        }
    }

    public static async Task KillKafkaConnectionsAsync(IContainer container, CancellationToken cancellationToken)
    {
        var id = container.Id;
        var networkJson = await RunDockerCliAsync(
            $"inspect -f \"{{{{json .NetworkSettings.Networks}}}}\" {id}",
            TimeSpan.FromSeconds(15),
            cancellationToken).ConfigureAwait(false);

        using var doc = System.Text.Json.JsonDocument.Parse(networkJson);
        var networks = doc.RootElement.EnumerateObject().Select(static p => p.Name).ToArray();
        if (networks.Length == 0)
        {
            throw new InvalidOperationException($"No Docker networks attached to container {id}.");
        }

        foreach (var net in networks)
        {
            await RunDockerCliAsync($"network disconnect {net} {id}", TimeSpan.FromSeconds(20), cancellationToken)
                .ConfigureAwait(false);
        }

        try
        {
            await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            foreach (var net in networks)
            {
                await RunDockerCliAsync($"network connect {net} {id}", TimeSpan.FromSeconds(20), CancellationToken.None)
                    .ConfigureAwait(false);
            }
        }
    }

    public static async Task KillSqlServerConnectionsAsync(
        string masterConnectionString,
        string databaseName,
        CancellationToken cancellationToken)
    {
        await using var conn = new SqlConnection(masterConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

        var spids = new List<short>();
        await using (var cmd = conn.CreateCommand())
        {
            cmd.CommandText = """
                SELECT session_id
                FROM sys.dm_exec_sessions
                WHERE database_id = DB_ID(@db)
                  AND session_id <> @@SPID
                  AND is_user_process = 1;
                """;
            cmd.Parameters.AddWithValue("@db", databaseName);
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                spids.Add(reader.GetInt16(0));
            }
        }

        foreach (var spid in spids)
        {
            try
            {
                await using var killCmd = conn.CreateCommand();
                killCmd.CommandText = string.Create(CultureInfo.InvariantCulture, $"KILL {spid};");
                await killCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (SqlException)
            {
                // Ignore sessions that already closed before KILL executed.
            }
        }
    }

    public static async Task KillPostgreSqlConnectionsAsync(
        string adminConnectionString,
        string databaseName,
        CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(adminConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = @db AND pid <> pg_backend_pid();
            """;
        cmd.Parameters.AddWithValue("@db", databaseName);
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<string> RunDockerCliAsync(
        string arguments,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        using var timeoutCts = new CancellationTokenSource(timeout);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        var psi = new ProcessStartInfo("docker", arguments)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };

        using var process = Process.Start(psi)
            ?? throw new InvalidOperationException($"Failed to start docker CLI for '{arguments}'.");

        var stdoutTask = process.StandardOutput.ReadToEndAsync(linkedCts.Token);
        var stderrTask = process.StandardError.ReadToEndAsync(linkedCts.Token);
        await process.WaitForExitAsync(linkedCts.Token).ConfigureAwait(false);

        var stdout = (await stdoutTask.ConfigureAwait(false)).Trim();
        var stderr = (await stderrTask.ConfigureAwait(false)).Trim();

        if (process.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"docker {arguments} failed (exit={process.ExitCode}): {stderr}");
        }

        return stdout;
    }
}
