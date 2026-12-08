using System.Diagnostics;
using System.Globalization;
using System.Text;
using Aster.LoadHarness.Reporting;

namespace Aster.LoadHarness.Tests;

public sealed class ProcessHelpersTests
{
    [Fact]
    public async Task TryRunForStdOut_InteractivePrompt_ReturnsNullPromptlyWithoutHanging()
    {
        var encoded = EncodePwsh("$ErrorActionPreference = 'Stop'; Read-Host 'prompt'");
        // Give cold pwsh startup generous headroom under 50-process CI load while remaining well below timeoutMs so a real stdin hang still fails.
        var result = await Task.Run(() => ProcessHelpers.TryRunForStdOut(
                "pwsh",
                $"-NoProfile -NonInteractive -EncodedCommand {encoded}",
                timeoutMs: 60_000))
            .WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Null(result);
    }

    [Fact]
    public async Task RunAsync_StdinEof_ExitsPromptlyWithoutNonInteractiveFlag()
    {
        var encoded = EncodePwsh("$line = [Console]::In.ReadLine(); if ($null -eq $line) { exit 0 } else { exit 2 }");
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var result = await ProcessHelpers.RunAsync(
            "pwsh",
            $"-NoProfile -EncodedCommand {encoded}",
            cts.Token);

        Assert.Equal(0, result.ExitCode);
    }

    [Fact]
    public async Task TryRunForStdOut_OrphanedGrandchildHoldingPipe_ReturnsNullWithinTimeout()
    {
        var pidFile = Path.Combine(Path.GetTempPath(), $"aster-proc-test-{Guid.NewGuid():N}.pid");
        var encoded = EncodePwsh(CreateGrandchildPipeHolderScript(pidFile, sleepSeconds: 25));
        try
        {
            var result = await Task.Run(() => ProcessHelpers.TryRunForStdOut(
                    "pwsh",
                    $"-NoProfile -NonInteractive -EncodedCommand {encoded}",
                    timeoutMs: 8000))
                .WaitAsync(TimeSpan.FromSeconds(18));

            Assert.Null(result);

            if (OperatingSystem.IsWindows())
            {
                AssertGrandchildDead(pidFile);
            }
        }
        finally
        {
            CleanupGrandchildAndPidFile(pidFile);
        }
    }

    [Fact]
    public async Task RunAsync_OrphanedGrandchildHoldingPipe_CancelsAndKillsTreePromptly()
    {
        var pidFile = Path.Combine(Path.GetTempPath(), $"aster-proc-test-{Guid.NewGuid():N}.pid");
        var encoded = EncodePwsh(CreateGrandchildPipeHolderScript(pidFile, sleepSeconds: 25));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        try
        {
            var runTask = ProcessHelpers.RunAsync("pwsh", $"-NoProfile -NonInteractive -EncodedCommand {encoded}", cts.Token);
            await WaitForFileAsync(pidFile, TimeSpan.FromSeconds(15));
            cts.CancelAfter(TimeSpan.FromMilliseconds(200));

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => runTask.WaitAsync(TimeSpan.FromSeconds(10)));

            if (OperatingSystem.IsWindows())
            {
                AssertGrandchildDead(pidFile);
            }
        }
        finally
        {
            CleanupGrandchildAndPidFile(pidFile);
        }
    }

    private static string CreateGrandchildPipeHolderScript(string pidFile, int sleepSeconds)
    {
        var grandchildArgs = $"-NoProfile -NonInteractive -EncodedCommand {EncodePwsh($"Start-Sleep -Seconds {sleepSeconds}")}";
        var escapedPidPath = pidFile.Replace("'", "''", StringComparison.Ordinal);
        return $"""
            $psi = [System.Diagnostics.ProcessStartInfo]::new('pwsh', '{grandchildArgs}')
            $psi.UseShellExecute = $false
            $child = [System.Diagnostics.Process]::Start($psi)
            [System.IO.File]::WriteAllText('{escapedPidPath}', $child.Id.ToString([System.Globalization.CultureInfo]::InvariantCulture))
            [Console]::Out.WriteLine('parent-done')
            [Console]::Out.Flush()
            """;
    }

    private static async Task WaitForFileAsync(string path, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!File.Exists(path))
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException($"Timed out waiting for '{path}'.");
            }

            await Task.Delay(50).ConfigureAwait(false);
        }
    }

    private static string EncodePwsh(string script) =>
        Convert.ToBase64String(Encoding.Unicode.GetBytes(script));

    private static void AssertGrandchildDead(string pidFile)
    {
        Assert.True(File.Exists(pidFile), "Expected parent script to record grandchild PID.");
        var pidText = File.ReadAllText(pidFile).Trim();
        Assert.True(int.TryParse(pidText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var pid));
        try
        {
            using var proc = Process.GetProcessById(pid);
            Assert.True(proc.HasExited || proc.WaitForExit(1000), $"Grandchild process {pid} survived tree kill.");
        }
        catch (ArgumentException)
        {
            // Process already exited and is no longer present in the OS process table.
        }
    }

    private static void CleanupGrandchildAndPidFile(string pidFile)
    {
        try
        {
            if (File.Exists(pidFile))
            {
                var pidText = File.ReadAllText(pidFile).Trim();
                if (int.TryParse(pidText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var pid))
                {
                    try
                    {
                        using var proc = Process.GetProcessById(pid);
                        if (!proc.HasExited)
                        {
                            proc.Kill(entireProcessTree: true);
                        }
                    }
                    catch
                    {
                        // Ignore already-exited processes.
                    }
                }

                File.Delete(pidFile);
            }
        }
        catch
        {
            // Best-effort test cleanup.
        }
    }
}
