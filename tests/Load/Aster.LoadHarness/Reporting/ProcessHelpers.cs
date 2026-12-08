using System.Diagnostics;

namespace Aster.LoadHarness.Reporting;

internal static class ProcessHelpers
{
    private static readonly TimeSpan CleanupDrainTimeout = TimeSpan.FromSeconds(2);

    public static string? TryRunForStdOut(
        string fileName,
        string arguments,
        int timeoutMs,
        string? workingDirectory = null)
    {
        try
        {
            using var cts = new CancellationTokenSource(timeoutMs);
            var (exitCode, stdout, _) = Task
                .Run(() => RunAsync(fileName, arguments, cts.Token, workingDirectory))
                .GetAwaiter()
                .GetResult();
            return exitCode == 0 && !string.IsNullOrWhiteSpace(stdout) ? stdout : null;
        }
        catch
        {
            return null;
        }
    }

    public static async Task<(int ExitCode, string StdOut, string StdErr)> RunAsync(
        string fileName,
        string arguments,
        CancellationToken cancellationToken,
        string? workingDirectory = null)
    {
        cancellationToken.ThrowIfCancellationRequested();

        var psi = new ProcessStartInfo(fileName, arguments)
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        if (!string.IsNullOrWhiteSpace(workingDirectory))
        {
            psi.WorkingDirectory = workingDirectory;
        }

        using var process = Process.Start(psi)
            ?? throw new InvalidOperationException($"Failed to start '{fileName} {arguments}'.");

        process.StandardInput.Close();
        var stdoutTask = process.StandardOutput.ReadToEndAsync();
        var stderrTask = process.StandardError.ReadToEndAsync();
        try
        {
            await process.WaitForExitAsync(cancellationToken).ConfigureAwait(false);
            await Task.WhenAll(stdoutTask, stderrTask).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            TryKillTree(process);
            await DrainAfterKillAsync(process, stdoutTask, stderrTask).ConfigureAwait(false);
            throw;
        }

        var stdout = (await stdoutTask.ConfigureAwait(false)).Trim();
        var stderr = (await stderrTask.ConfigureAwait(false)).Trim();
        return (process.ExitCode, stdout, stderr);
    }

    private static async Task DrainAfterKillAsync(Process process, Task<string> stdoutTask, Task<string> stderrTask)
    {
        try
        {
            using var drainCts = new CancellationTokenSource(CleanupDrainTimeout);
            await Task.WhenAll(
                process.WaitForExitAsync(drainCts.Token),
                stdoutTask,
                stderrTask).WaitAsync(drainCts.Token).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort bounded drain after killing the process tree; observe any residual task faults.
            _ = stdoutTask.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            _ = stderrTask.ContinueWith(
                static t => _ = t.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }

    private static void TryKillTree(Process process)
    {
        try
        {
            // Do not guard on HasExited: descendants can outlive the direct child while holding pipes.
            process.Kill(entireProcessTree: true);
        }
        catch
        {
            // Best-effort cleanup on timeout or cancellation.
        }
    }
}
