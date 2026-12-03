using System.Diagnostics;
using System.Globalization;
using Aster.LoadHarness.Reporting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.LoadHarness.Scenarios.Comparison;

internal static class ComparisonDriverSupport
{
    public static HostApplicationBuilder CreateEmptyHostBuilder() =>
        Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

    public static void ConfigureNullLoggingAndNoHealthChecks(IServiceCollection services)
    {
        for (var i = services.Count - 1; i >= 0; i--)
        {
            var d = services[i];
            var serviceName = d.ServiceType.FullName ?? string.Empty;
            var implName = d.ImplementationType?.FullName
                ?? d.ImplementationInstance?.GetType().FullName
                ?? string.Empty;

            if (serviceName.Contains("HealthCheck", StringComparison.OrdinalIgnoreCase)
                || implName.Contains("HealthCheck", StringComparison.OrdinalIgnoreCase))
            {
                services.RemoveAt(i);
            }
        }

        services.Replace(ServiceDescriptor.Singleton<ILoggerFactory>(NullLoggerFactory.Instance));
        services.Replace(ServiceDescriptor.Singleton(typeof(ILogger<>), typeof(NullLogger<>)));
    }

    public static void AssertNullLoggingAndNoHealthChecks(IServiceProvider services, string label)
    {
        var loggerFactory = services.GetRequiredService<ILoggerFactory>();
        var probe = loggerFactory.CreateLogger("Aster.LoadHarness.Comparison.Probe");
        if (probe.IsEnabled(LogLevel.Warning) || probe.IsEnabled(LogLevel.Information))
        {
            throw new InvalidOperationException($"{label}: expected NullLogger/disabled logging.");
        }

        var healthHosted = services.GetServices<IHostedService>()
            .Where(s => s.GetType().FullName?.Contains("HealthCheck", StringComparison.OrdinalIgnoreCase) == true)
            .Select(s => s.GetType().FullName)
            .ToArray();

        if (healthHosted.Length > 0)
        {
            throw new InvalidOperationException(
                $"{label}: background health check hosted services must be disabled (found: {string.Join(", ", healthHosted)}).");
        }
    }

    public static async Task StopAndDisposeHostQuietlyAsync(IHost? host)
    {
        if (host is null)
        {
            return;
        }

        try
        {
            await host.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort shutdown in finally.
        }

        if (host is IAsyncDisposable asyncDisposable)
        {
            await LoadContainerHelpers.DisposeQuietlyAsync(asyncDisposable).ConfigureAwait(false);
        }
        else
        {
            try
            {
                host.Dispose();
            }
            catch
            {
                // Best-effort cleanup in finally.
            }
        }
    }
}

/// <summary>
/// Neutral shared runner for ADR-030 Wave 2 RabbitMQ C1/C2 comparison scenarios (R30-1..R30-4, R30-8).
/// Owns container lifecycle, topology pre-declaration, shared producer loop, Management API wire probing,
/// concurrency assertion, and correctness/step-order evaluation.
/// </summary>
public static class ComparisonScenarioRunner
{
    public static async Task<LoadRunResult> RunAsync(
        string scenarioId,
        ComparisonTopologySpec topology,
        IComparisonDriver driver,
        LoadOptions options,
        LoadRunContext context,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scenarioId);
        ArgumentNullException.ThrowIfNull(topology);
        ArgumentNullException.ThrowIfNull(driver);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(context);

        var container = ComparisonRabbitMqTopology.BuildRabbitMqManagementContainer();
        context.RegisterForDisposal(container);

        var started = false;
        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var uri = container.GetConnectionString();
            var mgmtPort = container.GetMappedPublicPort(ComparisonRabbitMqTopology.ManagementPort);
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);

            var probeQueueName = $"{topology.Queue1Name}.probe";
            await ComparisonRabbitMqTopology.PreDeclareTopologyAsync(uri, topology, probeQueueName, cancellationToken)
                .ConfigureAwait(false);

            var registry = new ComparisonTrackerRegistry();
            var concurrencyProbe = new ConcurrencyProbe();

            await driver.StartAsync(options, uri, topology, registry, concurrencyProbe, cancellationToken)
                .ConfigureAwait(false);
            started = true;

            var measuredRunId = $"m-{Guid.NewGuid():N}";
            var padding = topology.IsTwoHopWorkflow
                ? ComparisonPayloadHelper.CreateC2Padding(options.PayloadBytes, measuredRunId)
                : ComparisonPayloadHelper.CreateC1Padding(options.PayloadBytes, measuredRunId);

            // Warmup (or 1-message probe if Warmup == 0) + Management API wire/topology probe.
            if (options.Warmup > 0)
            {
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                var warmupTracker = new LoadCorrectnessTracker(options.Warmup);
                var warmupWorkflow = topology.IsTwoHopWorkflow
                    ? new ComparisonWorkflowTracker(options.Warmup, warmupTracker)
                    : null;
                registry.Register(warmupRunId, warmupTracker, warmupWorkflow);
                try
                {
                    await RunProducerLoopAsync(driver, options.Producers, options.Warmup, warmupRunId, padding, cancellationToken)
                        .ConfigureAwait(false);
                    await warmupTracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);

                    if (warmupWorkflow is not null && !warmupWorkflow.VerifyAllSteps(options.Warmup, out var wfWarmupError))
                    {
                        throw new InvalidOperationException($"[{driver.ScenarioLabel}] Warmup workflow failed: {wfWarmupError}");
                    }
                }
                finally
                {
                    registry.Unregister(warmupRunId);
                }
            }
            else
            {
                var probeRunId = $"p-{Guid.NewGuid():N}";
                var probeTracker = new LoadCorrectnessTracker(1);
                var probeWorkflow = topology.IsTwoHopWorkflow
                    ? new ComparisonWorkflowTracker(1, probeTracker)
                    : null;
                registry.Register(probeRunId, probeTracker, probeWorkflow);
                try
                {
                    await driver.PublishAsync(probeRunId, 0, padding, cancellationToken).ConfigureAwait(false);
                    await probeTracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    registry.Unregister(probeRunId);
                }
            }

            _ = await ComparisonRabbitMqTopology.ProbeBrokerStateAsync(
                mgmtPort,
                topology,
                probeQueueName,
                driver,
                cancellationToken).ConfigureAwait(false);

            await ComparisonRabbitMqTopology.DeleteProbeQueueAsync(uri, probeQueueName, cancellationToken)
                .ConfigureAwait(false);

            // Reset concurrency probe after warmup so maxInFlight measures the actual measured run.
            concurrencyProbe.Reset();

            var tracker = new LoadCorrectnessTracker(options.Messages);
            var workflowTracker = topology.IsTwoHopWorkflow
                ? new ComparisonWorkflowTracker(options.Messages, tracker)
                : null;
            context.SetActiveTracker(tracker, options.Messages, imageInfo);
            registry.Register(measuredRunId, tracker, workflowTracker);
            try
            {
                var snapshot = LoadRunContext.BeginMeasurement();

                var publishTask = RunProducerLoopAsync(
                    driver,
                    options.Producers,
                    options.Messages,
                    measuredRunId,
                    padding,
                    cancellationToken);

                await Task.WhenAll(publishTask, tracker.AllUniqueReceivedTask).ConfigureAwait(false);
                var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
                var latency = tracker.GetLatencySummaryMs();

                var extraPassed = true;
                var failureReasons = new List<string>();

                var observedMaxInFlight = concurrencyProbe.MaxInFlight;
                var observedMaxSecondaryInFlight = concurrencyProbe.MaxSecondaryInFlight;
                if (options.ConsumerConcurrency >= 2 && options.Messages >= options.ConsumerConcurrency * 2)
                {
                    if (observedMaxInFlight < 2 || observedMaxInFlight > options.ConsumerConcurrency)
                    {
                        extraPassed = false;
                        failureReasons.Add(
                            $"Observed maxInFlight={observedMaxInFlight} must satisfy 2 <= maxInFlight <= {options.ConsumerConcurrency}.");
                    }

                    if (topology.IsTwoHopWorkflow && (observedMaxSecondaryInFlight < 1 || observedMaxSecondaryInFlight > options.ConsumerConcurrency))
                    {
                        extraPassed = false;
                        failureReasons.Add(
                            $"Observed secondary maxInFlight={observedMaxSecondaryInFlight} must satisfy 1 <= maxInFlight <= {options.ConsumerConcurrency}.");
                    }
                }

                if (workflowTracker is not null && !workflowTracker.VerifyAllSteps(options.Messages, out var wfFailure))
                {
                    extraPassed = false;
                    failureReasons.Add(wfFailure!);
                }

                var secondarySuffix = topology.IsTwoHopWorkflow
                    ? $" maxInFlight2={observedMaxSecondaryInFlight}/{options.ConsumerConcurrency}"
                    : string.Empty;
                Console.WriteLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"[comparison-run] scenario={scenarioId} label=\"{driver.ScenarioLabel}\" msg/s={delta.MessagesPerSecond:F1} p50Ms={latency.P50Ms:F2} p99Ms={latency.P99Ms:F2} maxInFlight={observedMaxInFlight}/{options.ConsumerConcurrency}{secondarySuffix} serializedBodyBytes={driver.SerializedBodyBytes} duplicates={tracker.DuplicateDeliveries}"));

                return LoadCorrectnessTracker.EvaluateResult(
                    scenario: scenarioId,
                    runIndex: 1,
                    expectedMessages: options.Messages,
                    uniqueReceivedMessages: tracker.UniqueReceived,
                    duplicateMessages: tracker.DuplicateDeliveries,
                    metrics: delta,
                    latencyMs: latency,
                    containerImage: imageInfo,
                    extraConditionPassed: extraPassed,
                    extraFailureReason: failureReasons.Count > 0 ? string.Join("; ", failureReasons) : null);
            }
            finally
            {
                registry.Unregister(measuredRunId);
            }
        }
        finally
        {
            if (started)
            {
                try
                {
                    await driver.StopAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort cleanup.
                }
            }

            await LoadContainerHelpers.DisposeQuietlyAsync(driver).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(container).ConfigureAwait(false);
        }
    }

    internal static async Task RunProducerLoopAsync(
        IComparisonDriver driver,
        int producers,
        long messageCount,
        string runId,
        string padding,
        CancellationToken cancellationToken)
    {
        if (messageCount <= 0)
        {
            return;
        }

        var workerCount = (int)Math.Min(Math.Max(1, producers), messageCount);
        long nextSeq = -1;

        var workers = new Task[workerCount];
        for (var w = 0; w < workerCount; w++)
        {
            workers[w] = Task.Run(async () =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var seq = Interlocked.Increment(ref nextSeq);
                    if (seq >= messageCount)
                    {
                        break;
                    }

                    await driver.PublishAsync(runId, seq, padding, cancellationToken).ConfigureAwait(false);
                }
            }, cancellationToken);
        }

        await Task.WhenAll(workers).ConfigureAwait(false);
    }
}
