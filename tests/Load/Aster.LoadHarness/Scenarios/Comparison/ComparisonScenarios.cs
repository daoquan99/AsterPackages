namespace Aster.LoadHarness.Scenarios.Comparison;

internal static class ComparisonTopologyCatalog
{
    public static readonly ComparisonTopologySpec C1 = new(
        Queue1Name: "compare-c1-e2e",
        Exchange1Name: "aster.compare.c1.message.v1");

    public static readonly ComparisonTopologySpec C2 = new(
        Queue1Name: "compare-c2-order-placed",
        Exchange1Name: "aster.compare.c2.order-placed.v1",
        Queue2Name: "compare-c2-stock-reserved",
        Exchange2Name: "aster.compare.c2.stock-reserved.v1");
}

[LoadScenario("compare.rabbitmq.e2e.aster")]
public sealed class CompareRabbitMqE2EAsterScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken) =>
        ComparisonScenarioRunner.RunAsync(
            "compare.rabbitmq.e2e.aster",
            ComparisonTopologyCatalog.C1,
            new AsterC1Driver(),
            options,
            context,
            cancellationToken);
}

[LoadScenario("compare.rabbitmq.e2e.masstransit")]
public sealed class CompareRabbitMqE2EMassTransitScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken) =>
        ComparisonScenarioRunner.RunAsync(
            "compare.rabbitmq.e2e.masstransit",
            ComparisonTopologyCatalog.C1,
            new MassTransitC1Driver(),
            options,
            context,
            cancellationToken);
}

[LoadScenario("compare.rabbitmq.e2e.wolverine")]
public sealed class CompareRabbitMqE2EWolverineScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken) =>
        ComparisonScenarioRunner.RunAsync(
            "compare.rabbitmq.e2e.wolverine",
            ComparisonTopologyCatalog.C1,
            new WolverineC1Driver(),
            options,
            context,
            cancellationToken);
}

[LoadScenario("compare.rabbitmq.mediator.aster")]
public sealed class CompareRabbitMqMediatorAsterScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken) =>
        ComparisonScenarioRunner.RunAsync(
            "compare.rabbitmq.mediator.aster",
            ComparisonTopologyCatalog.C2,
            new AsterC2Driver(),
            options,
            context,
            cancellationToken);
}

[LoadScenario("compare.rabbitmq.mediator.masstransit")]
public sealed class CompareRabbitMqMediatorMassTransitScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken) =>
        ComparisonScenarioRunner.RunAsync(
            "compare.rabbitmq.mediator.masstransit",
            ComparisonTopologyCatalog.C2,
            new MassTransitC2Driver(),
            options,
            context,
            cancellationToken);
}

[LoadScenario("compare.rabbitmq.mediator.wolverine")]
public sealed class CompareRabbitMqMediatorWolverineScenario : ILoadScenario
{
    public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken) =>
        ComparisonScenarioRunner.RunAsync(
            "compare.rabbitmq.mediator.wolverine",
            ComparisonTopologyCatalog.C2,
            new WolverineC2Driver(),
            options,
            context,
            cancellationToken);
}
