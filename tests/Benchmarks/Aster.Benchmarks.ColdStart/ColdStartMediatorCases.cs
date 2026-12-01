using Aster.Mediator;
using JasperFx.CodeGeneration;
using MassTransit;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.Attributes;

[assembly: global::Mediator.MediatorOptions(
    Namespace = "Aster.Benchmarks.ColdStart.MartinothamarGenerated",
    ServiceLifetime = ServiceLifetime.Transient)]
[assembly: global::Foundatio.Mediator.MediatorConfiguration(
    HandlerLifetime = global::Foundatio.Mediator.MediatorLifetime.Transient,
    MiddlewareLifetime = global::Foundatio.Mediator.MediatorLifetime.Transient)]

namespace Aster.Benchmarks.ColdStart;

internal static partial class ColdStartCases
{
    [ColdStartCase("mediator.aster-runtime")]
    public static async Task<int> RunAsterRuntimeAsync()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.UseGeneratedRegistrations = false;
            o.MediatorLifetime = ServiceLifetime.Transient;
            o.HandlerLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssemblyContaining<AsterColdStartProcessor>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        var result = await sender.Send(new AsterColdStartRequest(42)).ConfigureAwait(false);
        return VerifyResult(result, "mediator.aster-runtime");
    }

    [ColdStartCase("mediator.aster-generated")]
    public static async Task<int> RunAsterGeneratedAsync()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.UseGeneratedRegistrations = true;
            o.MediatorLifetime = ServiceLifetime.Transient;
            o.HandlerLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssemblyContaining<AsterColdStartProcessor>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        var result = await sender.Send(new AsterColdStartRequest(42)).ConfigureAwait(false);
        return VerifyResult(result, "mediator.aster-generated");
    }

    [ColdStartCase("mediator.mediatr")]
    public static async Task<int> RunMediatRAsync()
    {
        var services = new ServiceCollection();
        services.AddMediatR(c =>
        {
            c.Lifetime = ServiceLifetime.Transient;
            c.RegisterServicesFromAssemblyContaining<MediatRColdStartProcessor>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<global::MediatR.ISender>();
        var result = await sender.Send(new MediatRColdStartRequest(42)).ConfigureAwait(false);
        return VerifyResult(result, "mediator.mediatr");
    }

    [ColdStartCase("mediator.martinothamar")]
    public static async Task<int> RunMartinothamarMediatorAsync()
    {
        var services = new ServiceCollection();
        services.AddMediator();

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<global::Mediator.ISender>();
        var result = await sender.Send(new MartinothamarColdStartRequest(42)).ConfigureAwait(false);
        return VerifyResult(result, "mediator.martinothamar");
    }

    [ColdStartCase("mediator.masstransit")]
    public static async Task<int> RunMassTransitAsync()
    {
        var services = new ServiceCollection();
        services.AddMediator(cfg => cfg.AddConsumer<MassTransitColdStartResponder>());

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        var mediator = scope.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IScopedMediator>();
        var client = mediator.CreateRequestClient<MassTransitColdStartRequest>();
        var response = await client.GetResponse<MassTransitColdStartResponse>(new MassTransitColdStartRequest(42)).ConfigureAwait(false);
        return VerifyResult(response.Message.Value, "mediator.masstransit");
    }

    [ColdStartCase("mediator.foundatio")]
    public static async Task<int> RunFoundatioAsync()
    {
        var services = new ServiceCollection();
        global::Foundatio.Mediator.MediatorExtensions.AddMediator(
            services,
            b => b.SetMediatorLifetime(ServiceLifetime.Transient));

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var mediator = scope.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
        var result = await mediator.InvokeAsync(new FoundatioColdStartRequest(42)).ConfigureAwait(false);
        return VerifyResult(result, "mediator.foundatio");
    }

    [ColdStartCase("mediator.wolverine")]
    public static async Task<int> RunWolverineAsync()
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });
        builder.UseWolverine(opts =>
        {
            opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic;
            opts.Discovery.DisableConventionalDiscovery().IncludeType<WolverineColdStartProcessor>();
        });

        using var host = builder.Build();
        await host.StartAsync().ConfigureAwait(false);
        try
        {
            await using var scope = host.Services.CreateAsyncScope();
            var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
            var result = await bus.InvokeAsync<int>(new WolverineColdStartRequest(42)).ConfigureAwait(false);
            return VerifyResult(result, "mediator.wolverine");
        }
        finally
        {
            await host.StopAsync().ConfigureAwait(false);
        }
    }

    private static int VerifyResult(int result, string caseId)
    {
        if (result != 43)
        {
            throw new InvalidOperationException($"Cold-start case '{caseId}' returned {result}; expected 43.");
        }

        return result;
    }
}

public sealed record AsterColdStartRequest(int Value) : Aster.Mediator.IRequest<int>;

[global::Foundatio.Mediator.FoundatioIgnore]
[WolverineIgnore]
public sealed class AsterColdStartProcessor : Aster.Mediator.IRequestHandler<AsterColdStartRequest, int>
{
    public Task<int> Handle(AsterColdStartRequest request, CancellationToken ct) =>
        Task.FromResult(request.Value + 1);
}

public sealed record MediatRColdStartRequest(int Value) : global::MediatR.IRequest<int>;

[global::Foundatio.Mediator.FoundatioIgnore]
[WolverineIgnore]
public sealed class MediatRColdStartProcessor : global::MediatR.IRequestHandler<MediatRColdStartRequest, int>
{
    public Task<int> Handle(MediatRColdStartRequest request, CancellationToken cancellationToken) =>
        Task.FromResult(request.Value + 1);
}

public sealed record MartinothamarColdStartRequest(int Value) : global::Mediator.IRequest<int>;

[global::Foundatio.Mediator.FoundatioIgnore]
[WolverineIgnore]
public sealed class MartinothamarColdStartProcessor : global::Mediator.IRequestHandler<MartinothamarColdStartRequest, int>
{
    public ValueTask<int> Handle(MartinothamarColdStartRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(request.Value + 1);
}

public sealed record MassTransitColdStartRequest(int Value);

public sealed record MassTransitColdStartResponse(int Value);

[global::Foundatio.Mediator.FoundatioIgnore]
[WolverineIgnore]
public sealed class MassTransitColdStartResponder : IConsumer<MassTransitColdStartRequest>
{
    public Task Consume(ConsumeContext<MassTransitColdStartRequest> context) =>
        context.RespondAsync(new MassTransitColdStartResponse(context.Message.Value + 1));
}

public sealed record FoundatioColdStartRequest(int Value) : global::Foundatio.Mediator.IRequest<int>;

[WolverineIgnore]
public sealed class FoundatioColdStartHandler
{
    public ValueTask<int> HandleAsync(FoundatioColdStartRequest request, CancellationToken cancellationToken) =>
        ValueTask.FromResult(request.Value + 1);
}

public sealed record WolverineColdStartRequest(int Value);

[global::Foundatio.Mediator.FoundatioIgnore]
public sealed class WolverineColdStartProcessor
{
    public Task<int> HandleAsync(WolverineColdStartRequest request, CancellationToken ct) =>
        Task.FromResult(request.Value + 1);
}
