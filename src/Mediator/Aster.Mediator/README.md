# Aster.Mediator

In-process request/response dispatch, sequential or parallel polymorphic notifications, and ordered pipeline behaviors for .NET with native `Microsoft.Extensions.DependencyInjection` integration and cached, low-allocation runtime dispatch.

## Installation

```bash
dotnet add package Aster.Mediator --prerelease
```

## Quick Start

```csharp
using Aster.Mediator;
using Microsoft.Extensions.DependencyInjection;

public sealed record Ping(string Text) : IRequest<string>;

public sealed class PingHandler : IRequestHandler<Ping, string>
{
    public Task<string> Handle(Ping request, CancellationToken ct) =>
        Task.FromResult($"Pong: {request.Text}");
}

var services = new ServiceCollection();
services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<PingHandler>();
    options.MediatorLifetime = ServiceLifetime.Scoped;
    options.NotificationPublishStrategy = NotificationPublishStrategy.Sequential;
});

await using var provider = services.BuildServiceProvider();
using var scope = provider.CreateScope();
var sender = scope.ServiceProvider.GetRequiredService<ISender>();
var reply = await sender.Send(new Ping("hello"), CancellationToken.None);
```

## Documentation

- See the *Mediator Guide* article in the ASTER documentation (`docs/site/articles/mediator.md`).
- See the *Source Generators Guide* article in the ASTER documentation (`docs/site/articles/source-generators.md`).
