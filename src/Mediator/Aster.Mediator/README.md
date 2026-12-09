# Aster.Mediator

In-process request/response dispatch, sequential or parallel polymorphic notifications, and ordered pipeline behaviors for .NET with native `Microsoft.Extensions.DependencyInjection` integration and cached, low-allocation runtime dispatch.

## Installation

```bash
dotnet add package Aster.Mediator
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

- [Mediator Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/mediator.md)
- [Source Generators Guide](https://github.com/daoquan99/AsterPackages/blob/main/docs/site/articles/source-generators.md)
- [Repository Overview](https://github.com/daoquan99/AsterPackages/blob/main/README.md) · [Benchmarks](https://github.com/daoquan99/AsterPackages/blob/main/docs/benchmarks/README.md) · [Apache-2.0 License](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE)

## Legal

ASTER is provided under the Apache License 2.0.

See the [Disclaimer and Limitation of Liability](https://github.com/daoquan99/AsterPackages#disclaimer-and-limitation-of-liability)
and [LICENSE](https://github.com/daoquan99/AsterPackages/blob/main/LICENSE).
