using Aster.Mediator;
using Mediator.Sample;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
services.AddAsterMediator(options =>
{
    options.RegisterServicesFromAssemblyContaining<CreateOrder>();
    options.AddOpenBehavior(typeof(LoggingBehavior<,>));
});

await using var provider = services.BuildServiceProvider();
using var scope = provider.CreateScope();

var mediator = scope.ServiceProvider.GetRequiredService<IMediator>();
var sender = scope.ServiceProvider.GetRequiredService<ISender>();
var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

using var cts = new CancellationTokenSource();

// 1. Request with response (blueprint §16)
var customerId = Guid.NewGuid();
var orderId = await sender.Send(new CreateOrder(customerId, 125m), cts.Token);
Console.WriteLine($"Created order: {orderId}");

// 2. Request without response (returns Unit)
await mediator.Send(new ConfirmOrder(orderId), cts.Token);
Console.WriteLine($"Confirmed order: {orderId}");

// 3. Notification (in-process fan-out)
await publisher.Publish(new OrderConfirmedNotification(orderId), cts.Token);
