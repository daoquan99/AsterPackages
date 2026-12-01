using Mediator;
using Microsoft.Extensions.DependencyInjection;

// tech-design-p6-p9 §R1.12: isolate Mediator 3.0.2 generated types in a dedicated namespace and match Transient lifetime.
[assembly: MediatorOptions(
    Namespace = "Comparison.MartinothamarMediator.Generated",
    ServiceLifetime = ServiceLifetime.Transient)]
