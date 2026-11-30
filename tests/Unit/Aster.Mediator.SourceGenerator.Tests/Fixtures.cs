namespace Aster.Mediator.SourceGenerator.Tests;

/// <summary>C# 10–compatible fixture sources compiled against the real Aster.Mediator assembly.</summary>
internal static class Fixtures
{
    public const string Usings = """
        using System;
        using System.Collections.Generic;
        using System.Threading;
        using System.Threading.Tasks;
        using Aster.Mediator;

        """;

    /// <summary>Global namespace, nested, closed generic, Unit, nullable, tuple, inherited and multi-interface handlers.</summary>
    public const string Comprehensive = Usings + """
        public sealed record GlobalPing(int Value) : IRequest<int>;

        public sealed class GlobalPingHandler : IRequestHandler<GlobalPing, int>
        {
            public Task<int> Handle(GlobalPing request, CancellationToken ct) => Task.FromResult(request.Value);
        }

        namespace Fixture.App
        {
            public sealed record CreateOrder(string Name) : IRequest<Guid>;

            public sealed class CreateOrderHandler : IRequestHandler<CreateOrder, Guid>
            {
                public Task<Guid> Handle(CreateOrder request, CancellationToken ct) => Task.FromResult(Guid.Empty);
            }

            public sealed record Wrapper<T>(T Value) : IRequest<List<T>>;

            internal sealed class IntWrapperHandler : IRequestHandler<Wrapper<int>, List<int>>
            {
                public Task<List<int>> Handle(Wrapper<int> request, CancellationToken ct) => Task.FromResult(new List<int> { request.Value });
            }

            public sealed record Nothing : IRequest;

            public sealed class NothingHandler : IRequestHandler<Nothing>
            {
                public Task<Unit> Handle(Nothing request, CancellationToken ct) => Unit.Task;
            }

            public sealed record OptionalReq : IRequest<string?>;

            public sealed class OptionalHandler : IRequestHandler<OptionalReq, string?>
            {
                public Task<string?> Handle(OptionalReq request, CancellationToken ct) => Task.FromResult<string?>(null);
            }

            public sealed record TupleReq : IRequest<(int Count, string Name)>;

            public sealed class TupleHandler : IRequestHandler<TupleReq, (int Count, string Name)>
            {
                public Task<(int Count, string Name)> Handle(TupleReq request, CancellationToken ct) => Task.FromResult((1, "a"));
            }

            public sealed record OrderCreated(Guid Id) : INotification;

            public sealed record Envelope<T>(T Payload) : INotification;

            public static class Outer
            {
                public sealed class NestedEmailHandler : INotificationHandler<OrderCreated>, INotificationHandler<Envelope<string>>
                {
                    public Task Handle(OrderCreated notification, CancellationToken ct) => Task.CompletedTask;

                    public Task Handle(Envelope<string> notification, CancellationToken ct) => Task.CompletedTask;
                }
            }

            public abstract class AuditBase : INotificationHandler<OrderCreated>
            {
                public abstract Task Handle(OrderCreated notification, CancellationToken ct);
            }

            public sealed class AuditHandler : AuditBase
            {
                public override Task Handle(OrderCreated notification, CancellationToken ct) => Task.CompletedTask;
            }

            public sealed partial class SplitHandler : INotificationHandler<OrderCreated>
            {
                public Task Handle(OrderCreated notification, CancellationToken ct) => Task.CompletedTask;
            }

            public sealed partial class SplitHandler : IDisposable
            {
                public void Dispose()
                {
                }
            }

            public sealed record class RecordHandler(int Id) : INotificationHandler<Envelope<int>>
            {
                public Task Handle(Envelope<int> notification, CancellationToken ct) => Task.CompletedTask;
            }
        }
        """;

    public const string NoHandlers = Usings + """
        namespace Fixture.Empty
        {
            public sealed record Ping : IRequest<int>;

            public sealed class NotAHandler : IDisposable
            {
                public void Dispose()
                {
                }
            }
        }
        """;

    public const string PrivateNested = Usings + """
        namespace Fixture.Hidden
        {
            public sealed record Visible : IRequest<int>;

            public sealed class VisibleHandler : IRequestHandler<Visible, int>
            {
                public Task<int> Handle(Visible request, CancellationToken ct) => Task.FromResult(1);
            }

            public sealed class Host
            {
                private sealed class SecretHandler : INotificationHandler<Ping>
                {
                    public Task Handle(Ping notification, CancellationToken ct) => Task.CompletedTask;
                }
            }

            public sealed record Ping : INotification;
        }
        """;

    public const string ProtectedNested = Usings + """
        namespace Fixture.Hidden
        {
            public sealed record Ping : INotification;

            public class Host
            {
                protected sealed class ProtectedHandler : INotificationHandler<Ping>
                {
                    public Task Handle(Ping notification, CancellationToken ct) => Task.CompletedTask;
                }
            }
        }
        """;

    public const string InaccessibleTypeArgument = Usings + """
        namespace Fixture.Hidden
        {
            public sealed class Host
            {
                private sealed record SecretReq : IRequest<int>;

                internal sealed class Handler : IRequestHandler<SecretReq, int>
                {
                    public Task<int> Handle(SecretReq request, CancellationToken ct) => Task.FromResult(1);
                }
            }
        }
        """;

    public const string InternalNested = Usings + """
        namespace Fixture.Visible
        {
            public sealed record Ping : INotification;

            internal static class Host
            {
                internal sealed class InternalHandler : INotificationHandler<Ping>
                {
                    public Task Handle(Ping notification, CancellationToken ct) => Task.CompletedTask;
                }

                protected internal sealed class ProtectedInternalHandler : INotificationHandler<Ping>
                {
                    public Task Handle(Ping notification, CancellationToken ct) => Task.CompletedTask;
                }
            }
        }
        """;

    public const string Duplicate = Usings + """
        namespace Fixture.Dup
        {
            public sealed record Ping : IRequest<int>;

            public sealed class FirstHandler : IRequestHandler<Ping, int>
            {
                public Task<int> Handle(Ping request, CancellationToken ct) => Task.FromResult(1);
            }

            public sealed class SecondHandler : IRequestHandler<Ping, int>
            {
                public Task<int> Handle(Ping request, CancellationToken ct) => Task.FromResult(2);
            }
        }
        """;

    /// <summary>Same request with different (covariant) responses is not a duplicate, nor are nullability-only differences of other keys.</summary>
    public const string NotDuplicate = Usings + """
        namespace Fixture.Dup
        {
            public sealed record Ping : IRequest<string>;

            public sealed class StringHandler : IRequestHandler<Ping, string>
            {
                public Task<string> Handle(Ping request, CancellationToken ct) => Task.FromResult("s");
            }

            public sealed class ObjectHandler : IRequestHandler<Ping, object>
            {
                public Task<object> Handle(Ping request, CancellationToken ct) => Task.FromResult<object>("o");
            }
        }
        """;

    public const string NullabilityOnlyDuplicate = Usings + """
        namespace Fixture.Dup
        {
            public sealed record Ping : IRequest<string?>;

            public sealed class NullableHandler : IRequestHandler<Ping, string?>
            {
                public Task<string?> Handle(Ping request, CancellationToken ct) => Task.FromResult<string?>(null);
            }

        #nullable disable
            public sealed class ObliviousHandler : IRequestHandler<Ping, string>
            {
                public Task<string> Handle(Ping request, CancellationToken ct) => Task.FromResult("x");
            }
        #nullable restore
        }
        """;

    public const string OpenGeneric = Usings + """
        namespace Fixture.Open
        {
            public sealed record Box<T>(T Value) : IRequest<T>;

            public sealed class BoxHandler<T> : IRequestHandler<Box<T>, T>
            {
                public Task<T> Handle(Box<T> request, CancellationToken ct) => Task.FromResult(request.Value);
            }

            public sealed class IntBoxHandler : IRequestHandler<Box<int>, int>
            {
                public Task<int> Handle(Box<int> request, CancellationToken ct) => Task.FromResult(request.Value);
            }
        }
        """;

    public const string ClosedGenericOnly = Usings + """
        namespace Fixture.Open
        {
            public sealed record Box<T>(T Value) : IRequest<T>;

            public sealed class IntBoxHandler : IRequestHandler<Box<int>, int>
            {
                public Task<int> Handle(Box<int> request, CancellationToken ct) => Task.FromResult(request.Value);
            }
        }
        """;

    public const string NoMediatorUsage = """
        namespace Fixture.Plain
        {
            public sealed class Thing
            {
            }
        }
        """;

    public const string Unrelated = """
        namespace Fixture.Other
        {
            public sealed class Unrelated
            {
                public int Value { get; set; }
            }
        }
        """;

    public const string UnrelatedEdited = """
        namespace Fixture.Other
        {
            public sealed class Unrelated
            {
                public int Value { get; set; }

                public string Name { get; set; } = string.Empty;
            }
        }
        """;

    public const string ExtraHandler = Usings + """
        namespace Fixture.Extra
        {
            public sealed record Extra : IRequest<int>;

            public sealed class ExtraHandler : IRequestHandler<Extra, int>
            {
                public Task<int> Handle(Extra request, CancellationToken ct) => Task.FromResult(3);
            }
        }
        """;
}
