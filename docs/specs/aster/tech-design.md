# ASTER — Tech Design (Pha 0–3)

Nguồn sự thật: `ASTER-Technical-Blueprint-v1.md`. Gap/giả định: [prd.md](prd.md). Mọi chữ ký dưới đây là **hợp đồng đóng băng** cho builder; muốn đổi phải ghi vào ADR và báo Coordinator.

## 1. Repo & build

```
Aster.slnx, global.json (SDK 11.0.100, rollForward latestFeature)
Directory.Build.props / .targets / Directory.Packages.props (CPM), NuGet.config (nuget.org only), .editorconfig
src/Mediator/Aster.Mediator/
src/Mapping/Aster.Mapping/
src/Messaging/Aster.Messaging.Abstractions/
src/Messaging/Aster.Messaging.Transport.Abstractions/
src/Messaging/Aster.Messaging/
src/Messaging/Aster.Messaging.Transport.InMemory/
tests/Unit/Aster.Mediator.Tests/  Aster.Mapping.Tests/  Aster.Messaging.Tests/
tests/Contract/Aster.Messaging.Transport.ContractTests/
tests/Architecture/Aster.Architecture.Tests/
tests/Benchmarks/Aster.Benchmarks/        (BenchmarkDotNet, net10.0)
samples/Mediator.Sample/  samples/Mapping.Sample/   (console, net10.0)
```

- Thư viện: `TargetFrameworks=net8.0;net10.0;net11.0`, `IsPackable=true`, `GenerateDocumentationFile`, `EnablePackageValidation`, `PublicApiAnalyzers` (`PublicAPI.Shipped.txt` rỗng + `PublicAPI.Unshipped.txt`), `Version=0.1.0-preview.1`, `PackageLicenseExpression=Apache-2.0`, README trong package, `IncludeSymbols` + `snupkg`.
- Toàn repo: `Nullable`, `ImplicitUsings`, `LangVersion=12` (blueprint §1: C# 12 cho shared source), `TreatWarningsAsErrors`, `Deterministic`, `AnalysisLevel=latest-recommended`, `EnforceCodeStyleInBuild`.
- Test: xUnit 2.9.3, runner.visualstudio 3.1.5, Microsoft.NET.Test.Sdk 18.12.0; test projects multi-target `net8.0;net10.0;net11.0`.
- Phụ thuộc NuGet được phép (pin 10.0.15 — hỗ trợ net8.0): `Microsoft.Extensions.DependencyInjection.Abstractions` (Mediator, Mapping, Messaging), `Microsoft.Extensions.Hosting.Abstractions`, `Microsoft.Extensions.Logging.Abstractions`, `Microsoft.Extensions.Options` (chỉ Messaging runtime/InMemory). `System.Text.Json` từ BCL. Không thêm phụ thuộc khác. *(Phụ lục mở rộng sau Pha 3: xem [tech-design-p4-p5.md](tech-design-p4-p5.md), [tech-design-p6-p9.md](tech-design-p6-p9.md), [tech-design-p10.md](tech-design-p10.md), và [ADR-039](../../adr/ADR-039-dapper-persistence.md) cho `Dapper`, `Microsoft.Data.SqlClient`, `Npgsql`, và `Dapper.AOT` chỉ ở benchmark.)*
- `InternalsVisibleTo` chỉ khi thật cần, chỉ cho test project tương ứng.

### Sơ đồ phụ thuộc (ADR-015)
```
Aster.Mediator                      -> M.E.DI.Abstractions
Aster.Mapping                       -> M.E.DI.Abstractions
Aster.Messaging.Abstractions        -> (BCL only)
Aster.Messaging.Transport.Abstractions -> Aster.Messaging.Abstractions
Aster.Messaging                     -> Messaging.Abstractions, Transport.Abstractions, M.E.DI/Hosting/Logging/Options abstractions
Aster.Messaging.Transport.InMemory  -> Transport.Abstractions, Messaging.Abstractions, M.E.Logging.Abstractions
```
Cấm: Mediator ↔ Mapping ↔ Messaging tham chiếu chéo; Abstractions/runtime tham chiếu InMemory; mọi package tham chiếu RabbitMQ/EF Core. Architecture tests kiểm tra bằng `Assembly.GetReferencedAssemblies()` và kiểm tra public surface không lộ kiểu RabbitMQ/EF.

## 2. Aster.Mediator (namespace `Aster.Mediator`)

### 2.1 Public API (đúng blueprint §8.2, bổ sung tối thiểu)
```csharp
public readonly struct Unit : IEquatable<Unit> { public static readonly Unit Value; public static Task<Unit> Task { get; } /* Equals, GetHashCode, ==, !=, ToString() => "()" */ }
public interface IRequest<out TResponse> { }
public interface IRequest : IRequest<Unit> { }
public interface IRequestHandler<in TRequest, TResponse> where TRequest : IRequest<TResponse> { Task<TResponse> Handle(TRequest request, CancellationToken ct); }
public interface IRequestHandler<in TRequest> : IRequestHandler<TRequest, Unit> where TRequest : IRequest { }
public interface INotification { }
public interface INotificationHandler<in TNotification> where TNotification : INotification { Task Handle(TNotification notification, CancellationToken ct); }
public interface ISender { Task<TResponse> Send<TResponse>(IRequest<TResponse> request, CancellationToken ct = default); }
public interface IPublisher { Task Publish(INotification notification, CancellationToken ct = default); }
public interface IMediator : ISender, IPublisher { }
public delegate Task<TResponse> RequestHandlerDelegate<TResponse>();
public interface IPipelineBehavior<TRequest, TResponse> where TRequest : IRequest<TResponse> { Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct); }

public enum NotificationPublishStrategy { Sequential = 0, Parallel = 1 }

public sealed class AsterMediatorOptions
{
    public AsterMediatorOptions RegisterServicesFromAssembly(Assembly assembly);
    public AsterMediatorOptions RegisterServicesFromAssemblies(params Assembly[] assemblies);
    public AsterMediatorOptions RegisterServicesFromAssemblyContaining<T>();
    public AsterMediatorOptions AddOpenBehavior(Type openBehaviorType);   // open generic implementing IPipelineBehavior<,>
    public AsterMediatorOptions AddBehavior<TBehavior>() where TBehavior : class; // closed; registered for each IPipelineBehavior<,> it implements
    public ServiceLifetime MediatorLifetime { get; set; } = ServiceLifetime.Scoped;
    public ServiceLifetime HandlerLifetime { get; set; } = ServiceLifetime.Transient;   // handlers + behaviors
    public NotificationPublishStrategy NotificationPublishStrategy { get; set; } = NotificationPublishStrategy.Sequential;
}

namespace Microsoft.Extensions.DependencyInjection;
public static class AsterMediatorServiceCollectionExtensions
{ public static IServiceCollection AddAsterMediator(this IServiceCollection services, Action<AsterMediatorOptions> configure); }
```

### 2.2 Hành vi
| Tình huống | Hành vi |
|---|---|
| `services`/`configure` null | `ArgumentNullException` |
| Không đăng ký assembly nào | Hợp lệ (chỉ đăng ký mediator); gửi request sẽ báo thiếu handler |
| Scan | Chỉ assembly truyền vào; lấy class cụ thể, không abstract, **không** open generic, implement `IRequestHandler<,>` / `INotificationHandler<>`. Assembly trùng → bỏ qua lần 2. Open generic handler → không hỗ trợ v1 (bỏ qua, ghi doc). |
| 2 handler khác nhau cho cùng `IRequestHandler<TReq,TResp>` | `InvalidOperationException` ngay trong `AddAsterMediator`, message nêu tên request + 2 handler |
| Nhiều notification handler | Hợp lệ; thứ tự = thứ tự phát hiện (assembly order, rồi `Type.FullName` ordinal) — tất định |
| `AddOpenBehavior` với type không phải open generic implement `IPipelineBehavior<,>` | `ArgumentException` |
| `AddBehavior<T>` với T không implement `IPipelineBehavior<,>` closed | `ArgumentException` |
| Thứ tự behavior | Theo **thứ tự gọi** `AddOpenBehavior`/`AddBehavior` lẫn nhau; đăng ký trước = ngoài cùng. Mediator tự giữ danh sách có thứ tự (không dựa vào thứ tự `IEnumerable<>` của DI). Open behavior không đóng được với `(TReq,TResp)` do constraint → bỏ qua cho request đó (xác định lúc dựng cache). |
| Behavior đăng ký trùng type | Lần 2 bỏ qua (không chạy 2 lần) |
| `Send(null)` / `Publish(null)` | `ArgumentNullException` |
| Thiếu handler | `InvalidOperationException("No handler registered for request type '<FullName>' ...")` |
| Resolve | Handler & behavior resolve từ `IServiceProvider` của **scope hiện tại** (mediator scoped mặc định) |
| Cache | Singleton `MediatorDispatchCache`: `ConcurrentDictionary<Type, …>` theo **runtime type** của request; wrapper tạo bằng `MakeGenericType`+`Activator` **một lần** mỗi request type; lần `Send` sau không reflection. Có `internal` counter số lần dựng wrapper để test. |
| Exception | Lan truyền nguyên vẹn (không bọc), không nuốt |
| Cancellation | `ct` truyền vào handler, mọi behavior và notification handler; mediator **không** tự check trừ trước khi gọi handler đầu tiên (`ct.ThrowIfCancellationRequested()`) |
| Publish Sequential | Gọi tuần tự theo thứ tự; exception đầu tiên dừng & lan truyền |
| Publish Parallel | Gọi tất cả, `Task.WhenAll`; ≥1 lỗi → `AggregateException` chứa **mọi** lỗi |
| Publish không có handler | Hoàn tất không lỗi |
| `ISender`, `IPublisher`, `IMediator` | Cùng một instance theo lifetime đã chọn |
| `AddAsterMediator` gọi 2 lần | `InvalidOperationException` (tránh đăng ký trùng ngầm) |

## 3. Aster.Mapping (namespace `Aster.Mapping`)

### 3.1 Public API
```csharp
public interface IMapper
{
    TDestination Map<TSource, TDestination>(TSource source);
    TDestination Map<TDestination>(object source);
    TDestination Map<TSource, TDestination>(TSource source, TDestination destination);
}
public interface ITypeConverter<in TSource, out TDestination> { TDestination Convert(TSource source); }

public sealed class MappingConfiguration
{
    public IMappingExpression<TSource, TDestination> CreateMap<TSource, TDestination>();
    public MappingConfiguration AddConverter<TSource, TDestination>(ITypeConverter<TSource, TDestination> converter);
    public MappingConfiguration AddConverter<TSource, TDestination>(Func<TSource, TDestination> convert);
    public IMapper BuildMapper();   // validate + compile; throws MappingConfigurationException; chỉ gọi được 1 lần
}
public interface IMappingExpression<TSource, TDestination>
{
    IMappingExpression<TSource, TDestination> ForMember<TMember>(Expression<Func<TDestination, TMember>> destinationMember, Action<IMemberConfiguration<TSource, TMember>> configure);
    IMappingExpression<TSource, TDestination> Ignore<TMember>(Expression<Func<TDestination, TMember>> destinationMember);
    IMappingExpression<TDestination, TSource> ReverseMap();
}
public interface IMemberConfiguration<TSource, TMember>
{
    void MapFrom<TSourceMember>(Expression<Func<TSource, TSourceMember>> sourceMember);
}
public sealed class MappingConfigurationException : Exception { public IReadOnlyList<string> Errors { get; } /* ctor(IReadOnlyList<string>) */ }
public sealed class MappingException : Exception { /* standard ctors */ }

namespace Microsoft.Extensions.DependencyInjection;
public static class AsterMappingServiceCollectionExtensions
{ public static IServiceCollection AddAsterMapping(this IServiceCollection services, Action<MappingConfiguration> configure); } // builds eagerly, registers IMapper singleton
```

### 3.2 Khớp member
- Destination member: property `public` có setter `public` (hoặc `init`) **hoặc** tham số constructor.
- Constructor: có ctor public không tham số → dùng nó + gán property. Không có → chọn ctor public có **nhiều tham số nhất** mà mọi tham số khớp được (theo tên, không phân biệt hoa thường, với source member hoặc `ForMember`); không có → lỗi cấu hình. Property đã được gán qua ctor không gán lại.
- Source member: property `public` đọc được (getter public), khớp tên **không phân biệt hoa thường**, ordinal. Không flattening ở v1.
- `ForMember(d => d.X, …)`: biểu thức phải là truy cập member trực tiếp của `TDestination` (không lồng) → ngược lại `ArgumentException` ngay khi gọi.
- `MapFrom(expr)`: bất kỳ biểu thức; kiểu kết quả chuyển đổi theo §3.4.
- `Ignore`: member không được gán (giữ giá trị mặc định/ctor, hoặc giá trị sẵn có khi map vào destination có sẵn). Ignore một tham số ctor bắt buộc → lỗi cấu hình.
- `CreateMap` trùng cặp `(TSource,TDestination)` → lỗi cấu hình. `ForMember`/`Ignore` trùng cùng member → lỗi cấu hình.

### 3.3 Validate lúc `BuildMapper()` (gom **mọi** lỗi vào một `MappingConfigurationException`)
- Mọi destination member ghi được phải: khớp convention, có `ForMember`, hoặc `Ignore`. Thiếu → lỗi `"<Src> -> <Dst>: destination member '<Name>' is not mapped"`.
- Mọi cặp kiểu cần chuyển phải có quy tắc ở §3.4 (hoặc converter, hoặc map đã cấu hình); không có → lỗi.
- `ReverseMap()`: chỉ hợp lệ khi map gốc **không** có `MapFrom` nào ngoài truy cập member đơn (`s => s.Name`) — khi đó đảo thành member tương ứng; có `MapFrom` phức tạp → lỗi cấu hình "reverse map is ambiguous". Member `Ignore` ở map gốc không suy diễn gì cho map ngược (map ngược vẫn validate độc lập).

### 3.4 Quy tắc chuyển kiểu (ưu tiên từ trên xuống)
| Nguồn → Đích | Hành vi |
|---|---|
| Có converter `(S,D)` | Dùng converter (kể cả top-level `Map`) |
| `S == D`, không phải collection, không có map `(S,S)` | Gán tham chiếu/giá trị (không deep-copy) |
| Có map cấu hình `(S,D)` | Map lồng (nested) qua delegate đã compile |
| `T` → `T?` | Gán |
| `T?` → `T` | Null → `MappingException` lúc chạy (không âm thầm thành default) |
| Số → số | Chỉ **implicit widening** theo bảng C# (vd. `int→long`, `int→double`, `float→double`); thu hẹp (`long→int`, `double→decimal`, `decimal→double`…) → lỗi cấu hình |
| Enum → enum khác | Theo **tên**; mỗi tên nguồn phải tồn tại ở đích, kiểm tra lúc build → thiếu là lỗi cấu hình. Giá trị nguồn không thuộc tên khai báo (vd. `(E)99`) → `MappingException` lúc chạy. `[Flags]` → lỗi cấu hình (cần converter). |
| Enum → `string` | `ToString()` tên |
| `string` → enum | `Enum.Parse` phân biệt hoa thường, không nhận số; sai → `MappingException` |
| Enum ↔ số, số → string, … | Không mặc định → lỗi cấu hình (cần converter) |
| `IEnumerable<SE>` → `DE[]`, `List<DE>`, `IList<DE>`, `ICollection<DE>`, `IEnumerable<DE>`, `IReadOnlyList<DE>`, `IReadOnlyCollection<DE>` | Tạo collection **mới**, từng phần tử theo bảng này; `string` không coi là collection |
| Collection nguồn null | Đích = `null` |
| Phần tử null trong collection | Phần tử đích = `null` (nếu kiểu phần tử đích nhận null), ngược lại `MappingException` |
| Complex member nguồn null | Đích = `null` |
| Complex `S→D` khác kiểu không có map/converter | Lỗi cấu hình (không tự tạo map ngầm) |

### 3.5 Runtime
- `Map<S,D>(null)` / `Map<D>(null)` / `Map(src, null-destination)` khi kiểu tham chiếu → `ArgumentNullException`.
- `Map<S,D>` dùng kiểu tĩnh `S`; `Map<D>(object)` dùng `source.GetType()` chính xác (không đa hình v1).
- Không có map/converter cho cặp → `MappingException("No mapping configured from '<S>' to '<D>'")`.
- `Map(src, dest)`: map vào instance có sẵn, chỉ gán property ghi được (không gọi ctor); destination là record chỉ có ctor → member ctor-only bỏ qua? **Không** — nếu map có member chỉ gán được qua ctor thì `Map(src,dest)` → `MappingException` lúc chạy.
- Delegate compile bằng expression tree lúc `BuildMapper()`; lookup `Dictionary<(Type,Type),Delegate>` bất biến (FrozenDictionary trên net8+). Mapper thread-safe, bất biến. Map lồng gọi qua delegate trong bảng (hỗ trợ kiểu đệ quy); **không** phát hiện vòng tham chiếu trong dữ liệu ở v1 (ghi doc).
- Không reflection mỗi lần map (đo bằng test: counter compile nội bộ không tăng sau build).

## 4. Messaging (Pha 3)

### 4.1 Aster.Messaging.Abstractions (namespace `Aster.Messaging`)
```csharp
public sealed record MessageEnvelope(string MessageId, string MessageType, int SchemaVersion, string ContentType,
    DateTimeOffset CreatedAtUtc, string? CorrelationId, string? CausationId, string? TraceParent, string? TenantId,
    string? PartitionKey, IReadOnlyDictionary<string, string> Headers, ReadOnlyMemory<byte> Body);

[AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct, Inherited = false)]
public sealed class AsterMessageAttribute : Attribute   // ctor(string name, int version = 1); name: non-empty, ^[a-z0-9]+([.-][a-z0-9]+)*$, ≤256; version ≥ 1 → ArgumentException
{ public string Name { get; } public int Version { get; } }

public sealed record MessageContract(string Name, int Version, Type ClrType);
public interface IMessageContractRegistry
{
    IReadOnlyCollection<MessageContract> Contracts { get; }
    bool TryGetByType(Type clrType, [NotNullWhen(true)] out MessageContract? contract);
    bool TryGetByName(string name, int version, [NotNullWhen(true)] out MessageContract? contract);
}
public interface IMessageSerializer
{
    string ContentType { get; }
    ReadOnlyMemory<byte> Serialize(object message, Type messageType);
    object Deserialize(ReadOnlyMemory<byte> body, Type messageType);
}

public interface IConsumer<TMessage> { Task Consume(ConsumeContext<TMessage> context); }  // G1: không 'in'
public interface IPublishEndpoint { Task Publish<TMessage>(TMessage message, PublishOptions? options = null, CancellationToken cancellationToken = default) where TMessage : notnull; }
public interface ISendEndpoint { Task Send<TMessage>(TMessage message, SendOptions? options = null, CancellationToken cancellationToken = default) where TMessage : notnull; }
public interface ISendEndpointProvider { ValueTask<ISendEndpoint> GetSendEndpoint(EndpointAddress address, CancellationToken cancellationToken = default); }
public interface IMessageBusProvider { IPublishEndpoint GetPublishEndpoint(string transportName); ISendEndpointProvider GetSendEndpointProvider(string transportName); }

public abstract class ConsumeContext { public abstract MessageEnvelope Envelope { get; } public abstract CancellationToken CancellationToken { get; } public abstract IPublishEndpoint PublishEndpoint { get; } public abstract ISendEndpointProvider SendEndpointProvider { get; } }
public abstract class ConsumeContext<TMessage> : ConsumeContext { public abstract TMessage Message { get; } }

public abstract class MessageOptions   // dùng chung cho Publish/Send
{
    public string? MessageId { get; set; } public string? CorrelationId { get; set; } public string? CausationId { get; set; }
    public string? TenantId { get; set; } public string? PartitionKey { get; set; }
    public IDictionary<string, string> Headers { get; } // = new Dictionary<string,string>(StringComparer.Ordinal)
}
public sealed class PublishOptions : MessageOptions { }
public sealed class SendOptions : MessageOptions { }

public sealed record EndpointAddress   // ctor(string name): name theo cùng regex của AsterMessage name nhưng cho phép '_'; ≤ 256
{ public string Name { get; } }

public class MessagingException : Exception { }                         // + standard ctors
public sealed class MessagingConfigurationException : MessagingException { public IReadOnlyList<string> Errors { get; } }
public sealed class UnroutableMessageException : MessagingException { }
public sealed class UnsupportedTransportCapabilityException : MessagingException { }
public sealed class MessageRejectedException : MessagingException { }   // envelope không hợp lệ: permanent → dead-letter
```

### 4.2 Aster.Messaging.Transport.Abstractions (namespace `Aster.Messaging.Transport`)
```csharp
public interface ITransportCapabilities
{
    bool PublisherConfirms { get; } bool DelayedDelivery { get; } bool NativeDeadLettering { get; } bool Ordering { get; }
    bool Partitioning { get; } bool Transactions { get; } bool Durable { get; } bool Prefetch { get; }
    bool ConcurrentConsumers { get; } int? MaxPayloadBytes { get; } int? MaxHeaderCount { get; }
}
public sealed record TransportCapabilities : ITransportCapabilities { /* init-only properties, all default false/null */ }

public sealed record TransportAddress(string TransportName, string Destination, string? RoutingKey = null);
public sealed record EndpointDefinition(string Name, string TransportName, IReadOnlyList<string> MessageTypes,
    int? PrefetchCount, int? ConcurrentMessageLimit, bool? Durable);
public sealed record TransportPublishResult(bool Confirmed, bool Routed, string? Reason = null);

public sealed class TransportMessage
{   // ctor(MessageEnvelope envelope, string transportName, string endpointName, int deliveryCount)
    public MessageEnvelope Envelope { get; } public string TransportName { get; } public string EndpointName { get; } public int DeliveryCount { get; }
}
public delegate Task TransportMessageHandler(TransportMessage message, CancellationToken cancellationToken);
// Hợp đồng ack: handler hoàn tất bình thường → ACK. Ném exception → NACK không requeue ngay: transport đưa vào đường dead-letter (Pha 3 chưa có retry). Không bao giờ hot-loop.

public interface ITransportPublisher
{
    Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default);        // fan-out theo MessageType
    Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default); // tới 1 endpoint
}
public interface IEndpointProvisioner { Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default); } // idempotent
public interface ITransportConsumer : IAsyncDisposable
{   EndpointDefinition Endpoint { get; } Task Start(CancellationToken cancellationToken = default); Task Stop(CancellationToken cancellationToken = default); }

public interface IMessageTransport : IAsyncDisposable
{
    ITransportCapabilities Capabilities { get; }
    ITransportPublisher Publisher { get; }
    IEndpointProvisioner Provisioner { get; }
    Task Start(string transportName, CancellationToken cancellationToken = default);
    Task Stop(CancellationToken cancellationToken = default);
    ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler);
}
```
`ITransportConnection` (blueprint §5.4) hoãn tới Pha 4 — InMemory không có kết nối; không thêm abstraction chưa dùng (ADR-015).

### 4.3 Aster.Messaging runtime (namespace `Aster.Messaging`)
```csharp
public sealed class AsterMessagingBuilder
{
    public AsterMessagingBuilder AddTransport<TTransport>(string name, Action<TTransport>? configure = null) where TTransport : class, IMessageTransport;
    public AsterMessagingBuilder UseDefaultTransport(string name);
    public AsterMessagingBuilder AddConsumer<TConsumer>() where TConsumer : class;          // phải implement ≥1 IConsumer<T>
    public AsterMessagingBuilder ConfigureEndpoint<TConsumer>(Action<EndpointConfigurator> configure) where TConsumer : class;
    public AsterMessagingBuilder AddMessageContract<TMessage>();                            // allow-list tường minh
    public AsterMessagingBuilder UseSerializer(IMessageSerializer serializer);              // mặc định System.Text.Json, "application/json"
    public int MaxMessageBodyBytes { get; set; } = 4 * 1024 * 1024;                       // > 0
}
public sealed class EndpointConfigurator { public string? Name { get; set; } public string? Transport { get; set; } public int? PrefetchCount { get; set; } public int? ConcurrentMessageLimit { get; set; } public bool? Durable { get; set; } }
public interface IMessagingTopology
{   string DefaultTransport { get; } IReadOnlyList<string> Transports { get; } IReadOnlyList<EndpointDefinition> Endpoints { get; }
    IReadOnlyDictionary<string, Type> EndpointConsumers { get; } /* key: "<transport>/<endpoint>" */ }
public sealed class SystemTextJsonMessageSerializer : IMessageSerializer { /* ctor(JsonSerializerOptions? options = null) */ }

namespace Microsoft.Extensions.DependencyInjection;
public static class AsterMessagingServiceCollectionExtensions
{ public static IServiceCollection AddAsterMessaging(this IServiceCollection services, Action<AsterMessagingBuilder> configure); }
```

**Validate tĩnh trong `AddAsterMessaging` (gom lỗi → `MessagingConfigurationException`):** không có transport; tên transport trùng (ordinal, không phân biệt hoa thường) hoặc rỗng; thiếu `UseDefaultTransport` khi có >1 transport (đúng 1 transport → mặc định là nó; blueprint "default transport explicit" → khi >1 bắt buộc tường minh); default/endpoint trỏ transport không tồn tại; consumer trùng; `ConfigureEndpoint<T>` cho consumer chưa `AddConsumer`; consumer không implement `IConsumer<>`; message type của consumer thiếu `[AsterMessage]`; 2 CLR type cùng `(Name,Version)`; 2 endpoint cùng tên trên cùng transport; `PrefetchCount`/`ConcurrentMessageLimit` ≤ 0; `MaxMessageBodyBytes` ≤ 0; gọi `AddAsterMessaging` 2 lần → `InvalidOperationException`.

**Tên endpoint mặc định:** kebab-case của tên class consumer (bỏ hậu tố `Consumer` nếu còn lại không rỗng), vd. `OrderCreatedConsumer` → `order-created`. Topology có thể xem qua `IMessagingTopology` và ghi đè bằng `ConfigureEndpoint`.

**Một consumer = một endpoint**; consumer implement nhiều `IConsumer<T>` → endpoint bind tất cả message type đó.

**Validate khi start (hosted service `IHostedService`, lifetime singleton):** tạo transport bằng `ActivatorUtilities.CreateInstance<TTransport>`, gọi `configure`, kiểm tra capability: endpoint đặt `Durable=true` mà `!Capabilities.Durable`, `PrefetchCount` mà `!Prefetch`, `ConcurrentMessageLimit>1` mà `!ConcurrentConsumers` → `UnsupportedTransportCapabilityException` (không start phần nào; transport đã start thì stop). Sau đó `Start(name)` → `Provision` mọi endpoint → `CreateConsumer` + `Start`. Stop: dừng consumer (chờ in-flight, token hủy truyền vào handler) rồi dừng transport. Transport tạo một lần, singleton, dispose cùng container.

**Publish/Send:** `IPublishEndpoint` & `ISendEndpointProvider` (singleton) = transport mặc định; `IMessageBusProvider.GetX(name)` transport không tồn tại → `ArgumentException`. Gọi khi bus chưa start → `InvalidOperationException`. Message type thiếu `[AsterMessage]` → `ArgumentException` (ghi rõ). Envelope: `MessageId` = options hoặc Guid v7/v4 `"N"`; `CreatedAtUtc` từ `TimeProvider`; `TraceParent` = `Activity.Current?.Id` khi `IdFormat == W3C`; headers copy (bản sao, không giữ tham chiếu tới dictionary của caller). Body vượt `MaxMessageBodyBytes` → `ArgumentException` trước khi gửi. Header key/value null → `ArgumentException`. `Send` → `Routed == false` → `UnroutableMessageException`. `Publish` không ai subscribe → hoàn tất bình thường (sự kiện; ghi doc). `Confirmed == false` → `MessagingException`.

**Consume pipeline (mỗi message):** kiểm tra `Body.Length ≤ MaxMessageBodyBytes`, `ContentType == serializer.ContentType` (ordinal, ignore-case), `(MessageType, SchemaVersion)` có trong registry **và** thuộc tập message type của endpoint → sai: `MessageRejectedException` (transport dead-letter). Tạo `AsyncServiceScope` mới mỗi message; resolve consumer (đăng ký scoped) từ scope; deserialize sang CLR type của contract (không bao giờ dùng tên kiểu từ wire); tạo `ConsumeContext<T>` có `PublishEndpoint`/`SendEndpointProvider` tự gắn `CorrelationId` (kế thừa) và `CausationId = Envelope.MessageId` nếu caller không đặt. Exception của consumer lan ra transport (ack contract). Không log payload.

**Registry:** từ consumer message types + `AddMessageContract<T>()`; publish chỉ cần `[AsterMessage]`, nhưng **deserialize chỉ với contract trong registry** (allow-list, blueprint §11).

### 4.4 Aster.Messaging.Transport.InMemory (namespace `Aster.Messaging.Transport.InMemory`)
```csharp
public sealed class InMemoryTransport : IMessageTransport
{   // ctor(ILogger<InMemoryTransport>? logger = null) — có thể tạo qua ActivatorUtilities
    public int QueueCapacity { get; set; } = 10_000;   // bounded; đầy → Send/Publish chờ (backpressure) với cancellation
    public IReadOnlyList<DeadLetteredMessage> GetDeadLetters(string endpointName);
}
public sealed record DeadLetteredMessage(TransportMessage Message, string Reason, string? ExceptionType);
```
- Capabilities: `PublisherConfirms=true` (enqueue xong = confirm), `NativeDeadLettering=true`, `ConcurrentConsumers=true`, `Ordering=true` (khi `ConcurrentMessageLimit` ≤ 1), còn lại `false` (**không durable** — ghi rõ trong XML doc/README).
- Mỗi endpoint = một `Channel<TransportMessage>` bounded; bindings `MessageType → endpoints` (ordinal). `Publish` copy tới mọi endpoint bind; `Send(dest)` tới endpoint tên `dest`, không có → `Routed=false`.
- Body copy sang mảng sở hữu khi enqueue (không giữ buffer của caller).
- Consumer: `ConcurrentMessageLimit ?? 1` worker; handler lỗi → dead-letter với `Reason`/`ExceptionType` (không lưu message exception text chứa payload? → chỉ lưu type + message của exception; không log payload). `DeliveryCount` = 1 ở Pha 3.
- Gọi trước `Start` → `InvalidOperationException`. `Stop` idempotent; dispose an toàn khi gọi nhiều lần.

### 4.5 Transport contract suite
`tests/Contract/Aster.Messaging.Transport.ContractTests`: lớp abstract `TransportContractTests` (xUnit) với factory `CreateTransport()`; `InMemoryTransportContractTests : TransportContractTests`. Bao phủ: publish/consume, headers + metadata envelope giữ nguyên, routing (publish fan-out chỉ tới endpoint bind; send chỉ 1 endpoint), ack (thành công không giao lại; lỗi → dead-letter, không hot-loop), cancellation (Stop huỷ token in-flight), lifecycle (provision idempotent; start/stop/dispose lặp an toàn; dùng trước start → lỗi), unroutable send, concurrency limit được tôn trọng. Chạy qua cả API runtime (`AddAsterMessaging` + host) trong `Aster.Messaging.Tests`.

## 5. Architecture tests
`tests/Architecture/Aster.Architecture.Tests` (tham chiếu mọi project src): kiểm tra bảng §1 bằng `GetReferencedAssemblies()`; không assembly nào tham chiếu `RabbitMQ.*`/`Microsoft.EntityFrameworkCore*`; public types (`GetExportedTypes`) không lộ kiểu namespace `RabbitMQ`/`Microsoft.EntityFrameworkCore`; Mediator/Mapping không tham chiếu `Aster.Messaging*`.

## 6. Benchmarks
`tests/Benchmarks/Aster.Benchmarks` (`[MemoryDiagnoser]`): Mediator `Send` (không behavior / 2 behavior), `Publish` 2 handler; Mapping DTO phẳng 10 property, DTO lồng + list 10 phần tử. Chạy được bằng `dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks -- --filter * --job short`. Không đưa con số vào README trừ khi kèm môi trường.

## 7. Bảo mật (áp cho lib)
Không log payload; không đọc env/config ngầm; deserialize chỉ theo allow-list; giới hạn kích thước body; không `TypeNameHandling`/polymorphic JSON; `TenantId` chỉ là metadata (XML doc ghi rõ "not authorization"); exception message không chứa nội dung payload.

---

## 8. [revise] Kết quả phản biện Plan vòng 1 — **ghi đè các mục tương ứng ở trên**

Nguồn: `security-code-reviewer` (S-B1..B10, S-N1..14) và `qa-verifier` (Q-B1..B4, Q-P1a..i). Mọi BLOCKER/P1 được **chấp nhận**; không còn tranh chấp nên không cần vòng 2 → `[ruling]` của Coordinator (Decision Log trong tasks.md).

### 8.1 Mediator
- **Cache key = `(requestRuntimeType, typeof(TResponse))`** (S-B1). Request implement `IRequest<X>` nhưng gọi `Send<Y>` với `X != Y` → `InvalidOperationException` rõ ràng. Value của cache là `Lazy<T>` (`ExecutionAndPublication`) để wrapper dựng **đúng 1 lần** kể cả khi chạy song song; counter `WrapperBuildCount` là field **instance** (không static) của cache (Q-B1, Q-P1h). Test chỉ chứng minh cache-hit; benchmark báo allocation.
- **`MediatorLifetime = Singleton` → `ArgumentException`** trong `AddAsterMediator` (S-B2). Cho phép `Scoped`, `Transient`.
- **Thứ tự notification handler** (Q-B3): assembly theo thứ tự **đăng ký lần đầu** (trùng bị bỏ, giữ vị trí cũ); trong một assembly sắp theo `Type.FullName` ordinal. Mediator tự giữ danh sách (không dựa vào DI).
- Sequential: handler sau handler lỗi **không** được gọi. Parallel: handler ném **đồng bộ** vẫn không ngăn handler khác chạy (bọc từng lời gọi); `AggregateException` chứa mọi lỗi.
- Token đã huỷ trước khi gọi → `OperationCanceledException` trước mọi behavior/handler.
- Handler đăng ký thủ công ngoài `AddAsterMediator` không được dùng (mediator tra theo bảng đã scan) — ghi XML doc.

### 8.2 Mapping
- **Số (S-B5):** chỉ chuyển **không mất dữ liệu**. Tập cho phép tường minh (ngoài identity): `sbyte→short,int,long,float,double,decimal`; `byte→short,ushort,int,uint,long,ulong,float,double,decimal`; `short→int,long,float,double,decimal`; `ushort→int,uint,long,ulong,float,double,decimal`; `int→long,double,decimal`; `uint→long,ulong,double,decimal`; `long→decimal`; `ulong→decimal`; `char→ushort,int,uint,long,ulong,float,double,decimal`; `float→double`. Mọi cặp số khác (kể cả `int→float`, `long→double`, `nint/nuint`) → lỗi cấu hình.
- **string→enum (S-B4):** bảng `FrozenDictionary<string,TEnum>` từ `Enum.GetNames`, so khớp **chính xác, ordinal**; không trim, không dấu phẩy, không số. Sai → `MappingException` với message **không chứa giá trị đầu vào**, không inner exception. Enum→enum theo tên dùng cùng cơ chế. Giá trị enum không khai báo → `MappingException` (không chứa giá trị).
- **Độ sâu (S-B3):** `MappingConfiguration.MaxDepth { get; set; } = 64` (≥1, sai → `ArgumentOutOfRangeException`). Mỗi map lồng / phần tử collection phức tăng depth; vượt → `MappingException("Maximum mapping depth (64) exceeded ...")`. Đồ thị có vòng → `MappingException`, không StackOverflow.
- **`Map(src, dest)` (Q-B2), thứ tự kiểm tra:** `src`/`dest` null → `ArgumentNullException`; không có map → `MappingException("No mapping configured ...")`; map có member chỉ gán được qua ctor (không `Ignore`) → `MappingException` lúc chạy ở overload này (overload `Map(src)` vẫn hợp lệ).
- **Khớp tên:** ưu tiên trùng chính xác; nếu không có và >1 source member khớp không phân biệt hoa thường → lỗi cấu hình "ambiguous". `Ignore` một member `required` hoặc tham số ctor bắt buộc → lỗi cấu hình.
- Collection nguồn chỉ duyệt **một lần**.

### 8.3 Messaging — thay đổi hợp đồng
- **Định danh contract có version (S-B6):** thêm `public readonly record struct MessageContractId(string Name, int Version)` (Abstractions; `ToString()` = `"name/v{n}"`). `MessageContract(MessageContractId Id, Type ClrType)`. `EndpointDefinition.MessageTypes` → **`IReadOnlyList<MessageContractId>`**. Binding InMemory và kiểm tra consume theo `(Name,Version)`. `Provision` cùng tên + cùng tập id → no-op; cùng tên khác tập → `InvalidOperationException`. Không dựa vào equality mặc định của record có list.
- **Hợp đồng ack (S-B7, S-B10):** `TransportMessageHandler` hoàn tất → ACK. `OperationCanceledException` khi token dừng của transport đã huỷ → **abandon** (transport bền vững requeue; InMemory **bỏ** message, ghi rõ trong doc là mất — không vào DLQ). Mọi exception khác → dead-letter (Pha 3 chưa retry), không bao giờ requeue ngay.
- `DeadLetteredMessage(TransportMessage Message, string Reason, string? ExceptionType)`: `Reason` là mã cố định `"rejected"` (MessageRejectedException) hoặc `"consumer-faulted"`; `ExceptionType = exception.GetType().FullName`. **Không** lưu `exception.Message`.
- **Deserialize:** kết quả `null` hoặc exception → `MessageRejectedException` message cố định, không inner exception, không chứa JSON.
- **Vòng đời (S-B9, Q-P1b):** transport & bus: `Created → Started → Stopping → Stopped → Disposed`, một chiều, **không restart**. `Start` lần 2 → `InvalidOperationException`. `Publish/Send` khi không ở `Started` → `InvalidOperationException`. `Stop` idempotent; `DisposeAsync` gọi `Stop` nếu cần, idempotent.
- **Stop (Q-B4, S-B8), oracle chốt:** (1) chuyển `Stopping`, từ chối publish mới; (2) `Writer.TryComplete()` mọi channel (writer đang chờ chỗ trống được giải phóng → `InvalidOperationException`, hết deadlock); (3) chờ handler in-flight hoàn tất; message còn trong queue chưa bắt đầu bị bỏ (InMemory không durable); (4) nếu `ct` của `Stop` bị huỷ → huỷ token in-flight và ngừng chờ (abandon). Capability fail lúc start → stop transport đã start đúng một lần, không consumer nào start.
- `ConsumeContext.PublishEndpoint`/`SendEndpointProvider`: khi caller truyền `default` token → dùng token consume.
- **Capability `Ordering`** của InMemory = `false` (FIFO chỉ khi limit = 1; ghi doc + test) (Q-P1a, S-N12).
- **>1 transport:** endpoint không có `Transport` tường minh → lỗi cấu hình (blueprint §5.3 "explicitly bound") (S-N13). Đúng 1 transport → mặc định.
- Transport do một holder singleton của runtime sở hữu và dispose (S-N5). `InMemoryTransport.QueueCapacity` set sau `Start` → `InvalidOperationException`.
- **Publish identity:** theo `message.GetType()`; phải có `[AsterMessage]`; nếu registry đã có cùng `(Name,Version)` với `ClrType` khác → `ArgumentException` (S-N6).
- **Serializer mặc định:** `JsonSerializerDefaults.Web` (camelCase), options `MakeReadOnly()`. Content type: parse media type; chấp nhận `application/json` có/không `charset=utf-8` (ignore-case) (S-N1, S-N7).
- **Giới hạn envelope (S-N2)** áp cả lúc publish (`ArgumentException`) và lúc nhận (`rejected`): `MessageId` 1..128, `MessageType` 1..256, `CorrelationId/CausationId/TenantId` ≤128, `TraceParent`/`PartitionKey` ≤256, header ≤64 cặp, key 1..128, value ≤4096, không có ký tự điều khiển (CR/LF) trong các trường này.
- `MaxMessageBodyBytes` > `Capabilities.MaxPayloadBytes` (nếu có) → fail lúc start (S-N3).
- InMemory `GetDeadLetters(name)` trả **snapshot**; `DeadLetterCapacity = 1000` (bỏ cũ nhất); endpoint không tồn tại → danh sách rỗng (S-N4).
- **Tên endpoint mặc định (Q-P1):** bỏ hậu tố `Consumer` (nếu còn lại không rỗng), tách từ tại ranh giới thường→HOA, số→HOA, và trong cụm HOA trước cặp HOA+thường; số dính vào từ trước; lower-case, nối bằng `-`. `HTTPRequestV2Consumer` → `http-request-v2`; `OrderCreatedConsumer` → `order-created`; `Consumer` → `consumer`.
- README + `Description` package ghi **net8.0 compatibility-only**, InMemory **không durable**, **không exactly-once**, `TenantId` **không phải authorization**.

### 8.4 Quy tắc test (Q-B4, Q-P1i), bắt buộc
- Không dùng `Thread.Sleep`/`Task.Delay` làm oracle. Chờ bằng `TaskCompletionSource(RunContinuationsAsynchronously)` + `WaitAsync(TimeSpan.FromSeconds(10))` (lưới an toàn).
- Khẳng định phủ định ("không giao lại", "không hot-loop", dead-letter đã ghi) dùng **sentinel**: endpoint limit = 1, gửi sentinel sau message cần kiểm; sentinel xử lý xong → assert counter.
- Concurrency: chờ tín hiệu `inFlight == N` rồi mới thả; assert `maxObserved == N`.
- Mỗi test tạo transport/host riêng, dispose qua `IAsyncLifetime`/`await using`. Dùng `FakeTimeProvider` (`Microsoft.Extensions.TimeProvider.Testing`, đã có trong CPM) cho thời gian. Test chạm `Activity` toàn cục đặt trong `[Collection("Activity")]` với `DisableParallelization = true`.
- `#if NET9_0_OR_GREATER` test MessageId v7; mọi TFM test 32 ký tự hex "N".
- Danh mục test tối thiểu: [test-plan.md](test-plan.md).
