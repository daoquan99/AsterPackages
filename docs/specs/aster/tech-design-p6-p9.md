# ASTER — Tech Design Pha 6–9 (+ hiệu năng, source generator)

Bổ sung cho [tech-design.md](tech-design.md) (§8 vẫn ghi đè) và [tech-design-p4-p5.md](tech-design-p4-p5.md) (§6 vẫn ghi đè). PRD/gap: [prd-p6-p9.md](prd-p6-p9.md). Mọi chữ ký dưới đây là **hợp đồng đóng băng**; đổi phải qua ADR + Coordinator. Mọi bổ sung API là **additive** vào `PublicAPI.Unshipped.txt` (chưa có API Shipped trước Pha 9). Quy ước: namespace ghi đầu khối; `/* … */` = ràng buộc/hành vi.

---

## 0. Package, phụ thuộc, CPM, build

### 0.1 Package mới

| Package (`src/…`) | TFM | ProjectReference | NuGet (runtime) |
|---|---|---|---|
| `Messaging/Aster.Messaging.Transport.Kafka` | net8;net10;net11 | Messaging.Abstractions, Transport.Abstractions | `Confluent.Kafka` 2.16.0, M.E.Logging.Abstractions |
| `Messaging/Aster.Messaging.OpenTelemetry` | net8;net10;net11 | Aster.Messaging | `OpenTelemetry.Api` 1.20.1 (→ `System.Diagnostics.DiagnosticSource` 10.0.0 bắc cầu) |
| `Messaging/Aster.Messaging.HealthChecks` | net8;net10;net11 | Aster.Messaging, Transport.Abstractions, Persistence.Abstractions | `Microsoft.Extensions.Diagnostics.HealthChecks` (= `$(AsterMicrosoftExtensionsVersion)`: 10.0.15 / net11 11.0.0) |
| `Mediator/Aster.Mediator.SourceGenerator` | **netstandard2.0** | — | `Microsoft.CodeAnalysis.CSharp` 4.14.0 (`PrivateAssets=all`), `Microsoft.CodeAnalysis.Analyzers` 3.11.0 (`PrivateAssets=all`) |
| `Mapping/Aster.Mapping.SourceGenerator` | **netstandard2.0** | — | như trên |

Không package core nào nhận phụ thuộc mới: `Aster.Messaging`, `Aster.Messaging.Abstractions`, `Transport.Abstractions`, `Persistence.*`, `Aster.Mediator`, `Aster.Mapping` **chỉ** thêm code dùng BCL (`System.Diagnostics.ActivitySource`/`Meter` có sẵn net8+).

Generator package: `IsRoslynComponent=true`, `EnforceExtendedAnalyzerRules=true`, `IncludeBuildOutput=false`, DLL pack vào `analyzers/dotnet/cs`, `DevelopmentDependency=true`, `SuppressDependenciesWhenPacking=true`, `EnablePackageValidation=false` (không có `lib/`), **không** PublicApiAnalyzers (không có API public; mọi type `internal`), `LangVersion=12` + polyfill `IsExternalInit` internal. Generator không tham chiếu `Aster.Mediator`/`Aster.Mapping` (nhận diện bằng metadata name).

### 0.2 Project test/benchmark mới

| Project | TFM | Ghi chú |
|---|---|---|
| `tests/Integration/Kafka/Aster.Messaging.Transport.Kafka.IntegrationTests` | net8;net10;net11 | `Testcontainers.Kafka` 4.17.0, image `confluentinc/cp-kafka:7.9.0` (KRaft) |
| `tests/Unit/Aster.Mediator.SourceGenerator.Tests` | net10.0 | `Microsoft.CodeAnalysis.CSharp` 4.14.0; snapshot = file `.verified.cs` so sánh chuỗi (không thêm Verify) |
| `tests/Unit/Aster.Mapping.SourceGenerator.Tests` | net10.0 | như trên |
| `tests/Parity/Aster.Generators.ParityTests` | net8;net10;net11 | tham chiếu 2 generator như `OutputItemType="Analyzer" ReferenceOutputAssembly="false"`; chạy cùng fixture qua runtime và generated |
| `tests/Unit/Aster.Messaging.OpenTelemetry.Tests` | net8;net10;net11 | `OpenTelemetry` 1.20.1 (SDK, in-memory exporter tự viết bằng `BaseExporter`) — chỉ test |
| `tests/Benchmarks/Aster.Benchmarks.Comparison` | net10.0 | `MediatR` 12.5.0, `AutoMapper` 14.0.0, `Mediator.SourceGenerator` + `Mediator.Abstractions` 3.0.2, `Riok.Mapperly` 4.3.1, BDN 0.15.8; `IsPackable=false`. Tách khỏi `Aster.Benchmarks` để cô lập 3 source generator bên thứ ba và mọi `NuGetAuditSuppress` |

### 0.3 `Directory.Packages.props` (Coordinator sở hữu)
```xml
<PackageVersion Include="Confluent.Kafka" Version="2.16.0" />
<PackageVersion Include="Testcontainers.Kafka" Version="4.17.0" />
<PackageVersion Include="OpenTelemetry.Api" Version="1.20.1" />
<PackageVersion Include="OpenTelemetry" Version="1.20.1" />                  <!-- test only -->
<PackageVersion Include="Microsoft.Extensions.Diagnostics.HealthChecks" Version="$(AsterMicrosoftExtensionsVersion)" />
<PackageVersion Include="Microsoft.CodeAnalysis.CSharp" Version="4.14.0" />
<PackageVersion Include="Microsoft.CodeAnalysis.Analyzers" Version="3.11.0" />
<PackageVersion Include="MediatR" Version="12.5.0" />                       <!-- Comparison only -->
<PackageVersion Include="AutoMapper" Version="14.0.0" />                    <!-- Comparison only -->
<PackageVersion Include="Mediator.SourceGenerator" Version="3.0.2" />       <!-- Comparison only -->
<PackageVersion Include="Mediator.Abstractions" Version="3.0.2" />          <!-- Comparison only -->
<PackageVersion Include="Riok.Mapperly" Version="4.3.1" />                  <!-- Comparison only -->
```
- `AsterMicrosoftExtensionsVersion` không có nhánh `netstandard2.0` — generator không dùng M.E.*. Nếu restore một gói dùng biến này với TFM netstandard2.0 ⇒ lỗi guard (cố ý).
- NuGetAudit giữ bật. Nếu advisory chạm package Comparison ⇒ `NuGetAuditSuppress Include="<advisory URL>"` **trong csproj Comparison**, kèm comment lý do; cấm suppress ở mức repo. Nếu chạm package runtime ⇒ dừng, báo Coordinator (điểm dừng cứng).
- Tool (không phải package): `.config/dotnet-tools.json` — `microsoft.sbom.dotnettool`, `docfx` pin bản stable mới nhất tại thời điểm thi công (A10); Coordinator ghi version vào CHANGELOG.

### 0.4 `Directory.Build.targets` — guard TFM (thay đổi bắt buộc)
```xml
<Target Name="AsterGuardSupportedTargetFramework" BeforeTargets="CollectPackageReferences;Restore;Build"
        Condition="'$(TargetFramework)' != '' and '$(TargetFramework)' != 'net8.0' and '$(TargetFramework)' != 'net10.0' and '$(TargetFramework)' != 'net11.0'
                   and !('$(TargetFramework)' == 'netstandard2.0' and '$(IsRoslynComponent)' == 'true')">
  <Error Text="ASTER: TargetFramework '$(TargetFramework)' is not covered … (ADR-016). netstandard2.0 is allowed only for Roslyn components (IsRoslynComponent=true, ADR-022)." />
</Target>
```
- Generator csproj **không** dùng `$(AsterLibraryTargetFrameworks)`; khai báo `<TargetFramework>netstandard2.0</TargetFramework>` + `<IsRoslynComponent>true</IsRoslynComponent>`.
- Architecture test mới: chỉ project có `IsRoslynComponent=true` được TFM `netstandard2.0`; mọi project packable khác đúng `net8.0;net10.0;net11.0`.

### 0.5 Architecture tests — allow-list (`ProjectDependencyTests.Allowed` + `AdapterTransitivePrefixes`)
```text
Aster.Messaging.Transport.Kafka   P: Messaging.Abstractions, Transport.Abstractions
                                  N: Confluent.Kafka, Microsoft.Extensions.Logging.Abstractions, PublicApiAnalyzers
                                  transitive prefixes: "Confluent.Kafka", "librdkafka.redist"
Aster.Messaging.OpenTelemetry     P: Aster.Messaging (+closure)   N: OpenTelemetry.Api, PublicApiAnalyzers
                                  transitive prefixes: "OpenTelemetry.Api", "System.Diagnostics.DiagnosticSource"
Aster.Messaging.HealthChecks      P: Aster.Messaging, Transport.Abstractions, Persistence.Abstractions
                                  N: Microsoft.Extensions.Diagnostics.HealthChecks, PublicApiAnalyzers
                                  transitive prefixes: "Microsoft.Extensions.Diagnostics.HealthChecks"
Aster.Mediator.SourceGenerator    P: —  N: Microsoft.CodeAnalysis.CSharp, Microsoft.CodeAnalysis.Analyzers (PrivateAssets=all bắt buộc)
Aster.Mapping.SourceGenerator     P: —  N: như trên
```
Thêm luật:
1. Không project `src/**` nào (ngoài Kafka adapter) tham chiếu `Confluent.*`/`librdkafka*`; ngoài OTel package không ai tham chiếu `OpenTelemetry*`; ngoài HealthChecks package không ai tham chiếu `Microsoft.Extensions.Diagnostics.HealthChecks*`.
2. `MediatR`, `AutoMapper`, `Mediator.*`, `Riok.Mapperly` chỉ xuất hiện trong `tests/Benchmarks/Aster.Benchmarks.Comparison` (quét mọi csproj + `project.assets.json`).
3. Public surface (`GetExportedTypes`) của Kafka adapter không lộ kiểu `Confluent.*`; của OTel package chỉ được lộ `OpenTelemetry.Trace.TracerProviderBuilder`/`OpenTelemetry.Metrics.MeterProviderBuilder` trong tham số extension method; của HealthChecks package chỉ lộ `IHealthChecksBuilder`.
4. `Aster.Mediator`/`Aster.Mapping` không tham chiếu `Microsoft.CodeAnalysis*`; generator nupkg không có `lib/`.

---

## 1. Bổ sung xuyên suốt (additive) vào package hiện có

### 1.1 `Aster.Messaging.Abstractions` (namespace `Aster.Messaging`)
```csharp
public enum ErrorDisposition { Transient = 0, Permanent = 1 }
public interface IErrorClassifier { ErrorDisposition Classify(Exception exception); }

public interface IRetryPolicy
{   /// failedAttempt: 1-based số thứ tự lần thử vừa lỗi. null ⇒ dừng retry tức thì.
    TimeSpan? GetRetryDelay(int failedAttempt, Exception exception); }
public interface IRedeliveryPolicy
{   /// Tập delay hữu hạn, phân biệt, tăng dần (transport khai báo topology theo tập này).
    IReadOnlyList<TimeSpan> Intervals { get; }
    /// redeliveryCount: số lần redelivery trễ đã thực hiện (0 ở lần giao đầu). Trả giá trị ∈ Intervals hoặc null (⇒ dead-letter).
    TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception); }

public sealed class RetryPolicyOptions
{   public int MaxAttempts { get; set; } = 1;                      // tổng số lần thử (gồm lần đầu), 1..10
    public TimeSpan InitialDelay { get; set; } = TimeSpan.FromMilliseconds(100);  // 0..30s
    public TimeSpan MaxDelay { get; set; } = TimeSpan.FromSeconds(1);             // ≥ InitialDelay, ≤ 30s
    public double BackoffFactor { get; set; } = 2.0;                // 1..10
    public double JitterFactor { get; set; } = 0.2;                 // 0..1
    public TimeSpan? AttemptTimeout { get; set; } }                 // null | 100ms..10min
public sealed class RedeliveryPolicyOptions
{   public IList<TimeSpan> Intervals { get; } = new List<TimeSpan>(); }  // rỗng = tắt; mỗi phần tử 1s..24h, số ms nguyên, ≤10 phần tử, tăng dần ngặt
public sealed class DeadLetterOptions
{   public bool RecordExceptionType { get; set; } = true; }        // false ⇒ header/record chỉ có reason; KHÔNG bao giờ ghi exception.Message/stack

public enum DeadLetterReason { Rejected = 0, PermanentFailure = 1, RetriesExhausted = 2, RedeliveryFailed = 3 }
public sealed record DeadLetterContext(string TransportName, string EndpointName, string MessageId, MessageContractId Contract,
    DeadLetterReason Reason, string? ExceptionType, int Attempts, int RedeliveryCount);
public interface IDeadLetterObserver { Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken); }  // lỗi của observer bị log & nuốt

public readonly record struct DeliveryInfo(int DeliveryCount, int RedeliveryCount, int Attempt);
public abstract class ConsumeContext
{   /* … hiện có … */
    public virtual DeliveryInfo Delivery => new(1, 0, 1);
    public virtual Task Respond<TResponse>(TResponse response, CancellationToken cancellationToken = default) where TResponse : notnull
        => throw new NotSupportedException("This consume context does not support responses."); }

public static class AsterHeaders   // header dành riêng mà transport phải chuyển tiếp nguyên văn
{   public const string ReplyTo = "aster-reply-to";
    public const string InReplyTo = "aster-in-reply-to";
    public const string RedeliveryCount = "aster-redelivery-count";   // transport sở hữu; KHÔNG xuất hiện trong Envelope.Headers phía nhận
    public const string DeadLetterReason = "aster-dead-letter-reason";
    public const string ExceptionType = "aster-exception-type";
    public const string OriginalEndpoint = "aster-original-endpoint"; }

public sealed class RequestOptions : MessageOptions { public TimeSpan? Timeout { get; set; } }   // null ⇒ RequestClientOptions.DefaultTimeout
public interface IRequestClient<TRequest, TResponse> where TRequest : notnull where TResponse : notnull
{   Task<TResponse> GetResponse(TRequest request, RequestOptions? options = null, CancellationToken cancellationToken = default); }
public sealed class RequestTimeoutException : MessagingException { /* standard ctors; message không chứa payload */ }
```
- `Envelope.Headers` phía gửi do user cấp vẫn cấm mọi `aster-*` (Pha 4). Runtime tự đặt `aster-reply-to`/`aster-in-reply-to` qua đường nội bộ. Transport khi nhận: giữ `ReplyTo`/`InReplyTo` trong `Envelope.Headers`; đọc `RedeliveryCount` vào `TransportMessage.RedeliveryCount` và **không** đưa vào headers; `aster-*` khác vẫn bị bỏ (Pha 4 §6.3).

### 1.2 `Aster.Messaging.Transport.Abstractions` (namespace `Aster.Messaging.Transport`)
```csharp
public interface ITransportCapabilities
{   /* … hiện có … */
    bool DelayedRedelivery { get; }      // hỗ trợ ITransportRedeliveryScheduler
    bool TemporaryEndpoints { get; }     // hỗ trợ EndpointDefinition.Temporary (request/reply)
    string? MessagingSystem { get; } }   // giá trị semconv: "rabbitmq" | "kafka" | "aster_inmemory"
public sealed record TransportCapabilities : ITransportCapabilities { /* + init: DelayedRedelivery, TemporaryEndpoints, MessagingSystem */ }

public sealed record EndpointDefinition(/* positional hiện có */)
{   public IReadOnlyList<TimeSpan> RedeliveryIntervals { get; init; } = [];
    public bool Temporary { get; init; } }                // non-durable, exclusive, không DLQ, xoá khi transport dừng

public sealed class TransportMessage
{   /* ctor hiện có giữ nguyên ⇒ RedeliveryCount = 0 */
    public TransportMessage(MessageEnvelope envelope, string transportName, string endpointName, int deliveryCount, int redeliveryCount);
    public int RedeliveryCount { get; } }                 // 0..1000; header không hợp lệ ⇒ transport coi message là rejected

public interface ITransportRedeliveryScheduler            // transport có DelayedRedelivery=true phải implement trên IMessageTransport
{   /// Đặt bản sao bền vững (theo khả năng transport) để giao lại endpoint sau 'delay' với RedeliveryCount='redeliveryCount'.
    /// Hoàn tất bình thường ⇒ bản sao đã được broker xác nhận; runtime sẽ return ⇒ transport ACK bản gốc.
    Task ScheduleRedelivery(TransportMessage message, TimeSpan delay, int redeliveryCount, CancellationToken cancellationToken = default); }

public enum TransportHealthStatus { Healthy = 0, Degraded = 1, Unhealthy = 2 }
public readonly record struct TransportHealth(TransportHealthStatus Status, string Description);   // Description: mã cố định, không chứa host/credential
public interface ITransportHealthProbe { TransportHealth GetHealth(); }  // không I/O, O(1)

public sealed record DeadLetterMessageInfo(string MessageId, string MessageType, int SchemaVersion, string? Reason,
    string? ExceptionType, DateTimeOffset CreatedAtUtc, string? CorrelationId);     // KHÔNG có body/headers user
public interface IDeadLetterQueueAdmin
{   Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(string endpointName, int maxMessages, CancellationToken cancellationToken = default);
    Task<int> Requeue(string endpointName, int maxMessages, CancellationToken cancellationToken = default); }   // maxMessages 1..10_000
```
- `ITransportCapabilities` thêm member = breaking với implementer bên ngoài; chấp nhận vì chưa có API Shipped (ghi CHANGELOG "Changed").

### 1.3 `Aster.Messaging` runtime (namespace `Aster.Messaging`)
```csharp
public sealed class AsterMessagingBuilder
{   /* … hiện có … */
    public RetryPolicyOptions DefaultRetry { get; }
    public RedeliveryPolicyOptions DefaultRedelivery { get; }
    public DeadLetterOptions DeadLetter { get; }
    public AsterMessagingBuilder UseErrorClassifier(IErrorClassifier classifier);
    public AsterMessagingBuilder UseRetryPolicy(IRetryPolicy policy);            // thay DefaultRetry
    public AsterMessagingBuilder UseRedeliveryPolicy(IRedeliveryPolicy policy);  // thay DefaultRedelivery
    public AsterMessagingBuilder AddDeadLetterObserver<TObserver>() where TObserver : class, IDeadLetterObserver;   // singleton
    public AsterMessagingBuilder AddRequestClient<TRequest, TResponse>(Action<RequestClientOptions> configure) where TRequest : notnull where TResponse : notnull;
    public AsterMessagingBuilder AddSaga<TSaga, TData>(Action<SagaConfigurator<TData>> configure) where TSaga : class where TData : class, new(); }
public sealed class EndpointConfigurator
{   /* … hiện có … */
    public RetryPolicyOptions? Retry { get; set; }              // null ⇒ builder default
    public IRetryPolicy? RetryPolicy { get; set; }              // ưu tiên hơn Retry; đặt cả hai ⇒ lỗi cấu hình
    public RedeliveryPolicyOptions? Redelivery { get; set; }
    public IRedeliveryPolicy? RedeliveryPolicy { get; set; } }

public sealed class ExponentialBackoffRetryPolicy : IRetryPolicy { public ExponentialBackoffRetryPolicy(RetryPolicyOptions options); }
public sealed class IntervalRedeliveryPolicy : IRedeliveryPolicy { public IntervalRedeliveryPolicy(RedeliveryPolicyOptions options); }
public sealed class DefaultErrorClassifier : IErrorClassifier { public static DefaultErrorClassifier Instance { get; } }

public interface IDeadLetterAdmin   // facade runtime; singleton
{   Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(string transportName, string endpointName, int maxMessages, CancellationToken cancellationToken = default);
    Task<int> Requeue(string transportName, string endpointName, int maxMessages, CancellationToken cancellationToken = default); }

public interface IMessageBusState { /* … hiện có … */ TransportHealth GetTransportHealth(string transportName); }

public sealed class RequestClientOptions
{   public string? Destination { get; set; }            // bắt buộc: endpoint name
    public string? Transport { get; set; }              // null ⇒ default transport
    public TimeSpan DefaultTimeout { get; set; } = TimeSpan.FromSeconds(30); }   // 1s..5min

public static class AsterTelemetry
{   public const string MessagingSourceName = "Aster.Messaging";
    public const string PersistenceSourceName = "Aster.Messaging.Persistence"; }   // dùng cho cả ActivitySource và Meter
public sealed class MessagingTelemetryOptions { public bool Enabled { get; set; } = true; }   // AsterMessagingBuilder.Telemetry
```
`AsterMessagingBuilder.Telemetry { get; }` (`MessagingTelemetryOptions`). Saga API: §4.3.

---

## 2. Pha 6 — Reliability & observability

### 2.1 Policy mặc định
- `ExponentialBackoffRetryPolicy.GetRetryDelay(k, e)`: `k >= MaxAttempts` ⇒ `null`; ngược lại `d = min(MaxDelay, InitialDelay · BackoffFactor^(k-1))`, `d' = d · (1 + JitterFactor · (2·u − 1))`, `u ∈ [0,1)` từ `Random.Shared` (seam `internal Func<double> JitterSource`), kẹp `[0, MaxDelay]`.
- `IntervalRedeliveryPolicy.GetRedeliveryDelay(n, e)`: `n < Intervals.Count ? Intervals[n] : null`.
- Validate options lúc `AddAsterMessaging` (gom lỗi → `MessagingConfigurationException`), theo các khoảng ở §1.1. Retry tức thì dài hơn 30 s bị cấm để không giữ prefetch/partition (dùng redelivery).
- `DefaultErrorClassifier`: **Permanent** khi exception (hoặc `AggregateException` mà mọi inner) là `MessageRejectedException`, `ArgumentException` (mọi lớp con), `FormatException`, `InvalidCastException`, `NotSupportedException`, `NotImplementedException`, `System.Text.Json.JsonException`, `MessagingConfigurationException`, `UnsupportedTransportCapabilityException`, `SagaEventNotAllowedException`, `SagaDataTooLargeException`. Còn lại **Transient**. Classifier người dùng thay hoàn toàn; muốn kết hợp thì gọi `DefaultErrorClassifier.Instance`. Classifier ném exception ⇒ coi là Permanent + log Error (EventId 2101).

### 2.2 Consume pipeline (`MessagingRuntime.HandleIncomingAsync`) — bảng hành vi

| Bước | Hành vi |
|---|---|
| 0 | Validate envelope/content type/contract/deserialize như Pha 3–5. Lỗi ⇒ `MessageRejectedException` ⇒ **không retry, không redelivery**, observer `Rejected`, transport dead-letter `rejected`. |
| 1 | `attempt = 1..`: mỗi lần **tạo `AsyncServiceScope` mới**, `ConsumeContext` mới (`Delivery = (DeliveryCount, RedeliveryCount, attempt)`), chạy middleware + consumer. Nếu `AttemptTimeout` ⇒ token consumer = linked(stop token, timeout CTS). |
| 2 | Thành công ⇒ return ⇒ transport ACK. |
| 3 | `OperationCanceledException` khi **stop token** đã huỷ ⇒ ném lại (abandon), bất kể retry. `SimulatedCrashException` ⇒ ném lại nguyên trạng (không retry). |
| 4 | OCE do **AttemptTimeout** ⇒ coi như `TimeoutException` (Transient). |
| 5 | `Classify(e) == Permanent` ⇒ observer `PermanentFailure` ⇒ ném lại ⇒ transport dead-letter `consumer-faulted`. |
| 6 | Transient: `delay = retry.GetRetryDelay(attempt, e)`; non-null ⇒ `await Task.Delay(delay, timeProvider, stopToken)` (huỷ ⇒ OCE ⇒ abandon) ⇒ attempt+1. Mỗi retry: counter `aster.messaging.consume.retries` + log Warning (EventId 2102, không có message exception). |
| 7 | Hết retry: endpoint có `RedeliveryIntervals` ⇒ `d = redelivery.GetRedeliveryDelay(msg.RedeliveryCount, e)`; `d ∉ Intervals` ⇒ log Error 2103 + coi như null. `d != null` ⇒ `ITransportRedeliveryScheduler.ScheduleRedelivery(msg, d, msg.RedeliveryCount + 1, stopToken)` ⇒ thành công ⇒ **return** (ACK bản gốc). Lỗi scheduling ⇒ observer `RedeliveryFailed` ⇒ ném `MessagingException("Delayed redelivery could not be scheduled.")` (inner = null) ⇒ transport dead-letter (đường dead-letter của transport có fallback không mất). |
| 8 | Không còn redelivery ⇒ observer `RetriesExhausted` ⇒ ném lại exception gốc ⇒ dead-letter. |

- Chỉ ACK bản gốc **sau** khi bản redelivery đã được confirm ⇒ crash giữa chừng ⇒ trùng lặp (at-least-once), không mất.
- Inbox: mỗi attempt một scope ⇒ một transaction inbox mới; lần lỗi rollback. Duplicate inbox ⇒ return ⇒ ACK (như Pha 5).
- Cùng `MessageId` qua mọi retry/redelivery (blueprint §7).
- Startup validation (thêm vào `ValidateCapabilities`): endpoint có `RedeliveryIntervals` trên transport `!DelayedRedelivery` hoặc transport không implement `ITransportRedeliveryScheduler` ⇒ `UnsupportedTransportCapabilityException`.
- `EndpointDefinition.RedeliveryIntervals` = `policy.Intervals` (đã validate: tăng dần ngặt, 1s..24h, ms nguyên, ≤10) để transport khai báo topology lúc `Provision`.
- Observer chạy tuần tự theo thứ tự đăng ký, token = stop token, timeout 5 s/observer; exception bị nuốt + log 2104 (type only).

### 2.3 RabbitMQ — redelivery trễ (ADR-017)
Topology (khai báo ở `Provision` **chỉ khi** `RedeliveryIntervals` không rỗng; idempotent; tên tất định):

| Đối tượng | Tên | Thuộc tính |
|---|---|---|
| Exchange | `aster.redelivery` | direct, durable |
| Binding | `aster.redelivery` → queue `<endpoint>` | routing key = `<endpoint>` (thêm binding, **không** đổi args queue chính) |
| Retry queue (mỗi interval) | `<endpoint>.retry.<ms>` (vd. `orders.retry.5000`) | durable, `x-queue-type=quorum`, `x-message-ttl=<ms>`, `x-dead-letter-exchange=aster.redelivery`, `x-dead-letter-routing-key=<endpoint>`, `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish`; không consumer |

- `ScheduleRedelivery`: publish qua default exchange routing key `<endpoint>.retry.<ms>`, `mandatory=true`, persistent, publisher confirm, timeout `PublishTimeout`; headers = bản map envelope gốc + `aster-redelivery-count=<n>` (chuỗi thập phân). Confirm âm/return/timeout ⇒ exception ⇒ §2.2 bước 7.
- Nhận: `aster-redelivery-count` parse `int` 0..1000 ⇒ `TransportMessage.RedeliveryCount`; sai định dạng ⇒ `rejected`. `x-death` bị bỏ như mọi `x-*`.
- Validate lúc start: `<endpoint>.retry.<ms>` ≤ 255 byte UTF-8; xung đột với tên endpoint khác ⇒ `MessagingConfigurationException`. 406 ⇒ `MessagingConfigurationException` như Pha 4.
- Không jitter phía broker (A3). Interval đổi ⇒ queue cũ vẫn tự xả về endpoint (doc: xoá thủ công khi rỗng).
- Quorum `delivery-limit` (mặc định 20) không bị tiêu bởi redelivery trễ (mỗi lần là message mới).
- Capability: `DelayedRedelivery=true`, `TemporaryEndpoints=true`, `MessagingSystem="rabbitmq"`, `DelayedDelivery=false` (không đổi).

### 2.4 InMemory — redelivery trễ
- `InMemoryTransport.TimeProvider { get; set; } = TimeProvider.System` (set sau `Start` ⇒ `InvalidOperationException`).
- `ScheduleRedelivery`: tạo `ITimer` qua `TimeProvider.CreateTimer(…, delay, Infinite)`; khi tới hạn enqueue bản sao (body copy) vào channel endpoint với `RedeliveryCount=n`, `DeliveryCount=1`. Timer đang chờ được theo dõi; `Stop` huỷ hết (message **mất**, ghi doc như phần còn lại của InMemory). Queue đầy lúc tới hạn ⇒ ghi chờ (backpressure) trên thread pool, huỷ theo stop.
- Capability: `DelayedRedelivery=true`, `TemporaryEndpoints=true`, `MessagingSystem="aster_inmemory"`.

### 2.5 DLQ hooks
- `IDeadLetterObserver` (§2.2).
- `IDeadLetterAdmin` (runtime): transport phải có trong topology và đã `Started`; endpoint phải thuộc `IMessagingTopology.Endpoints` của transport đó (không cho truy cập queue tuỳ ý) ⇒ ngược lại `ArgumentException`; transport không implement `IDeadLetterQueueAdmin` ⇒ `UnsupportedTransportCapabilityException`.

| Transport | `Inspect` | `Requeue` |
|---|---|---|
| InMemory | snapshot `GetDeadLetters` (không đổi trạng thái) | lấy N bản cũ nhất khỏi danh sách DLQ, enqueue vào endpoint, `RedeliveryCount=0` |
| RabbitMQ | xoay vòng: `basic.get` (manual ack) ≤ `min(max, message_count lúc bắt đầu)` ⇒ republish nguyên văn qua **default exchange**, routing key `<endpoint>.dead-letter`, `mandatory=true` (confirm) ⇒ ack. Đổi thứ tự, crash ⇒ có thể nhân bản (A15). Return/nack/timeout ⇒ `BasicNack(requeue:true)` bản đã get, dừng, ném `MessagingException` | `basic.get` ⇒ publish qua **default exchange**, routing key `<endpoint>`, `mandatory=true`, confirm (R1/B1 — không phụ thuộc `aster.redelivery`), **bỏ** `aster-redelivery-count`, `aster-dead-letter-*` ⇒ ack. Return/nack/timeout ⇒ **không ack**: `BasicNack(requeue:true)` (quay lại DLQ), dừng vòng, trả số đã requeue thành công; nếu 0 ⇒ ném `MessagingException("Requeue failed (unroutable or not confirmed).")`. Có thể trùng nếu crash |
| Kafka | đọc topic DLQ từ earliest bằng group tạm `aster.dlq-inspect.<guid>`, không commit | group cố định `aster.dlq-admin.<endpoint>`: đọc từ offset đã commit, produce sang topic `<endpoint>` (acks=all) rồi commit ⇒ mỗi bản DLQ được requeue tối đa một lần cho mỗi lần commit (at-least-once) |
- Chỉ một thao tác admin trên một endpoint tại một thời điểm trong tiến trình (`SemaphoreSlim` theo endpoint). Kết quả không bao giờ chứa body.

### 2.6 Cleanup hosted service (`Aster.Messaging.Persistence.EFCore`)
```csharp
namespace Aster.Messaging.Persistence.EntityFrameworkCore;
public sealed class MessagingCleanupOptions
{   public bool Enabled { get; set; }                                  // false (mặc định) ⇒ service không chạy
    public TimeSpan Interval { get; set; } = TimeSpan.FromMinutes(5);  // 10s..1d
    public TimeSpan PublishedOutboxRetention { get; set; } = TimeSpan.FromDays(7);   // ≥ 1h
    public TimeSpan ProcessedInboxRetention { get; set; } = TimeSpan.FromDays(7);    // ≥ 1h
    public TimeSpan? CompletedSagaRetention { get; set; }              // null ⇒ không xoá saga
    public int BatchSize { get; set; } = 500;                          // 1..5000
    public int MaxBatchesPerRun { get; set; } = 20; }                  // 1..1000
namespace Microsoft.Extensions.DependencyInjection;
public static class AsterMessagingCleanupServiceCollectionExtensions
{   public static IServiceCollection AddAsterMessagingCleanup(this IServiceCollection services, Action<MessagingCleanupOptions> configure); }
```
- Cần `IMessagingCleanupStore` (và `ISagaCleanupStore` nếu `CompletedSagaRetention` có giá trị) ⇒ thiếu ⇒ lỗi lúc start. Vòng: mỗi loại xoá theo batch tới khi batch < BatchSize hoặc đạt `MaxBatchesPerRun`; chờ qua `TimeProvider`. Không bao giờ xoá Pending/Leased/DeadLettered (store Pha 5 đảm bảo) — test lại trên SQL.
- Cảnh báo (log Warning 3201) khi `ProcessedInboxRetention` < 2 × (tổng redelivery interval lớn nhất của các endpoint) — inbox phải phủ horizon redelivery (blueprint §6.6).
- Nhiều replica chạy đồng thời an toàn (DELETE idempotent). `internal Task<int> RunOnceAsync(CancellationToken)` cho test.
- Metric `aster.messaging.cleanup.deleted` (tag `kind` = `outbox|inbox|saga`).

### 2.7 OpenTelemetry (ADR-018)
**Core (BCL, không phụ thuộc OTel):** runtime tạo `ActivitySource(AsterTelemetry.MessagingSourceName, <informational version>)` và `Meter(cùng tên)`; Persistence.EFCore tạo `ActivitySource`/`Meter(AsterTelemetry.PersistenceSourceName)`. `Telemetry.Enabled=false` ⇒ không tạo activity/metric.

| Span | Kind | Tên | Nơi tạo |
|---|---|---|---|
| publish | Producer | `publish {contract}` (vd. `publish orders.order-created/v1`) | runtime `PublishAsync`, `ITransportEnvelopePublisher.Publish` |
| send | Producer | `send {endpoint}` | runtime `SendAsync`/`Send` |
| process | Consumer | `process {endpoint}` | runtime `HandleIncomingAsync`, parent = `ActivityContext.TryParse(envelope.TraceParent, tracestate)`; không parse được ⇒ root + link không có |
| retry | Internal | `retry {endpoint}` sự kiện (`ActivityEvent "aster.retry"`) trên span process | runtime |
| outbox dispatch | Producer | `outbox dispatch {transport}` mỗi delivery | EFCore dispatcher; link tới trace gốc từ `OutboxMessages.TraceParent` |
| request | Client | `request {endpoint}` | request client |
| saga | Internal | `saga {sagaName}` | runtime saga invoker |

- `TraceParent` của envelope gửi đi = activity producer hiện tại (thay vì `Activity.Current` cha) khi có listener; không listener ⇒ như Pha 3.
- **Attribute span** (semconv messaging ≥1.27): `messaging.system` (= `Capabilities.MessagingSystem`), `messaging.operation.type` (`send`|`process`|`receive`), `messaging.operation.name` (`publish`|`send`|`process`|`dispatch`|`request`), `messaging.destination.name`, `messaging.message.id`, `messaging.message.conversation_id` (= CorrelationId), `messaging.consumer.group.name` (Kafka), `messaging.destination.partition.id` (Kafka), `messaging.message.body.size`, `error.type`; ASTER: `aster.transport.name`, `aster.endpoint.name`, `aster.message.type`, `aster.message.schema_version`, `aster.delivery.attempt`, `aster.redelivery.count`. **Không bao giờ**: payload, header user, `TenantId`, giá trị `PartitionKey`, `exception.message`/stacktrace (chỉ `error.type` = FullName của exception; status `Error` với description cố định).
- **Metric** — tag chỉ thuộc tập cho phép `{messaging.system, aster.transport.name, aster.endpoint.name, messaging.destination.name (= contract hoặc endpoint), aster.message.type, messaging.operation.name, outcome, error.type, kind, reason}`; mọi giá trị lấy từ topology/registry đã cấu hình (giới hạn), `error.type` là FullName của exception.

| Instrument | Kiểu | Đơn vị |
|---|---|---|
| `messaging.client.sent.messages` | Counter<long> | `{message}` |
| `messaging.client.consumed.messages` | Counter<long> | `{message}` |
| `messaging.client.operation.duration` | Histogram<double> (publish/send) | `s` |
| `messaging.process.duration` | Histogram<double> | `s` |
| `aster.messaging.consume.retries` | Counter<long> | `{retry}` |
| `aster.messaging.redeliveries` | Counter<long> | `{message}` |
| `aster.messaging.dead_letters` | Counter<long> (tag `reason`) | `{message}` |
| `aster.messaging.inbox.duplicates` | Counter<long> | `{message}` |
| `aster.messaging.outbox.dispatched` | Counter<long> (tag `outcome` = `published\|rescheduled\|dead_lettered\|lease_lost\|completion_failed\|mark_outcome_unknown\|released`) | `{delivery}` |
| `aster.messaging.outbox.pending` | ObservableGauge<long> (snapshot, A11) | `{delivery}` |
| `aster.messaging.outbox.oldest_pending_age` | ObservableGauge<double> | `s` |
| `aster.messaging.request.late_responses` | Counter<long> | `{message}` |
| `aster.messaging.cleanup.deleted` | Counter<long> | `{row}` |
| `aster.messaging.saga.transitions` | Counter<long> (tag `saga`, `outcome`) | `{transition}` |

- Meta-test: dùng `MeterListener` thu mọi measurement của 2 meter ⇒ khoá tag ∈ tập cho phép; `ActivityListener` ⇒ không attribute nào ∉ danh sách span + không chứa giá trị payload/tenant sentinel.
- `OutboxDispatcherOptions.StatisticsInterval { get; set; } = TimeSpan.FromSeconds(30)` (0 ⇒ tắt; ≥ 5s) — dispatcher gọi `IOutboxAdmin.GetStatistics` nếu store implement, lưu snapshot cho gauge.

**Package `Aster.Messaging.OpenTelemetry`** (namespace `OpenTelemetry.Trace` / `OpenTelemetry.Metrics` theo quy ước OTel):
```csharp
public static class AsterMessagingTracerProviderBuilderExtensions
{   public static TracerProviderBuilder AddAsterMessagingInstrumentation(this TracerProviderBuilder builder); }  // AddSource(Messaging, Persistence)
public static class AsterMessagingMeterProviderBuilderExtensions
{   public static MeterProviderBuilder AddAsterMessagingInstrumentation(this MeterProviderBuilder builder); }   // AddMeter(Messaging, Persistence)
```
Không có option bật log payload ở v1 (blueprint cho phép opt-in "scrubbed" — hoãn, ghi Known limitation).

### 2.8 Health checks (ADR-018) — `Aster.Messaging.HealthChecks`
```csharp
namespace Microsoft.Extensions.DependencyInjection;
public static class AsterMessagingHealthChecksBuilderExtensions
{   public static IHealthChecksBuilder AddAsterMessaging(this IHealthChecksBuilder builder, string name = "aster-messaging",
        HealthStatus? failureStatus = null, IEnumerable<string>? tags = null);
    public static IHealthChecksBuilder AddAsterOutbox(this IHealthChecksBuilder builder, Action<AsterOutboxHealthCheckOptions>? configure = null,
        string name = "aster-outbox", IEnumerable<string>? tags = null); }
namespace Aster.Messaging.HealthChecks;
public sealed class AsterOutboxHealthCheckOptions
{   public long DegradedPendingThreshold { get; set; } = 10_000;
    public TimeSpan DegradedOldestPendingAge { get; set; } = TimeSpan.FromMinutes(5);
    public long UnhealthyDeadLetteredThreshold { get; set; } = long.MaxValue;   // mặc định không bao giờ Unhealthy vì DLQ
    public TimeSpan QueryTimeout { get; set; } = TimeSpan.FromSeconds(5); }
```
- `AddAsterMessaging`: bus chưa `IsStarted` ⇒ Unhealthy (`"bus-not-started"`); với mỗi transport: transport implement `ITransportHealthProbe` ⇒ lấy trạng thái tệ nhất; không implement ⇒ Healthy. `data` chỉ có tên transport → status code; **không** host/URI.
- `AddAsterOutbox`: gọi `IOutboxAdmin.GetStatistics(ct)` với `QueryTimeout`; lỗi/timeout ⇒ `failureStatus`, description `"outbox-statistics-unavailable"` (không có message exception).
- Probe: RabbitMQ `Healthy` (connected), `Degraded` (đang recovery/Background chưa nối), `Unhealthy` (Faulted/Stopped). Kafka: `Healthy` khi lần metadata gần nhất thành công ≤ 2×`HealthInterval`, `Degraded` khi lỗi broker không fatal, `Unhealthy` khi fatal/dừng. InMemory: Started ⇒ Healthy.

### 2.9 Sửa known limitations
**#1 (RabbitMQ):** thêm `internal static bool IsChannelLevelRefusal(AlreadyClosedException|OperationInterruptedException ex, IConnection? connection)` = `connection is { IsOpen: true }` **và** `ShutdownReason.Initiator == Peer` **và** `ReplyCode ∈ {403 ACCESS_REFUSED, 404 NOT_FOUND, 406 PRECONDITION_FAILED}`. Trong publish/send/dead-letter/redelivery path: lần thử 0 vẫn reset channel và thử lại một lần (channel cũ); lần 2 nếu `IsChannelLevelRefusal` ⇒ ném `MessagingException($"RabbitMQ refused the operation (replyCode={code}).")` (không phải `TransportUnavailableException`) ⇒ dispatcher tính attempt ⇒ dead-letter sau `MaxAttempts`; runtime `Publish` ném cho caller. Mã khác / connection đóng ⇒ giữ `TransportUnavailableException`. Consumer dead-letter republish gặp refusal ⇒ `BasicReject(requeue:false)` (broker DLX, như Pha 4).
**#6 (SqlServer):** `SqlServerStoreSchemaValidator.CheckDatabaseTarget` đổi thành:
1. So chuẩn hoá (không I/O): bỏ tiền tố `tcp:`, bỏ `,1433`, thay `.`/`(local)`/`(localdb)\…` giữ nguyên, `localhost`/`127.0.0.1`/`::1`/`.` /`(local)` ⇒ `"(local)"`, so `OrdinalIgnoreCase` cả DataSource (kể cả `\instance`) và InitialCatalog ⇒ bằng nhau ⇒ pass.
2. Khác ⇒ probe (async, `StartAsync` ct + timeout 10s) trên **cả hai** connection string: `SELECT CAST(SERVERPROPERTY('ServerName') AS nvarchar(256)), DB_NAME()` ⇒ so `OrdinalIgnoreCase`. Khác ⇒ lỗi (message cũ, không tên). Probe lỗi ⇒ lỗi `"…could not verify that the outbox DbContext '{ctx}' and the SQL Server outbox store target the same database (connection failed)."` (fail closed; không message SqlException, không inner).
3. `SqlServerOutboxStoreOptions` **không** thêm (không có cơ chế tắt — giữ an toàn).

### 2.10 Logging review (bắt buộc, áp mọi package)
- Chỉ `LoggerMessage` source-gen; EventId theo dải: runtime 2000–2199, RabbitMQ 2200–2399, Kafka 2400–2599, InMemory 2600–2699, Persistence 3000–3299, HealthChecks 3300–3349, Saga 3400–3499, RequestClient 2700–2799.
- Được log: transport, endpoint, contract id, `MessageId`, `CorrelationId`, exception **type**, reply code, attempt. Cấm: body, header user, `TenantId`, `PartitionKey` value, URI/bootstrap có credential, connection string, SASL/SSL password, `exception.Message` của consumer/serializer/SqlException/KafkaException (chỉ `Error.Code`).
- Test chung `LogPrivacyTests` (mỗi package có test riêng) dùng sentinel `"ASTER-SECRET-SENTINEL"` trong payload/header/tenant/password và khẳng định không xuất hiện trong mọi log record + exception message + span/metric.

---

## 3. Pha 7 — `Aster.Messaging.Transport.Kafka` (ADR-019)

### 3.1 Public API (namespace `Aster.Messaging.Transport.Kafka`)
```csharp
public sealed class KafkaTransport : IMessageTransport, ITransportHealthProbe, IDeadLetterQueueAdmin
{   public KafkaTransport(ILogger<KafkaTransport>? logger = null);
    public KafkaTransport BootstrapServers(string servers);           // "host:port[,host:port]" ; bắt buộc; không chứa credential
    public KafkaTransport ConfigureSecurity(Action<KafkaSecurityOptions> configure);
    public string? ClientId { get; set; }
    public string? ConsumerGroupPrefix { get; set; }                  // group id = prefix + endpoint (prefix regex ^[a-z0-9]+([.-][a-z0-9]+)*\.?$)
    public KafkaStartupConnectMode StartupConnectMode { get; set; } = KafkaStartupConnectMode.Block;
    public TimeSpan InitialConnectRetryDelay { get; set; } = TimeSpan.FromSeconds(1);   // x2, trần 30s
    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(30);            // = message.timeout.ms
    public int MaxMessageBytes { get; set; } = 4_521_984;             // 4 MiB + 320 KiB; 1_376_256..100 MiB
    public int DefaultPartitionCount { get; set; } = 3;                // 1..1000, áp khi tạo topic
    public short ReplicationFactor { get; set; } = -1;                 // -1 = mặc định broker; 1..32767
    public bool CreateTopics { get; set; } = true;                     // false ⇒ topic phải có sẵn; thiếu ⇒ lỗi Provision
    public TimeSpan CommitInterval { get; set; } = TimeSpan.FromSeconds(5);   // 100ms..60s
    public TimeSpan HealthInterval { get; set; } = TimeSpan.FromSeconds(30);
    public IDictionary<string, string> ClientProperties { get; }       // escape hatch librdkafka, xem §3.6
    /* IMessageTransport/ITransportHealthProbe/IDeadLetterQueueAdmin members */ }
public enum KafkaStartupConnectMode { Block = 0, Background = 1 }
public enum KafkaSecurityProtocol { Plaintext = 0, Ssl = 1, SaslPlaintext = 2, SaslSsl = 3 }
public enum KafkaSaslMechanism { Plain = 0, ScramSha256 = 1, ScramSha512 = 2 }
public sealed class KafkaSecurityOptions
{   public KafkaSecurityProtocol Protocol { get; set; } = KafkaSecurityProtocol.Plaintext;
    public KafkaSaslMechanism? SaslMechanism { get; set; }
    public string? SaslUsername { get; set; }
    public Func<string?>? SaslPasswordProvider { get; set; }           // gọi đúng một lần lúc Start; không lưu vào field nào ngoài config librdkafka
    public string? SslCaLocation { get; set; }
    public string? SslCertificateLocation { get; set; }
    public string? SslKeyLocation { get; set; }
    public Func<string?>? SslKeyPasswordProvider { get; set; }
    public bool AllowPlaintextCredentials { get; set; } }              // false: SaslPlaintext + Plain ⇒ lỗi cấu hình
```
- Setter sau `Start` ⇒ `InvalidOperationException`. Mọi lỗi cấu hình ⇒ `MessagingConfigurationException` lúc `Start`, message không chứa server/credential.

### 3.2 Capabilities (khai báo trung thực)
| Capability | Giá trị | Ngữ nghĩa |
|---|---|---|
| `PublisherConfirms` | true | `acks=all`, `enable.idempotence=true`; delivery report thành công = confirm |
| `Durable` | true | topic replicated theo broker; `Durable=false` tường minh ⇒ Unsupported |
| `Ordering` | true | **chỉ trong một partition**; cùng `PartitionKey` ⇒ cùng partition ⇒ thứ tự xử lý giữ nguyên kể cả `ConcurrentMessageLimit > 1` |
| `Partitioning` | true | key = UTF-8 `PartitionKey`; null ⇒ partitioner mặc định |
| `ConcurrentConsumers` | true | tối đa `ConcurrentMessageLimit` partition xử lý song song; tuần tự trong partition |
| `Prefetch` | false | `PrefetchCount` tường minh ⇒ Unsupported (dùng `ClientProperties` `queued.max.messages.kbytes`) |
| `NativeDeadLettering` | false | ASTER-level DLQ topic `<endpoint>.dead-letter` |
| `DelayedRedelivery` / `DelayedDelivery` | false | cấu hình redelivery ⇒ Unsupported lúc start |
| `TemporaryEndpoints` | false | request/reply ⇒ Unsupported lúc start |
| `Transactions` | false | không dùng Kafka transactions/EOS |
| `MaxPayloadBytes` | `MaxMessageBytes − 327_680` | ngân sách header (64 cặp × 4224 B + reserved) |
| `MaxHeaderCount` | null | |
| `MessagingSystem` | `"kafka"` | |

### 3.3 Topology (tất định)
| Khái niệm ASTER | Kafka |
|---|---|
| Contract `name/vN` (Publish) | topic `aster.<name>.v<N>` |
| Endpoint E (Send / point-to-point) | topic `E` (đầu vào riêng) |
| Endpoint E subscription | consumer group `ConsumerGroupPrefix + E`, subscribe {`E`} ∪ {`aster.<c>.v<n>` cho mỗi contract của E} ⇒ mỗi endpoint nhận mọi event (fan-out theo group) |
| DLQ | topic `E.dead-letter` |
- Validate: tên topic ≤ 249, ký tự `[a-z0-9._-]`; endpoint không được bắt đầu `aster.`; không được kết thúc `.dead-letter`; xung đột tên ⇒ `MessagingConfigurationException`.
- `Provision`: `CreateTopics` ⇒ `AdminClient.CreateTopicsAsync` (partitions = `DefaultPartitionCount`, RF, config `max.message.bytes = MaxMessageBytes`) cho topic endpoint, DLQ, contract; `TopicAlreadyExists` = OK (idempotent; **không** sửa topic có sẵn, nếu `DescribeConfigs` được phép và `max.message.bytes` < `MaxMessageBytes` ⇒ log Warning 2410). `CreateTopics=false` + thiếu topic ⇒ `MessagingConfigurationException`. Cùng tên khác tập contract ⇒ `InvalidOperationException` (Pha 3 rule).
- Khuyến nghị broker `auto.create.topics.enable=false` (doc); consumer `allow.auto.create.topics=false`.

### 3.4 Publish / Send
- Một `IProducer<byte[]?, byte[]>` dùng chung (thread-safe), config cố định: `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`, `message.timeout.ms=PublishTimeout`, `message.max.bytes=MaxMessageBytes`, `compression.type=none` (cấu hình được qua ClientProperties).
- `Publish(envelope)` ⇒ produce `aster.<c>.v<n>`; delivery report `Persisted` ⇒ `(Confirmed=true, Routed=true)`; `NotPersisted/PossiblyPersisted` ⇒ `Confirmed=false`. Topic contract chưa tồn tại ⇒ tạo (nếu `CreateTopics`) rồi produce (sự kiện không người nghe vẫn hợp lệ).
- `Send(envelope, dest)` ⇒ kiểm tra metadata topic `dest` (cache dương 5 phút, âm không cache) qua `AdminClient.GetMetadata(dest, 5s)`; không tồn tại ⇒ `Routed=false` **không produce**. Có ⇒ produce.
- Kết nối/timeout lỗi (`Local_Transport`, `Local_AllBrokersDown`, `Local_MsgTimedOut` trước khi gửi) ⇒ `TransportUnavailableException`; `MsgSizeTooLarge`, `TopicAuthorizationFailed` ⇒ `MessagingException` (message-level, có mã lỗi).
- Header Kafka: `aster-message-id`, `aster-message-type`, `aster-schema-version`, `aster-content-type`, `aster-created-at` (ISO-8601 "O"), `aster-correlation-id`, `aster-causation-id`, `traceparent`, `tracestate`, `aster-tenant-id`, `aster-partition-key`, `aster-reply-to`/`aster-in-reply-to` (khi có), header user nguyên tên; value UTF-8. Timestamp = `CreatedAtUtc` (CreateTime). Key = `PartitionKey` UTF-8 hoặc null.
- Nhận: header trùng key ⇒ `rejected`; thiếu header bắt buộc / không UTF-8 hợp lệ ⇒ `rejected`; `aster-*` lạ bỏ qua.

### 3.5 Consume & ack (= commit offset)
- Mỗi endpoint: một `IConsumer` + một vòng poll (thread chuyên dụng, `LongRunning`), `enable.auto.commit=true`, `enable.auto.offset.store=false`, `auto.commit.interval.ms=CommitInterval`, `auto.offset.reset=earliest`, `isolation.level=read_committed`, `partition.assignment.strategy=cooperative-sticky`.
- Message được phát cho worker theo partition (một hàng đợi bounded 1 + slot đang xử lý cho mỗi partition; tổng partition xử lý đồng thời ≤ `ConcurrentMessageLimit ?? 1`). Partition bị chặn ⇒ `Pause` partition; nhả ⇒ `Resume`.
- Kết quả handler:
  - OK ⇒ `StoreOffset(offset+1)` ⇒ commit theo chu kỳ / lúc revoke / lúc stop (`Commit()` đồng bộ có timeout 10s).
  - Exception (không phải abandon) ⇒ produce bản sao tới `E.dead-letter` (header `aster-dead-letter-reason` = `rejected|consumer-faulted`, `aster-exception-type` nếu `RecordExceptionType`, `aster-original-endpoint`, `aster-original-topic`, `aster-original-partition`, `aster-original-offset`) ⇒ chờ `Persisted` ⇒ `StoreOffset`. Produce DLQ lỗi ⇒ **không** store offset; partition bị pause, retry DLQ với backoff 1s→30s (không hot-loop handler, không mất). Không thể "reject" như RabbitMQ — ghi rõ.
  - Abandon (OCE do stop, `SimulatedCrashException`) ⇒ không store offset; `Seek(partition, offset)` để giao lại (sau restart/rebalance hoặc ngay với SimulatedCrash, `DeliveryCount` +1 trong tiến trình).
- `DeliveryCount`: Kafka không có ⇒ 1, trừ redelivery trong tiến trình do Seek (đếm cục bộ). Ghi doc: redelivery sau crash có `DeliveryCount=1`.
- Rebalance: `PartitionsRevoked` ⇒ ngừng phát message mới của partition đó, chờ in-flight của chúng (tối đa 30s, quá ⇒ huỷ token in-flight ⇒ abandon), commit offset đã store; `PartitionsLost` ⇒ bỏ offset chưa commit (duplicate về sau).
- At-least-once: crash trước commit ⇒ giao lại mọi message sau offset đã commit của partition đó (duplicate; inbox chặn). Không có exactly-once (không dùng transactions).
- Stop: §8.3 Pha 3 (từ chối publish mới, ngừng poll, chờ in-flight, commit, `Close()` consumer, flush producer ≤ 10s, dispose).

### 3.6 Kết nối, recovery, bảo mật
- `Start` + `Block`: `AdminClient.GetMetadata(5s)` lặp với backoff tới khi thành công hoặc `ct` huỷ. `Background`: Started ngay, publish ném `TransportUnavailableException` tới khi metadata đầu tiên thành công, consumer gắn khi có kết nối.
- librdkafka tự reconnect. `ErrorHandler`: `IsFatal` ⇒ tạo lại producer/consumer với backoff 1s→30s (Faulted trong lúc đó ⇒ health Unhealthy); không fatal ⇒ log Warning (chỉ `Error.Code`, `IsBrokerError`).
- `LogHandler`: map level, chỉ ghi `Facility` + `Name` + message đã lọc (bỏ log nếu chứa `sasl.`/`password`/`ssl.key`); không bật `debug`. `ClientProperties` có `debug` ⇒ cho phép nhưng log Warning 2411.
- `ClientProperties` **cấm** (⇒ `MessagingConfigurationException`): `bootstrap.servers`, `group.id`, `enable.auto.commit`, `enable.auto.offset.store`, `acks`, `enable.idempotence`, `isolation.level`, `security.protocol`, `sasl.*`, `ssl.key.password`, `ssl.keystore.password`, `enable.ssl.certificate.verification`, `ssl.endpoint.identification.algorithm`, `message.max.bytes`, `transactional.id`. Value không bao giờ log.
- TLS: `Ssl`/`SaslSsl` ⇒ `enable.ssl.certificate.verification=true`, `ssl.endpoint.identification.algorithm=https` cố định (không có option tắt). SASL password chỉ lấy qua provider lúc `Start`, đặt vào config librdkafka, không giữ trong field/exception/ToString.
- Không lộ `IProducer`/`IConsumer`/`ConsumeResult`/`TopicPartitionOffset` trong public API.

### 3.7 Test seam
`internal sealed class KafkaTestHooks { Func<TransportMessage, Task>? AfterHandlerBeforeStoreOffset; Func<Task>? BeforeDeadLetterProduce; Action<int>? OnConnectAttempt; }` + `internal KafkaTestHooks? TestHooks`; `InternalsVisibleTo` integration tests. `SimulatedCrashException` (Pha 4) được tôn trọng.

### 3.8 Contract suite — whitelist skip Kafka (`KafkaContractSkipWhitelist`)
| Test / prefix | Lý do |
|---|---|
| `Queue_Full_*` | Không có queue bounded phía broker; backpressure do librdkafka |
| `QueueCapacity_*`, `GetDeadLetters_*`, `Capabilities_InMemory_*` | API riêng của InMemory |
| `ConcurrencyLimit_N_ReachesAndNeverExceedsN` | Concurrency theo partition; được thay bằng `Kafka_ConcurrencyLimit_KeyedAcrossPartitions` (bắt buộc) |
| `Stop_QueuedNotStarted_Discarded` | Message chưa bắt đầu **được giao lại** (offset chưa commit), ngược với InMemory; thay bằng `Kafka_Stop_QueuedNotStarted_RedeliveredAfterRestart` (bắt buộc) |
| `Provision_Idempotent_SameSet_NoDuplicateBindings` | Sentinel nằm ở topic khác, Kafka không đảm bảo thứ tự giữa các topic; thay bằng `Kafka_Provision_Idempotent_SameSet_NoDuplicateBindings` (bắt buộc). Thêm theo Coordinator ruling R3-K1 (01/12). |
**Cấm skip:** `Send_UnknownEndpoint_RoutedFalse`, `PublishRacingStop_*`, `HandlerThrows_DeadLetteredOnce_NoHotLoop`, `Ack_Success_NotRedelivered`, `Ordering_Limit1_PreservesFifo` (chạy với topic 1 partition hoặc cùng key). Meta-test `ContractSuite_SkippedTests_MatchWhitelist` như RabbitMQ. Thêm skip ngoài bảng ⇒ `[challenge]` bắt buộc.

---

## 4. Pha 8 — Advanced messaging

### 4.1 Broker request/reply (ADR-020)
- `AddRequestClient<TReq,TResp>(o)`: validate `Destination` theo regex `EndpointAddress`, transport tồn tại, `TReq`/`TResp` có `[AsterMessage]`; `TResp` tự thêm vào registry (allow-list); `TReq` cũng vậy. Cùng cặp đăng ký 2 lần ⇒ lỗi cấu hình. Đăng ký `IRequestClient<TReq,TResp>` singleton.
- Start: transport `!TemporaryEndpoints` ⇒ `UnsupportedTransportCapabilityException`. Mỗi transport có ≥1 request client ⇒ runtime tạo **một** reply endpoint `aster.reply.<32 hex ngẫu nhiên>` (`Temporary=true`, `MessageTypes` = mọi `TResp` của transport, `ConcurrentMessageLimit=4`), không nằm trong `IMessagingTopology.Endpoints`.
  - RabbitMQ: queue classic `exclusive=true`, `autoDelete=true`, `durable=false`, không DLX, không bind exchange contract (chỉ Send qua default exchange). InMemory: endpoint thường bị huỷ khi Stop.
- `GetResponse(req, opt, ct)`: bus Started bắt buộc; `requestId = envelope.MessageId`; đăng ký pending `ConcurrentDictionary<string, TaskCompletionSource<object>>` (≤ `10_000`, vượt ⇒ `MessagingException("Too many pending requests.")`) **trước** khi Send; Send tới `Destination` với header nội bộ `aster-reply-to = <reply endpoint>`; `Routed=false` ⇒ `UnroutableMessageException`. Chờ `min(timeout, ct)`: hết hạn ⇒ `RequestTimeoutException` (message chứa tên endpoint + timeout, không payload); huỷ ⇒ OCE; luôn gỡ pending trong `finally`. **Timeout không rollback thao tác từ xa** (doc + XML).
- Reply consumer (không DI scope, không middleware/inbox/retry): validate envelope + contract ∈ response set; `aster-in-reply-to` khớp pending ⇒ deserialize theo `TResp` mong đợi của pending (khác contract ⇒ complete exception `MessagingException("Unexpected response contract.")`); không khớp ⇒ **late** ⇒ ACK + counter `aster.messaging.request.late_responses` + log Debug 2701. Lỗi deserialize ⇒ bỏ (RabbitMQ: reject không DLX) + log Warning 2702.
- Responder: `ConsumeContext.Respond(resp, ct)`: cần header `aster-reply-to` hợp lệ: `^aster\.reply\.[0-9a-f]{32}$` ⇒ ngược lại `InvalidOperationException("The message does not carry a valid reply address.")` (chống confused-deputy gửi tới endpoint tuỳ ý). Send trên **cùng transport** với `aster-in-reply-to = request MessageId`, `CorrelationId` kế thừa, `CausationId = request MessageId`. Gọi lần 2 trong cùng attempt ⇒ `InvalidOperationException`. Retry ở attempt sau có thể gửi lại ⇒ bên gọi coi bản sau là late. Respond **không** thuộc transaction inbox (doc). Không có fault response (A7).
- `MessagingTelemetry`: span `request {endpoint}` Client.

### 4.2 Scheduling / delayed delivery (ADR-020)
```csharp
namespace Aster.Messaging.Persistence.EntityFrameworkCore;
public sealed class OutboxPublishOptions : MessageOptions { /* … */ public DateTimeOffset? NotBefore { get; set; } }
namespace Aster.Messaging.Persistence;
public sealed record OutboxStatistics(long Pending, long Leased, long DeadLettered, TimeSpan? OldestPendingAge);
public sealed record OutboxDeadLetteredDelivery(Guid DeliveryId, string MessageId, string MessageType, int SchemaVersion,
    string TransportName, string Destination, int AttemptCount, DateTime? DeadLetteredAtUtc, string? LastError);
public interface IOutboxAdmin
{   Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default);
    Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(int maxCount, CancellationToken cancellationToken = default);   // 1..1000, cũ nhất trước
    Task<int> Replay(IReadOnlyCollection<Guid> deliveryIds, CancellationToken cancellationToken = default);   // ≤1000 id
    Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default); }
```
- `NotBefore`: chuyển UTC; `> now + 365d` ⇒ `ArgumentOutOfRangeException`; ≤ now ⇒ giao ngay (default DB). Có giá trị ⇒ `OutboxDelivery.NextAttemptAtUtc = NotBefore.UtcDateTime` (đồng hồ app qua `TimeProvider`; lệch với giờ DB ảnh hưởng độ chính xác, doc). Claim SQL Pha 5 không đổi (`NextAttemptAtUtc <= SYSUTCDATETIME()`).
- SqlServer store implement `IOutboxAdmin` (đăng ký cùng `AddAsterSqlServerOutboxStore`):
  - `GetStatistics`: 1 câu `SELECT COUNT_BIG(CASE …)` + `MIN(NextAttemptAtUtc) WHERE Status=0 AND NextAttemptAtUtc<=SYSUTCDATETIME()` dùng filtered index claim, `WITH (READCOMMITTEDLOCK)` không cần; `READ UNCOMMITTED` **cấm** (dùng `NOLOCK` không được).
  - `Replay`: `UPDATE … SET Status=0, AttemptCount=0, NextAttemptAtUtc=SYSUTCDATETIME(), LeaseToken=NULL, LeaseUntilUtc=NULL, DeadLetteredAtUtc=NULL, LastError=NULL WHERE Id IN (@…) AND Status=3` ⇒ trả số dòng. Id không phải DeadLettered ⇒ bỏ qua.
  - `CancelScheduled`: một batch `DELETE m FROM OutboxMessages m WHERE m.MessageId=@id AND NOT EXISTS (SELECT 1 FROM OutboxDeliveries d WITH (UPDLOCK, HOLDLOCK) WHERE d.OutboxMessageId=m.Id AND d.Status<>0)` (cascade xoá deliveries) ⇒ rows>0. Đang Leased/Published ⇒ false.
- Không có `IMessageScheduler` trên transport; `DelayedDelivery` của RabbitMQ/Kafka vẫn `false`.

### 4.3 Saga (ADR-021) — namespace `Aster.Messaging.Sagas` (runtime)
```csharp
public static class SagaStates { public const string Initial = "initial"; public const string Completed = "completed"; }
public enum SagaUnexpectedEventBehavior { Fault = 0, Ignore = 1 }
public sealed class SagaConfigurator<TData> where TData : class, new()
{   public string? Name { get; set; }                                   // null ⇒ kebab(TSaga) bỏ hậu tố "Saga"; regex endpoint, ≤200
    public SagaEventConfigurator<TData, TMessage> Event<TMessage>(Func<TMessage, string> correlationId) where TMessage : notnull; }
public sealed class SagaEventConfigurator<TData, TMessage> where TData : class, new() where TMessage : notnull
{   public SagaEventConfigurator<TData, TMessage> StartsSaga();          // cho phép khi chưa có instance
    public SagaEventConfigurator<TData, TMessage> InStates(params string[] states);   // trạng thái hiện tại cho phép
    public SagaEventConfigurator<TData, TMessage> OnUnexpected(SagaUnexpectedEventBehavior behavior); }
public interface ISagaHandler<TData, TMessage> where TData : class where TMessage : notnull
{   Task Handle(SagaContext<TData, TMessage> context); }
public abstract class SagaContext<TData, TMessage> where TData : class where TMessage : notnull
{   public abstract ConsumeContext<TMessage> ConsumeContext { get; }
    public abstract string SagaName { get; } public abstract string CorrelationId { get; }
    public abstract string CurrentState { get; } public abstract bool IsNew { get; }
    public abstract TData Data { get; }
    public abstract void TransitionTo(string state);                    // regex ^[a-z0-9]+([.-][a-z0-9]+)*$ ≤128; Initial/Completed ⇒ InvalidOperationException
    public abstract void Complete(); }
public sealed class SagaInstance<TData> where TData : class
{   public SagaInstance(string sagaName, string correlationId, string state, TData data, DateTimeOffset? completedAtUtc, object? concurrencyToken);
    public string SagaName { get; } public string CorrelationId { get; } public string State { get; set; } public TData Data { get; }
    public DateTimeOffset? CompletedAtUtc { get; set; } public object? ConcurrencyToken { get; } }
public interface ISagaStore
{   bool CanStore(Type sagaType);
    Task<SagaInstance<TData>?> Load<TData>(string sagaName, string correlationId, CancellationToken cancellationToken) where TData : class;
    Task Insert<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken) where TData : class;
    Task Update<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken) where TData : class; }   // xung đột ⇒ SagaConcurrencyException
public sealed class SagaConcurrencyException : MessagingException { }         // Transient
public sealed class SagaEventNotAllowedException : MessagingException { }     // Permanent
public sealed class SagaDataTooLargeException : MessagingException { }        // Permanent
public sealed class InMemorySagaStoreOptions { public ISet<Type> Sagas { get; } }   // rỗng ⇒ mọi saga
namespace Microsoft.Extensions.DependencyInjection;
public static class AsterInMemorySagaStoreServiceCollectionExtensions
{   public static IServiceCollection AddAsterInMemorySagaStore(this IServiceCollection services, Action<InMemorySagaStoreOptions>? configure = null); }
```
- `AddSaga<TSaga,TData>`: saga = một endpoint (tên mặc định `EndpointNaming(TSaga)`, `ConfigureEndpoint<TSaga>` dùng được); `TSaga` đăng ký scoped; mỗi `Event<M>` phải có `ISagaHandler<TData,M>` trên `TSaga` và ngược lại; `M` cần `[AsterMessage]`; mỗi event phải có `StartsSaga()` hoặc `InStates(...)` (≥1); ít nhất một event `StartsSaga`. Lỗi ⇒ `MessagingConfigurationException` (gom).
- Start: mỗi saga đúng **một** `ISagaStore` có `CanStore` ⇒ ngược lại lỗi cấu hình.
- Luồng một message (là "consumer" của endpoint, chạy trong middleware/inbox như consumer thường; mỗi retry là scope mới ⇒ load lại):
  1. `cid = correlationId(msg)`; null/rỗng/>128/ký tự điều khiển ⇒ `MessageRejectedException("Saga correlation id is invalid.")`.
  2. `inst = store.Load(name, cid)`.
  3. `inst == null`: event `StartsSaga` ⇒ instance mới `State=Initial`, `Data=new TData()`, `IsNew=true`; không ⇒ unexpected.
     `inst != null`: `inst.State ∈ InStates` ⇒ OK; ngược lại unexpected (kể cả `Completed`, trừ khi `InStates("completed")`).
  4. Unexpected ⇒ `Fault` ⇒ `SagaEventNotAllowedException` (permanent ⇒ dead-letter); `Ignore` ⇒ log Information 3401 + return (ACK).
  5. `handler.Handle(ctx)`; exception ⇒ không lưu (scope bỏ) ⇒ pipeline retry/dead-letter.
  6. Thành công ⇒ `IsNew ? Insert : Update`. `Complete()` ⇒ `State=Completed`, `CompletedAtUtc=now`.
- Đồng thời: Update xung đột rowversion / Insert trùng PK ⇒ `SagaConcurrencyException` ⇒ Transient ⇒ retry tức thì (khuyến nghị doc: `Retry.MaxAttempts ≥ 3` cho endpoint saga; nếu endpoint saga có `MaxAttempts == 1` ⇒ log Warning 3402 lúc start).
- InMemory store: dictionary `(name,cid) → (json, version long)`; Update so version; lưu bản JSON (không chia sẻ tham chiếu `TData`).
- Metric `aster.messaging.saga.transitions` (tag `saga`, `outcome` = `started|transitioned|completed|ignored|faulted`).

**EF Core / SQL Server store** (`Aster.Messaging.Persistence.EFCore` + migration ở SqlServer):
```csharp
namespace Aster.Messaging.Persistence.EntityFrameworkCore;
public sealed class SagaStateEntity
{   public string SagaName { get; set; } public string CorrelationId { get; set; } public string CurrentState { get; set; }
    public string Data { get; set; } public DateTime CreatedAtUtc { get; set; } public DateTime UpdatedAtUtc { get; set; }
    public DateTime? CompletedAtUtc { get; set; } public byte[] Version { get; set; } }
public static partial class AsterMessagingModelBuilderExtensions
{   public static ModelBuilder ConfigureAsterSagaEntities(this ModelBuilder modelBuilder, string schema = "messaging", bool excludeFromMigrations = true); }
public sealed class AsterSagaStoreOptions { public string Schema { get; set; } = "messaging"; public ISet<Type> Sagas { get; } }   // bắt buộc ≥1
namespace Microsoft.Extensions.DependencyInjection;
public static class AsterSagaStoreServiceCollectionExtensions
{   public static IServiceCollection AddAsterSagaStore<TDbContext>(this IServiceCollection services, Action<AsterSagaStoreOptions> configure) where TDbContext : DbContext; }
namespace Aster.Messaging.Persistence;
public interface ISagaCleanupStore { Task<int> DeleteCompletedSagasOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default); }
```
- Bảng `messaging.SagaStates`: `SagaName nvarchar(200)`, `CorrelationId nvarchar(128)`, `CurrentState nvarchar(128)`, `Data nvarchar(max)`, `CreatedAtUtc datetime2 DEFAULT SYSUTCDATETIME()`, `UpdatedAtUtc datetime2`, `CompletedAtUtc datetime2 NULL`, `Version rowversion` (concurrency token). PK `PK_SagaStates (SagaName, CorrelationId)`; index `IX_SagaStates_Completed (CompletedAtUtc) WHERE CompletedAtUtc IS NOT NULL`.
- Migration mới `AddSagaStates` trong `AsterMessagingSchemaDbContext` (sinh bằng design project như Pha 5; cùng quy tắc per-TFM của ADR-016). `AsterMessagingSchemaDbContext` map thêm entity.
- Store EF: dùng `TDbContext` của scope (cùng transaction inbox nếu có); `Load` = tracked query; `Insert/Update` ⇒ serialize `Data` (System.Text.Json Web; > 1 MiB UTF-8 ⇒ `SagaDataTooLargeException : MessagingException` — public, namespace `Aster.Messaging.Sagas`, Permanent; áp cho cả InMemory store) ⇒ `SaveChangesAsync`. `DbUpdateConcurrencyException` ⇒ `SagaConcurrencyException`; unique violation trên `PK_SagaStates` (qua `IDbUniqueViolationClassifier`) ⇒ `SagaConcurrencyException`; khác ⇒ ném nguyên.
- Start validation: saga trong `Sagas` có inbox ⇒ `AddAsterInbox<TOther>` phải cùng `TDbContext` ⇒ khác ⇒ lỗi cấu hình (để state + inbox + outbox cùng một transaction). `TDbContext` không map `SagaStateEntity` ⇒ lỗi start.
- SqlServer cleanup store implement `ISagaCleanupStore` (`DELETE TOP (@n) … WHERE CompletedAtUtc < DATEADD(ms,-@age,SYSUTCDATETIME())`).

### 4.4 Replay tooling
`IOutboxAdmin.Replay` + `IDeadLetterAdmin.Requeue`; sample ModularMonolith thêm lệnh `--outbox-dead-letters`, `--outbox-replay <id>`, `--dlq-requeue <endpoint> <n>` (đọc cấu hình như hiện tại). Không có CLI package riêng.

### 4.5 Source generator đăng ký consumer
**Không làm** (ADR-022): đăng ký consumer/contract chỉ reflection lúc startup, không ảnh hưởng hot path; Messaging runtime vẫn dùng `MakeGenericType` ⇒ AOT không hỗ trợ cho Messaging v1 (Known limitation, `RequiresDynamicCode` trên `AddAsterMessaging`).

---

## 5. Hiệu năng & source generator (ADR-022)

### 5.1 Mediator hot path (không đổi public API)
- `RequestDispatcher<TReq,TResp>`:
  - 0 behavior: như hiện tại (không closure).
  - N ≥ 1: **một** `PipelineInvocation<TReq,TResp>` mỗi lần gọi (field readonly: request, `IServiceProvider`, ct, `Type[] behaviorTypes`, handlerType) với các method tầng `Next1()…Next16()` (mỗi method gọi `Invoke(k)`); delegate `RequestHandlerDelegate<TResp>` cho tầng k tạo **lười** khi tầng k−1 đang chạy (`new(inv.NextK)`). N > 16 ⇒ tầng > 16 dùng frame object (`PipelineFrame`, 1 object + 1 delegate) — đúng nhưng ít tối ưu.
  - Tính đúng: mỗi tầng có delegate riêng ⇒ behavior gọi `next()` **nhiều lần** chạy lại phần trong từ đúng tầng; gọi đồng thời an toàn (state bất biến); không gọi `next()` ⇒ short-circuit. **Cấm** pool object (rủi ro dùng sau khi trả, rò dữ liệu giữa request).
  - Cấp phát/lần (ngoài handler/behavior/Task): trước 2 + 2N, sau 1 + N.
- `Mediator.Send`/`Publish` **giữ nguyên `async`** (R1/B4: ExecutionContext/`AsyncLocal`/`Activity.Current` do behavior đồng bộ đặt không được rò ra caller). Chỉ tối ưu bên trong dispatcher.
- `MediatorDispatchCache`: sau khi build, thay `Lazy<>` bằng giá trị trực tiếp (`ConcurrentDictionary<Key, RequestDispatcherBase>`; build lần đầu vẫn qua `Lazy` tạm để giữ "đúng 1 lần"; `WrapperBuildCount` giữ ngữ nghĩa). Key là `readonly record struct DispatchKey(Type Request, Type Response)`.
- Notification Sequential: fast-path khi Task trả về đã hoàn tất đồng bộ (không tạo state machine cho tới handler bất đồng bộ đầu tiên).
- Bằng chứng: benchmark trước/sau (`MemoryDiagnoser`) trong báo cáo; test hành vi bắt buộc (test-plan §5.1).

### 5.2 Mapping — inline map lồng (không đổi public API)
- Lúc `BuildMapper()`: dựng đồ thị map (S,D)→(S',D') từ plan; tính SCC (Tarjan). Map nằm trong SCC có chu trình (kể cả tự tham chiếu) ⇒ **không inline** (giữ `Invoke(slot.Delegate)`).
- Map không đệ quy ⇒ inline biểu thức body của map con vào cha: thay `Invoke(slot, src, depth+1)` bằng `Block` gồm biến tạm src, kiểm tra null như cũ, **kiểm tra depth như cũ** (`CheckDepthAndStack(depth+1, max, …)` khi `depth+1 > 0`) rồi body con với `depth+1`. Ngân sách: tổng node inline mỗi map gốc ≤ 2000 (`internal const InlineNodeBudget`), độ sâu inline ≤ 8; vượt ⇒ fallback slot. Phần tử collection: inline trong vòng lặp như trên.
- Ngữ nghĩa giữ nguyên: thứ tự gán, ctor, null, exception type + message (kể cả "Maximum mapping depth (N) exceeded"), `CompileCounter` không tăng sau build, collection duyệt 1 lần.
- `internal` switch `MappingConfiguration.InlineNestedMaps = true` (internal, cho test so sánh; không public).

### 5.3 `Aster.Mediator.SourceGenerator`
**Kích hoạt:** project tham chiếu cả `Aster.Mediator` (phát hiện `Aster.Mediator.IRequestHandler`2` trong compilation) và package generator.
**Sinh ra** (file `AsterMediator.g.cs`, `// <auto-generated/>`, `#nullable enable`, chỉ `global::`-qualified, C# 10 an toàn):
```csharp
[assembly: global::Aster.Mediator.AsterGeneratedMediatorModuleAttribute(typeof(global::Aster.Mediator.Generated.AsterMediatorModule_<AssemblyHash>))]
namespace Aster.Mediator.Generated {
  [global::System.CodeDom.Compiler.GeneratedCode("Aster.Mediator.SourceGenerator", "<ver>")]
  internal sealed class AsterMediatorModule_<AssemblyHash> : global::Aster.Mediator.IAsterGeneratedMediatorModule {
    public int ContractVersion => 1;
    public void Register(global::Aster.Mediator.AsterGeneratedMediatorRegistrar r) {
      r.AddRequestHandler<global::A.CreateOrder, global::System.Guid, global::A.CreateOrderHandler>();
      r.AddNotificationHandler<global::A.OrderCreated, global::A.EmailHandler>();   // thứ tự = Type.FullName ordinal
    } } }
```
**Public API mới trong `Aster.Mediator`** (`[EditorBrowsable(Never)]`, XML "for generated code"):
```csharp
[AttributeUsage(AttributeTargets.Assembly, AllowMultiple = false)]
public sealed class AsterGeneratedMediatorModuleAttribute(Type moduleType) : Attribute { public Type ModuleType { get; } }
public interface IAsterGeneratedMediatorModule { int ContractVersion { get; } void Register(AsterGeneratedMediatorRegistrar registrar); }
public sealed class AsterGeneratedMediatorRegistrar   // ctor internal
{   public void AddRequestHandler<TRequest, TResponse, THandler>() where TRequest : IRequest<TResponse> where THandler : class, IRequestHandler<TRequest, TResponse>;
    public void AddNotificationHandler<TNotification, THandler>() where TNotification : INotification where THandler : class, INotificationHandler<TNotification>; }
public sealed class AsterMediatorOptions { /* … */ public bool UseGeneratedRegistrations { get; set; } = true; }
```
**Cắm vào runtime:** `ScanAssemblies` với mỗi assembly: `UseGeneratedRegistrations && attribute có && ContractVersion == 1` ⇒ dùng module (không `GetTypes()`), registrar ghi **đúng** cùng cấu trúc (`requestHandlers`, `notificationHandlers` theo thứ tự, `handlerConcreteTypes`) và lưu factory `Func<Type[], RequestDispatcherBase>` = `static b => new RequestDispatcher<TReq,TResp>(typeof(THandler), b)` ⇒ cache dùng factory thay `MakeGenericType/Activator`. Notification: factory `new NotificationInvoker<TNotification>(typeof(THandler))`. `ContractVersion` khác ⇒ fallback reflection + log? (Mediator không có logger) ⇒ fallback im lặng có tài liệu. Trùng handler xuyên assembly ⇒ vẫn `InvalidOperationException` như cũ.
**Tập handler:** class không abstract, không generic-definition, không chứa type parameter mở, implement `IRequestHandler<,>`/`INotificationHandler<>` (cùng điều kiện runtime). Handler cho notification đa giao diện: generator phát `AddNotificationHandler` cho **mỗi** `INotificationHandler<T>` khai báo, sắp `T` theo FullName ordinal (giống runtime); runtime chọn "most specific" như cũ khi build dispatcher.
**Không phát module (fallback reflection cho cả assembly) + diagnostic Info** khi: có handler không truy cập được từ code sinh (private/protected nested), hoặc type do generator khác tạo (không thấy được — không phát hiện được ⇒ doc: tắt `UseGeneratedRegistrations` nếu handler sinh bởi SG khác).
**Diagnostics (ASTER1xxx):**
| ID | Mức | Khi |
|---|---|---|
| ASTER1001 | Error | 2 handler cùng `(TReq,TResp)` trong một assembly |
| ASTER1002 | Info | Handler không truy cập được ⇒ assembly dùng reflection |
| ASTER1003 | Warning | Open generic handler bị bỏ qua (giống runtime) |
| ASTER1004 | Warning | Project tham chiếu generator nhưng không tham chiếu `Aster.Mediator` |
**Thứ tự (R1/Q3):** generator phát lệnh `Add…` theo thứ tự bất kỳ (tất định theo vị trí khai báo); **registrar runtime** gom handler của assembly rồi sắp theo `typeof(THandler).FullName` thật (ordinal) — đúng thuật toán scan reflection, generator không tự tính FullName. Parity test bắt buộc với kiểu lồng, generic đóng, global namespace, tên chỉ khác hoa/thường.
**AOT/trimming:** khi mọi assembly dùng module và chỉ có behavior closed ⇒ không `MakeGenericType`. `AddOpenBehavior` giữ `[RequiresDynamicCode]`/`[RequiresUnreferencedCode]` (thêm annotation, IsAotCompatible không bật cho cả package v1 — `IsTrimmable=true`, `IsAotCompatible=true` chỉ sau khi analyzer sạch; nếu không sạch ⇒ ghi Known limitation).

### 5.4 `Aster.Mapping.SourceGenerator`
**Khai báo (public API mới trong `Aster.Mapping`):**
```csharp
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class GenerateMappingsAttribute : Attribute { public int MaxDepth { get; set; } = 64; }       // 1..1024
[AttributeUsage(AttributeTargets.Method, AllowMultiple = true)]
public sealed class MapMemberAttribute(string sourceMember, string destinationMember) : Attribute { public string SourceMember { get; } public string DestinationMember { get; } }
[AttributeUsage(AttributeTargets.Method, AllowMultiple = true)]
public sealed class IgnoreMemberAttribute(string destinationMember) : Attribute { public string DestinationMember { get; } }
public delegate TDestination GeneratedMapFunc<in TSource, out TDestination>(TSource source, int depth, int maxDepth);
public delegate TDestination GeneratedMapIntoFunc<in TSource, TDestination>(TSource source, TDestination destination, int depth, int maxDepth);
public sealed class MappingConfiguration { /* … */
    [EditorBrowsable(Never)] public MappingConfiguration AddGeneratedMap<TSource, TDestination>(GeneratedMapFunc<TSource, TDestination> map, GeneratedMapIntoFunc<TSource, TDestination>? mapInto); }
[EditorBrowsable(Never)] public static class GeneratedMappingSupport
{   public static void CheckDepth(int depth, int maxDepth);                 // cùng message/exception với runtime + EnsureSufficientExecutionStack
    public static MappingException NullToNonNullable(string sourceType, string destinationType, string member);
    public static MappingException UndefinedEnumValue(string enumType);     // message không chứa giá trị
    public static MappingException InvalidEnumName(string enumType); }      // message không chứa input
```
**Người dùng viết:**
```csharp
[GenerateMappings]
public static partial class OrderMappings
{   [MapMember(nameof(Order.Name), nameof(OrderResponse.CustomerName))] [IgnoreMember(nameof(OrderResponse.Internal))]
    public static partial OrderResponse ToResponse(Order source);
    public static partial void ToResponse(Order source, OrderResponse destination);   // tuỳ chọn: map vào instance có sẵn
    public static partial LineDto ToDto(Line source); }
// AddAsterMapping(c => OrderMappings.RegisterAsterMappings(c));
```
**Generator sinh:** thân partial method (gọi private `__Map_<n>(src, 0, MaxDepth)`), các private `__Map_<n>(S s, int depth, int maxDepth)` / `__MapInto_<n>`, và `public static void RegisterAsterMappings(global::Aster.Mapping.MappingConfiguration configuration)` gọi `AddGeneratedMap` cho từng cặp với lambda static chuyển `depth/maxDepth`. Không reflection, không expression tree.
**Quy tắc = runtime** (`tech-design.md` §3.2–3.4 + §8.2): property public có setter public/`init` hoặc tham số ctor; ctor không tham số ưu tiên, không có thì ctor public nhiều tham số nhất khớp hết; khớp tên exact trước, rồi ignore-case, mơ hồ ⇒ lỗi; `required` không được Ignore; bảng số lossless; enum theo tên exact (`switch`), `[Flags]` ⇒ lỗi; enum→string `nameof`-switch; string→enum `switch` ordinal; `T?→T` null ⇒ `MappingException`; collection đích theo danh sách cho phép, tạo mới, duyệt 1 lần; phần tử null theo quy tắc; complex member cần partial method khác trong **cùng class** cho cặp đó ⇒ gọi `__Map_k(x, depth+1, maxDepth)` sau `CheckDepth`. `MapMember` chỉ chấp nhận **tên member trực tiếp** (không biểu thức). Converter tuỳ chỉnh, `ReverseMap`, `MapFrom` biểu thức ⇒ **không hỗ trợ** ở SG v1 (dùng runtime).
**Runtime tích hợp:** `AddGeneratedMap` đăng ký `(S,D)` như một map đã cấu hình: trùng với `CreateMap`/`AddGeneratedMap` khác ⇒ lỗi cấu hình gom; converter `(S,D)` vẫn ưu tiên top-level như cũ; map runtime có member `S→D` ⇒ map lồng gọi delegate generated (qua slot, truyền `depth+1`, `MaxDepth` của runtime). `Map(src, dest)` cần `mapInto` ⇒ null ⇒ `MappingException("…does not support mapping into an existing destination…")`. Validate `BuildMapper` coi map generated là hợp lệ (generator đã validate).
**Diagnostics (ASTER2xxx):**
| ID | Mức | Khi |
|---|---|---|
| ASTER2001 | Error | Destination member chưa map (≡ runtime "is not mapped") |
| ASTER2002 | Error | Không có quy tắc chuyển kiểu (numeric thu hẹp, enum↔số, …) |
| ASTER2003 | Error | Complex member không có partial method cho cặp kiểu |
| ASTER2004 | Error | Tên member trong `MapMember`/`IgnoreMember` không tồn tại |
| ASTER2005 | Error | Khớp tên mơ hồ |
| ASTER2006 | Error | Không chọn được constructor / Ignore tham số ctor bắt buộc hoặc `required` |
| ASTER2007 | Error | Enum đích thiếu tên của enum nguồn / `[Flags]` |
| ASTER2008 | Error | Chữ ký partial method không hợp lệ (không static, generic, ≠1 tham số …) hoặc class không `static partial` |
| ASTER2009 | Error | Hai partial method cùng cặp `(S,D)` cùng loại |
| ASTER2010 | Warning | `MaxDepth` ngoài 1..1024 (kẹp về 64) |

### 5.5 Benchmark so sánh (`Aster.Benchmarks.Comparison`)
- Kịch bản (giống nhau giữa thư viện, cùng DI `ServiceCollection`, `Transient` handler): Mediator `Send` 0 behavior, 2 behavior, `Publish` 2 handler — ASTER runtime, ASTER generated, MediatR 12.5.0, Mediator 3.0.2; Mapping DTO phẳng 10 property, lồng 3 tầng + list 10 phần tử — ASTER runtime, ASTER inline, ASTER generated, AutoMapper 14.0.0, Mapperly 4.3.1, viết tay (baseline).
- `[MemoryDiagnoser]`, job mặc định cho báo cáo; `--job short` cho CI smoke. Benchmark kiểm tra **parity kết quả** ở `[GlobalSetup]` (kết quả các thư viện bằng nhau; khác ⇒ throw).
- Báo cáo `docs/benchmarks/report-<yyyy-mm-dd>.md` (định dạng §6.7).

---

## 6. Pha 9 — Hardening 1.0 (ADR-023)

### 6.1 API baseline
- Version `1.0.0-rc.1` (`Directory.Build.props`).
- Mọi `PublicAPI.Unshipped.txt` ⇒ chuyển vào `PublicAPI.Shipped.txt`; Unshipped còn `#nullable enable`. Thay đổi sau đó vào Unshipped và cần review.
- `EnablePackageValidation=true` giữ (kiểm tương thích giữa TFM trong gói). `PackageValidationBaselineVersion` **chưa đặt** (không có gói gốc trên feed). `docs/release/release-process.md` ghi bước: sau publish đầu tiên đặt `PackageValidationBaselineVersion=1.0.0` cho mọi package.
- `docs/api/api-review-checklist.md`: naming, `CancellationToken` cuối & mặc định, `Task` vs `ValueTask`, nullable, không lộ kiểu bên thứ ba ngoài adapter, exception/XML doc `<exception>`, options validate, `EditorBrowsable(Never)` cho API generated, không claim exactly-once, mọi public type có XML doc, sealed mặc định.
- Architecture test: `PublicApiShippedBaselineTests` — Unshipped chỉ chứa `#nullable enable` khi `Version` không có hậu tố `-preview`.
- **Coordinator ruling R5-1 (01/12):** §R1 (NIT17) > §6 ⇒ `PublicApiShippedBaselineTests` chỉ enforce khi assembly metadata `AsterReleaseBuild == "true"` **và** `Version` không chứa `-preview`; ngoài ra return sớm để API mới cho `rc.2` được vào `PublicAPI.Unshipped.txt` mà CI thường vẫn xanh.

### 6.2 SBOM (local)
- `eng/scripts/sbom.ps1`: `dotnet pack -c Release -o artifacts` ⇒ `dotnet tool run sbom-tool generate -b artifacts -bc . -pn ASTER -pv <Version> -ps "ASTER contributors" -nsb https://aster.invalid/sbom -V Warning` ⇒ `artifacts/_manifest/spdx_2.2/manifest.spdx.json`. Namespace base dùng domain `.invalid` (không gắn danh tính thật; cập nhật khi có domain).
- Report license phụ thuộc: `eng/scripts/licenses.ps1` đọc `project.assets.json` ⇒ `artifacts/THIRD-PARTY-LICENSES.md` (id, version, license expression từ nuspec). Không mạng.

### 6.3 Ký package (chỉ placeholder)
- `.github/workflows/sign.yml` (`workflow_call` + `workflow_dispatch`): tải artifact, bước `dotnet nuget sign` **bị comment** kèm hướng dẫn; tham chiếu secret theo tên `${{ secrets.ASTER_SIGNING_CERT_BASE64 }}`, `${{ secrets.ASTER_SIGNING_CERT_PASSWORD }}` (không giá trị); `if: false` ở bước ký thật. `permissions: contents: read`.
- `docs/release/signing.md`: lựa chọn (author signing với chứng chỉ code-signing, hoặc repository signing của nuget.org), không commit chứng chỉ.

### 6.4 Release workflow
- `.github/workflows/release.yml`: chỉ `workflow_dispatch` (input `version`, `dry_run: true` mặc định); job `build-test-pack` (matrix ubuntu, net8/10/11, chạy unit + architecture + contract; integration cần Docker chạy trên ubuntu) ⇒ job `sbom` ⇒ job `sign` (gọi `sign.yml`) ⇒ job `publish` có `environment: nuget-release` (reviewer bắt buộc cấu hình ở GitHub), `if: ${{ !inputs.dry_run }}`, dùng `${{ secrets.NUGET_API_KEY }}` theo tên, `--skip-duplicate`. `permissions` tối thiểu; pin action theo SHA commit (ghi chú thay bằng SHA thật khi bật). Không chạy được ở local ⇒ lint bằng `actionlint` nếu có.
- CI hiện có thêm: job `generators` (build + test generator), không publish.

### 6.5 Docs site (DocFX)
```
docs/site/docfx.json        # metadata từ src/**/*.csproj (trừ SourceGenerator), net10.0; build ra docs/site/_site (gitignore)
docs/site/index.md, toc.yml
docs/site/articles/{getting-started,mediator,mapping,source-generators,messaging,transports-rabbitmq,transports-kafka,
                     outbox-inbox,retry-redelivery-dlq,request-reply,sagas,observability,health-checks,security,delivery-semantics,
                     migration-guide,support-policy,known-limitations}.md
```
- Build local: `dotnet tool run docfx docs/site/docfx.json --warningsAsErrors` (link hỏng = lỗi). `_site` không commit.

### 6.6 Tài liệu bắt buộc
- `docs/site/articles/migration-guide.md`: từ `0.1.0-preview.1` ⇒ `1.0.0-rc.1` (thêm member `ITransportCapabilities`, constructor mới `TransportMessage`, hành vi mặc định không đổi, migration `AddSagaStates`), và từ MediatR/AutoMapper (bảng tương ứng API, khác biệt: không scan mọi assembly, mapping không flatten, numeric lossless…) — không sao chép code của họ.
- `docs/security/security-review-checklist.md`: secret (URI, SASL, cert password), log/telemetry privacy, deserialization allow-list, body size, header limits, reply-to validation, tenant ≠ authorization, DLQ admin chỉ endpoint trong topology, SQL tham số hoá, quyền tối thiểu RabbitMQ (configure/write/read theo prefix `aster.` + endpoint) và Kafka ACL (Describe/Create topic, Read group prefix, Write topic), supply chain (CPM, audit, SBOM).
- `docs/site/articles/support-policy.md`: TFM (net10 khuyến nghị, net11 STS, net8 compatibility-only), SemVer, hỗ trợ bản minor mới nhất của major hiện tại, báo lỗ hổng qua `SECURITY.md` (tạo mới, kênh private advisory GitHub).
- README: cập nhật bảng package, trạng thái, Known limitations (bỏ #1, #6; thêm: Kafka không delayed redelivery/request-reply; RabbitMQ Inspect DLQ đổi thứ tự; jitter không áp cho redelivery broker; Messaging không AOT; generator cần Roslyn 4.14; không có payload-logging opt-in).

### 6.7 Định dạng báo cáo benchmark
```
# Benchmark report <date>
## Environment   BenchmarkDotNet x.y.z; OS; CPU (model, cores, freq); RAM; .NET SDK; runtime(s); JIT/GC mode; job (warmup/iteration counts); power plan; machine idle note
## Versions      ASTER commit SHA; MediatR 12.5.0; AutoMapper 14.0.0; Mediator 3.0.2; Riok.Mapperly 4.3.1
## Results       bảng BDN gốc (Mean, Error, StdDev, Ratio, Allocated) — không làm tròn lại
## Before/after  Mediator hot path & Mapping inline: bảng so với commit trước
## Interpretation chỉ nêu điều dữ liệu chứng minh; ghi rõ giới hạn (một máy, micro-benchmark, không I/O)
## Reproduce     lệnh chính xác
```
Không đưa con số vào README; README link tới báo cáo.

---

## 7. Rủi ro, failure mode, điểm Gate 2

| # | Rủi ro / failure mode | Giảm thiểu | Test bắt buộc |
|---|---|---|---|
| R1 | Redelivery publish confirm nhưng crash trước ACK ⇒ hai bản | At-least-once có tài liệu; inbox | RabbitMQ `Redelivery_CrashAfterScheduleBeforeAck_Duplicate_InboxSuppresses` |
| R2 | Quorum at-least-once dead-letter từ retry queue không chạy nếu thiếu `reject-publish` | args cố định §2.3 | `Redelivery_RetryQueueArgs_Exact` |
| R3 | Retry tức thì giữ prefetch/partition lâu | Trần 10 lần / 30 s | Validate config tests |
| R4 | Retry + inbox: scope cũ giữ tracked entity | Scope mới mỗi attempt | `Retry_EachAttemptNewScope_InboxRolledBack` (SQL) |
| R5 | Kafka rebalance khi đang xử lý ⇒ commit sai | Chờ in-flight trên revoke, chỉ store offset sau xong | `Kafka_Rebalance_NoOffsetCommittedForUnfinished` |
| R6 | Kafka DLQ produce lỗi ⇒ hot loop | Pause partition + backoff, không chạy lại handler | `Kafka_DeadLetterProduceFails_NoHandlerReinvocation` |
| R7 | Pipeline Mediator mới sai khi behavior gọi `next` 2 lần / song song | delegate riêng mỗi tầng | test §5.1 |
| R8 | Inline Mapping đổi message/thứ tự | SCC + parity snapshot | Mapping full suite chạy với inline on/off |
| R9 | Generated ≠ runtime (thứ tự notification, FullName) | Parity suite | `Parity_*` |
| R10 | SG khác sinh handler ⇒ module thiếu | `UseGeneratedRegistrations=false` + doc | test opt-out |
| R11 | reply-to giả mạo ⇒ confused deputy | Regex `aster.reply.<32hex>` | `Respond_ForeignReplyTo_Throws` |
| R12 | Probe SQL #6 lộ tên server | Message cố định | `DatabaseTarget_Probe_NoNamesInError` |
| R13 | AutoMapper 14 advisory ⇒ build fail | Suppress cục bộ (A13) | CI build Comparison |
| R14 | `ITransportCapabilities` thêm member phá implementer ngoài | Chưa Shipped; CHANGELOG | — |
| R15 | Saga lost update | rowversion + retry | `Saga_ConcurrentEvents_NoLostUpdate` |

**Gate 2 (hands-off: tự chốt, ghi Decision Log):** không có quyết định nghiệp vụ nào cần người dùng; mọi mặc định ghi ở PRD §3.

---

## R1. [revise] Phản biện Plan vòng 1 — **ghi đè các mục tương ứng ở trên**

Nguồn: [plan-review-p6-p9-r1.md](plan-review-p6-p9-r1.md). Mọi BLOCKER (B1–B9) và P1 (Q1.1–Q6) **chấp nhận**. Tương thích hợp đồng Pha 3–5: chỉ thêm member/ctor overload; hành vi mặc định không đổi (trừ 2 làm rõ Mapping ở R1.9 — ghi CHANGELOG "Changed").

### R1.1 DLQ requeue/inspect RabbitMQ (B1)
Đã sửa trực tiếp ở §2.5: mọi publish của admin đi qua **default exchange** với `mandatory=true` + confirm; return/nack/timeout ⇒ `BasicNack(requeue:true)` bản gốc (không ack), dừng. Không còn phụ thuộc `aster.redelivery`.

### R1.2 Request/reply — response có đệm (B2), recovery reply endpoint (B3), cách mang reply-to (NIT8, NIT14)
- **Đệm response (B2):** `ConsumeContext.Respond(resp, ct)` validate ngay (reply address hợp lệ, `[AsterMessage]`, serialize, giới hạn envelope — lỗi ném cho consumer) rồi **ghi vào bộ đệm của attempt hiện tại**, không gửi. Runtime gửi bộ đệm **sau khi toàn bộ pipeline middleware (gồm inbox commit) hoàn tất thành công và trước khi return (ACK)**. Attempt lỗi ⇒ bộ đệm bị bỏ (retry không gửi trùng). Gửi lỗi / `Routed=false` / `!Confirmed` ⇒ log Warning 2703 (transport, endpoint, request MessageId, mã lỗi) + counter `aster.messaging.request.reply_failures` ⇒ **không** làm fail message (ACK bình thường; bên gọi sẽ timeout). Crash sau khi gửi trước ACK ⇒ redelivery ⇒ response gửi lại ⇒ bên gọi coi là late.
- **Recovery (B3):** endpoint `Temporary` trên RabbitMQ được **khai báo lại (idempotent) trước khi gắn lại consumer trong mọi đường phục hồi** (connection recovered, channel shutdown, consumer cancelled bởi broker). `AutomaticRecovery=false`: mất kết nối ⇒ transport Faulted (Pha 4) ⇒ `GetResponse` ném ngay `TransportUnavailableException` (không chờ timeout), pending đang chờ bị fault cùng exception. Pending đã gửi trước khi mất queue sẽ timeout (doc). Health: reply consumer chưa gắn ⇒ `Degraded` (`"reply-endpoint-detached"`).
- **Reply-to tách khỏi headers (NIT8):** `TransportMessage` thêm `public string? ReplyTo { get; init; }` và `public string? InReplyTo { get; init; }`. Transport đọc header wire `aster-reply-to`/`aster-in-reply-to` vào hai property này và **xoá** chúng khỏi `Envelope.Headers` phía nhận. Phía gửi vẫn do runtime đặt qua đường nội bộ (user không đặt được). `ConsumeContext` không lộ giá trị.
- `RequestOptions.Timeout` validate 1s..5min ⇒ `ArgumentOutOfRangeException` (NIT14).
- Timeout dùng `new CancellationTokenSource(timeout, timeProvider)` (Q2.1); `TimeProvider` lấy từ DI (mặc định `TimeProvider.System`).

### R1.3 Mediator giữ `async` (B4)
Đã sửa ở §5.1. Tối ưu chỉ trong `RequestDispatcher`/`NotificationDispatcher`/cache.

### R1.4 Retry lồng nhau và budget (B5, NIT1, NIT2, NIT3)
- `AsterMessagingBuilder.MaxRetryBudget { get; set; } = TimeSpan.FromMinutes(15)` (1min..25min). Validate tĩnh cho `RetryPolicyOptions`: `MaxAttempts × (AttemptTimeout ?? 0) + Σ_{k=1}^{MaxAttempts−1} min(MaxDelay, Initial·Factor^(k−1))·(1+Jitter) ≤ MaxRetryBudget` ⇒ ngược lại lỗi cấu hình. Runtime cưỡng chế cho cả `IRetryPolicy` tuỳ chỉnh: nếu `elapsed(từ attempt 1) + nextDelay > MaxRetryBudget` ⇒ dừng retry (coi như hết retry ⇒ bước 7).
- Doc: RabbitMQ `consumer_timeout` (mặc định 30 phút) đóng channel khi message chưa ack quá lâu ⇒ budget mặc định 15 phút nằm dưới ngưỡng.
- **EF retrying strategy:** `AsterPersistenceValidationHostedService` khi start: với mỗi `AddAsterInbox<TDb>` có consumer mà endpoint `MaxAttempts > 1` và `db.Database.CreateExecutionStrategy().RetriesOnFailure == true` ⇒ log Warning 3005 "effective attempts = MaxAttempts × (1 + provider retries)". Không fail (inbox Pha 5 cần execution strategy). Doc bảng nhân lần thử.
- NIT1: OCE của **stop token** trong `ScheduleRedelivery` ⇒ abandon (ném lại OCE), không dead-letter.
- NIT2: attempt ≥ 2 **deserialize lại** từ `Envelope.Body` (consumer có thể đã sửa object). `AttemptTimeout` chỉ dùng linked CTS, không `Task.WhenAny`.
- NIT3: doc khuyến nghị nhiều interval tăng dần để tránh thundering herd (không jitter phía broker).

### R1.5 Kafka DLQ — phân loại lỗi produce (B6), các điểm Kafka khác (NIT5, NIT10–12, Q1.6, Q2.3)
**Phân loại lỗi produce bản DLQ** (`KafkaErrorMapper.ClassifyDeadLetterProduce(Error)` internal thuần):

| Lớp | Mã (`ErrorCode`) | Hành vi |
|---|---|---|
| Tạm thời | `Local_Transport`, `Local_AllBrokersDown`, `Local_MsgTimedOut`, `Local_QueueFull`, `NotEnoughReplicas`, `NotEnoughReplicasAfterAppend`, `LeaderNotAvailable`, `NotLeaderForPartition`, `RequestTimedOut`, `NetworkException`, `UnknownTopicOrPart` khi `CreateTopics=true` (tạo lại topic rồi thử) | Pause partition, không store offset, backoff 1s→30s, thử lại bản đầy đủ |
| Không retry được | `MsgSizeTooLarge`, `Local_MsgSizeTooLarge`, `RecordListTooLarge`, `InvalidRecord`, `CorruptMessage`, `TopicAuthorizationFailed`, `ClusterAuthorizationFailed`, `UnknownTopicOrPart` khi `CreateTopics=false`, và mọi mã khác | Gửi **bản rút gọn**: body rỗng, giữ header ASTER + `aster-dlq-body-dropped=true` + `aster-original-topic/partition/offset` ⇒ `Persisted` ⇒ store offset |
| Bản rút gọn cũng lỗi không retry được | (như trên) | **Không** store offset; partition giữ pause; health `Unhealthy` (`"dead-letter-blocked"`); log Error 2420 (message cố định + mã lỗi); thử lại với backoff trần 5 phút |
- **Đánh đổi đã chọn:** ưu tiên **liveness** của partition khi lỗi do kích thước/định dạng (body vẫn tra được trong topic gốc theo offset cho tới khi hết retention — doc), và ưu tiên **không mất** (chặn partition) khi lỗi quyền/cấu hình.
- `AsterHeaders.DeadLetterBodyDropped = "aster-dlq-body-dropped"`.
- **NIT5:** group admin = `ConsumerGroupPrefix + "aster.dlq-admin." + endpoint`. `Inspect` dùng `Assign` + `QueryWatermarkOffsets` (không group, không commit).
- **NIT10:** deny-list `ClientProperties` thêm `partition.assignment.strategy`, `group.instance.id`, `ssl.key.pem`, `ssl.certificate.pem`, `ssl_key`, `plugin.library.paths`, `allow.auto.create.topics`, `auto.offset.reset`. Sửa §3.1: password lấy từ provider một lần lúc `Start` và **chỉ** nằm trong đối tượng config librdkafka private trong bộ nhớ (cần để tạo lại client sau lỗi fatal); không serialize/log/ToString.
- **NIT11:** `auto.offset.reset=earliest` cố định (doc: endpoint mới đọc từ đầu topic contract — dùng retention/topic mới nếu không muốn). Mỗi lần assign có `epoch` (bộ đếm tăng); kết quả handler chỉ `StoreOffset` nếu epoch của partition chưa đổi (sau revoke/lost ⇒ bỏ).
- **NIT12:** kiểm topic cho `Send` dùng `AdminClient.DescribeTopicsAsync` (bất đồng bộ, timeout 2 s, huỷ theo ct); cache dương 5 phút, **cache âm 1 s**; timeout ⇒ `TransportUnavailableException`. `ConsumerGroupPrefix == null` ⇒ log Warning 2412 lúc start.
- **Q1.6:** `internal static class KafkaLogFilter { static (LogLevel, string)? Format(LogMessage m); }` và `KafkaErrorMapper.ToException(Error e)` là hàm thuần, unit test bằng `LogMessage`/`Error` tổng hợp.
- **Q2.3 port nội bộ:** `internal interface IKafkaConsumerPort`, `IKafkaProducerPort`, `IKafkaAdminPort` (bọc tối thiểu Confluent API dùng tới) + adapter thật + fake trong test. `PartitionWorker` (state machine: idle/processing/paused/blocked, epoch) unit test với fake port + `FakeTimeProvider`.
- **Q2.3 hook broker thật** (bổ sung §3.7): `KafkaTestHooks { Func<TransportMessage,Task>? AfterHandlerBeforeStoreOffset; Func<Task>? BeforeDeadLetterProduce; Action<int>? OnConnectAttempt; Action<KafkaRebalanceEvent>? OnRebalance; Action<IReadOnlyList<(string Topic,int Partition,long Offset)>>? OnOffsetsCommitted; bool SkipFinalCommit; }`, `internal Task CommitNow()`; `internal readonly record struct KafkaRebalanceEvent(string Kind /*assigned|revoked|lost*/, IReadOnlyList<(string Topic,int Partition)> Partitions)`.
- **Provision chờ leader:** sau `CreateTopics`, poll `DescribeTopicsAsync` tới khi mọi partition có leader (timeout 30 s ⇒ `TransportUnavailableException`).

### R1.6 Cardinality metric (B7)
- Giá trị tag (không chỉ key) phải thuộc tập hữu hạn:
  - `aster.endpoint.name`: endpoint trong topology; reply endpoint ⇒ hằng **`aster.reply`**.
  - `aster.message.type` / `messaging.destination.name` (contract): contract có trong registry ⇒ `name/vN`; ngược lại (message rejected, forged type) ⇒ **`_unknown`**.
  - `messaging.destination.name` cho send: endpoint thuộc topology hoặc `Destination` của request client ⇒ tên; khác ⇒ **`_other`**.
  - `error.type`: `FullName` nếu namespace bắt đầu `System.`/`Microsoft.`/`Aster.` hoặc assembly của type là assembly chứa consumer/handler/saga đã đăng ký; khác ⇒ **`_OTHER`**; cắt ≤ 256.
  - `outcome`, `kind`, `reason`, `messaging.operation.name`: enum hằng.
- Span vẫn được mang giá trị định danh (AC6.8 "không cardinality cao" chỉ áp cho **metric** — NIT9).
- NIT9: không đọc/ghi W3C baggage; `tracestate` > 512 ký tự ⇒ không propagate (bỏ).

### R1.7 Saga — tenant (B8), retry mặc định (NIT13, Q2.5)
- Bảng `messaging.SagaStates` thêm `TenantId nvarchar(128) NULL`. `SagaInstance` ctor thêm tham số cuối `string? tenantId` + property `TenantId`; `SagaContext.TenantId { get; }` (abstract). `SagaStateEntity.TenantId`.
- Instance mới: `TenantId = envelope.TenantId`. Load có instance: `!string.Equals(inst.TenantId, envelope.TenantId, Ordinal)` (null == null) ⇒ `MessageRejectedException("Saga tenant does not match.")` ⇒ dead-letter `rejected`, log Warning 3403 (không log giá trị tenant). **Đây là kiểm tra nhất quán metadata, không phải authorization** (XML doc + docs).
- PK giữ `(SagaName, CorrelationId)` (correlation phải duy nhất toàn cục cho mỗi saga; doc).
- NIT13: endpoint saga không đặt `Retry`/`RetryPolicy` tường minh ⇒ `MaxAttempts = max(DefaultRetry.MaxAttempts, 5)` (thay cho Warning 3402). Saga EF store mà consumer saga không nằm trong `AddAsterInbox` nào ⇒ Warning 3404. `UpdatedAtUtc` luôn đặt mỗi Insert/Update (= `SYSUTCDATETIME()` qua default/`HasDefaultValueSql` khi insert, giá trị `TimeProvider` khi update).
- Q2.5 seam: `internal SagaTestHooks { Func<int /*attempt*/, Task>? AfterLoad; Action? OnConcurrencyConflict; }` trên saga invoker.
- Event `StartsSaga` không có `InStates` tới khi instance đã tồn tại ⇒ unexpected ⇒ mặc định `Fault` ⇒ `SagaEventNotAllowedException` ⇒ DLQ (làm rõ).

### R1.8 Parity Mapping SG (B9, NIT15, NIT16, Q3)
- **Enum alias:** runtime và generator thống nhất "**tên khai báo đầu tiên theo thứ tự metadata thắng**". Runtime: các lookup enum→string, enum→enum duyệt field sắp theo `FieldInfo.MetadataToken` tăng dần (thay vì thứ tự `GetFields` không bảo đảm), `TryAdd` giữ tên đầu. Generator: thứ tự `GetMembers()` của `INamedTypeSymbol` (thứ tự khai báo nguồn = metadata), chỉ phát `case` cho giá trị đầu tiên.
- **So tên không phân biệt hoa thường = ASCII-only** (cả runtime và generator): hai tên khớp ignore-case chỉ khi chỉ khác nhau ở chữ cái `A–Z/a–z`; mọi ký tự non-ASCII phải trùng chính xác. Lý do: `OrdinalIgnoreCase` khác bảng case-folding giữa .NET Framework (host compiler VS) và .NET (runtime). Áp ở `MappingPlanner` (3 chỗ `OrdinalIgnoreCase`). Thay đổi hành vi Pha 2 cho tên non-ASCII (hiếm) ⇒ CHANGELOG.
- **NIT15 fingerprint:** `AddGeneratedMap<S,D>(GeneratedMapFunc<S,D> map, GeneratedMapIntoFunc<S,D>? mapInto, string fingerprint)` (chữ ký §5.4 đổi trước khi ship). Fingerprint `v1|<S>|<D>` với mỗi kiểu = danh sách member public đọc/ghi được (tên + FullName kiểu, sắp ordinal) và ctor được chọn. `BuildMapper` tính lại bằng reflection ⇒ khác ⇒ `MappingConfigurationException` "generated map for 'S -> D' is stale; rebuild". `GeneratedMappingSupport.ComputeFingerprint(Type source, Type destination)` public `[EditorBrowsable(Never)]`. MaxDepth: gọi qua `IMapper` ⇒ `MappingConfiguration.MaxDepth`; gọi trực tiếp partial ⇒ `GenerateMappings.MaxDepth` (doc; mặc định cả hai 64).
- **NIT16:** model của pipeline incremental là `record`/`readonly record struct` chỉ gồm `string`, số, enum, `EquatableArray<T>` (internal, value-equality); không chứa `ISymbol`, `Compilation`, `SyntaxNode`, `Location` (dùng `LocationInfo` tự định nghĩa). Test reflection.
- **Hash ổn định (Q3):** tên module = `AsterMediatorModule_` + 16 hex đầu của SHA-256(UTF-8 `AssemblyName`). Không dùng `string.GetHashCode`. Version trong `[GeneratedCode]` là version assembly generator; snapshot chuẩn hoá thành `<version>`.
- Mọi bước pipeline gắn `WithTrackingName("Aster.<Step>")`.

### R1.9 Đóng băng hành vi Pha 2 bị ảnh hưởng (làm rõ)
Hai thay đổi ở R1.8 (alias theo metadata order — trên thực tế trùng hành vi hiện tại; ignore-case ASCII-only) là **làm rõ** quy tắc Pha 2 chưa được đặc tả; test hiện có không đổi oracle. Ghi CHANGELOG "Changed".

### R1.10 Health outbox, cleanup, retention (NIT6, NIT7)
- `AddAsterOutbox` health: dùng snapshot của dispatcher (`StatisticsInterval`) nếu dispatcher chạy trong process; không có ⇒ gọi `GetStatistics` (bị giới hạn bởi `QueryTimeout`). `GetStatistics` SQL chỉ dùng **seek**: `Pending/Leased` trên filtered index claim (`Status < 2`), `DeadLettered` trên index `(Status, PublishedAtUtc)`; `TOP`-less `COUNT_BIG` có predicate `Status = 3` (seek). Không scan toàn bảng — test kiểm `SET STATISTICS XML` không có `Table Scan`/`Clustered Index Scan`. Doc: chỉ dùng cho **readiness**, không dùng cho liveness.
- NIT7: Warning 3201 dùng horizon = `max(2 × tổng interval redelivery lớn nhất, MessagingCleanupOptions.ReplayHorizon)` với `ReplayHorizon { get; set; } = TimeSpan.FromDays(3)` (thời gian vận hành dự kiến để replay/requeue DLQ). Doc: sau khi cleanup xoá saga completed, event muộn có `StartsSaga` sẽ khởi tạo lại saga.

### R1.11 Deadlock 1205 (Q2.4)
SqlServer store: `CancelScheduled`, `Replay`, mọi `Delete*` của cleanup chạy trong `internal ExecuteWithDeadlockRetry` — lỗi SQL **1205** ⇒ thử lại tối đa 3 lần (backoff 50/100/200 ms ± 50% jitter); hết ⇒ `MessagingException("The operation was chosen as a deadlock victim repeatedly.")` (không message SQL). Cleanup hosted service bắt exception này ⇒ log Warning 3202 ⇒ lần chạy sau. Kết quả `CancelScheduled` luôn đúng nghĩa (true ⇔ đã xoá).

### R1.12 Benchmark & hiệu năng (Q4)
- **AC-P1 đổi sang byte:** test hồi quy `MediatorAllocationBudgetTests` (net10.0, x64, `HandlerLifetime=Singleton`, behavior/handler singleton hoàn tất đồng bộ, warmup 1000, đo 10_000 lần bằng `GC.GetAllocatedBytesForCurrentThread`): `(bytes(N=2) − bytes(N=0)) / op ≤ 1×Inv + 2×Del` với `Inv = 56 B`, `Del = 64 B` ⇒ **≤ 184 B/op** (dung sai +10% ⇒ 202 B). Collection tuần tự. Trước tối ưu (closure) ước tính ~ 2×(32+64)+… — số thật lấy từ baseline.
- **Baseline chụp ở W0** (trước mọi lane perf): Coordinator chạy `eng/scripts/bench.ps1 -Project Aster.Benchmarks` ở SHA hiện tại ⇒ `artifacts/bench/baseline-<sha>/` (raw BDN `*-report-full.json`, `*.md`) — commit vào `docs/benchmarks/baseline-<sha>/` (chỉ markdown + json, không log).
- **Fairness (`[GlobalSetup]` Comparison):** mọi mediator dùng `ServiceCollection` + handler/behavior **Transient** (Mediator 3.0.2 cấu hình `ServiceLifetime = Transient`), một scope mỗi iteration-setup cho tất cả, behavior no-op có counter (assert số lần gọi sau setup), mapper/config build ngoài vùng đo; bảng "khác biệt ngữ nghĩa" (MediatR/Mediator không validate cấu hình như ASTER, Mapperly không MaxDepth…) trong báo cáo. Tránh va chạm: mỗi thư viện một namespace fixture riêng; kiểu của martinothamar Mediator chỉ ở `Comparison.MartinothamarMediator.*`; cấu hình `[assembly: MediatorOptions(Namespace = "Comparison.MartinothamarMediator.Generated")]`, fixture ASTER không implement interface `Mediator.*`.
- **Spike NuGetAudit** ở W0: `dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --job dry --filter *Smoke*` để xác minh project sinh bởi BDN restore được (audit + CPM). Nếu lỗi audit ⇒ suppress cục bộ (A13) **và** `<NuGetAudit>`-suppress được chuyển vào `Directory.Build.props` cục bộ trong thư mục Comparison (BDN copy) — Coordinator chọn theo bằng chứng.
- `eng/scripts/bench.ps1`: ghi `Environment` tự động (OS, CPU từ BDN `HostEnvironmentInfo`, SDK từ `dotnet --version`, commit SHA, power plan), pin SDK theo `global.json`, job tường minh (`--job default` cho báo cáo, `--job dry` cho smoke). Quy tắc báo cáo: chỉ viết "nhanh hơn" khi khoảng `Mean ± Error` không chồng nhau; ngược lại "không khác biệt có ý nghĩa".
- Hoãn (P2): benchmark throughput RabbitMQ/consumer/SQL claim/backlog của blueprint §12 ⇒ Known limitation "chưa có benchmark broker/SQL", không claim hiệu năng broker.

### R1.13 Test seam khai báo trước (Q2.1, Q6)
Tất cả khai báo ở W0 (Coordinator), `internal`, IVT tới đúng test project:

| Seam | Nơi | Dùng bởi |
|---|---|---|
| `MessagingRuntimeTestHooks { Action<TimeSpan>? OnRetryDelayArmed; Func<string,Task>? BeforeCompletePending; Func<Task>? BeforeSendBufferedResponses; }` + `internal MessagingRuntimeTestHooks? TestHooks` | Aster.Messaging | Messaging.Tests, OTel tests, RabbitMQ IT, SqlServer IT |
| `InMemoryTestHooks { Action<TimeSpan>? OnRedeliveryTimerArmed; }` | InMemory | Messaging.Tests, Contract |
| `RabbitMqTestHooks` + `Func<Task>? BeforeReplyEndpointRedeclare; Action? OnReplyConsumerAttached` | RabbitMQ | RabbitMQ IT |
| `KafkaTestHooks` (R1.5), ports `IKafkaConsumerPort/ProducerPort/AdminPort` | Kafka | Kafka IT + `Aster.Messaging.Transport.Kafka.Tests` (unit, project mới) |
| `SagaTestHooks` (R1.7) | Aster.Messaging | Messaging.Tests, SqlServer IT |
| `MappingConfiguration.InlineNestedMaps` (internal) | Mapping | Mapping.Tests, Parity |
| `AsterMediatorOptions` internal counters `ReflectionScanCount`, `GeneratedModuleUseCount`, cache `MakeGenericTypeCount` (instance) | Mediator | Mediator.Tests, Parity |
| `OutboxDispatcher.RunOnceAsync`, `MessagingCleanupService.RunOnceAsync`, `SqlServerOutboxStore.ExecuteWithDeadlockRetry` | EFCore/SqlServer | SqlServer IT |
- Thời gian chờ bằng `TimeProvider` luôn qua `Task.Delay(delay, timeProvider, ct)`/`CreateTimer`; hook `On…Armed` được gọi **ngay sau** khi timer được tạo để test `await` rồi mới `Advance` (sửa `Retry_DelayHonoured_ViaFakeTime`).
- Race timeout vs response: `BeforeCompletePending(requestId)` chạy giữa lookup pending và `TrySetResult`; ngữ nghĩa chốt: `TrySetResult` thua timeout ⇒ response được tính **late** (counter) và không ném.

### R1.14 Release workflow (NIT17, NIT18)
- `release.yml`: `inputs.version` chỉ dùng qua `env: ASTER_VERSION: ${{ inputs.version }}`, bước đầu validate bằng regex SemVer 2.0 (`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`) trong shell (`[[ "$ASTER_VERSION" =~ … ]]`), không nội suy `${{ }}` vào `run:`. Cấm `secrets: inherit` (truyền secret theo tên). **Một** job `pack` sinh artifact + `SHA256SUMS`; job `sbom` sinh manifest từ đúng artifact đó; job `publish` tải artifact, kiểm SHA256 khớp `SHA256SUMS` **và** manifest SBOM (`files[].checksums`) trước khi push. Doc `--skip-duplicate`: version đã tồn tại bị bỏ qua im lặng ⇒ job kiểm trước bằng `dotnet package search --exact-match` và fail nếu version đã có (tránh tưởng đã publish).
- SBOM chỉ bao các `.nupkg` sinh từ `src/**` (artifacts chỉ chứa package `IsPackable=true`; script kiểm không có package test/sample).
- NIT17: test `PublicApi_UnshippedEmpty` chỉ chạy khi `-p:AsterReleaseBuild=true` (job pack của release), không chạy trong CI thường ⇒ không mâu thuẫn giữa rc.1 và rc.2. API checklist: sau 1.0, thêm member vào interface mở rộng được (`ITransportCapabilities`, `IMessageBusState`, …) phải dùng **default interface member** hoặc interface mới.

### R1.15 Doc-lint & privacy mở rộng (Q1.1, Q1.3)
- `DocLintTests` (Architecture): quét `README.md`, `docs/site/**/*.md`, `src/**/README.md`, và comment `///` trong `src/**/*.cs`: regex `(?i)exactly[\s-]*once` chỉ hợp lệ khi cùng câu có phủ định `(?i)\b(not|never|no|does not|cannot)\b|không|chưa`. Thêm `DocPresenceTests`: các file docs bắt buộc §6.5/§6.6 tồn tại.
- Sentinel privacy (test-plan §0.7) bao thêm: `Exception.ToString()`, log **scope** (capture `IExternalScopeProvider`), `Activity.DisplayName`/tags/events, cột `OutboxDeliveries.LastError` đọc qua `IOutboxAdmin.GetDeadLettered`, `DeadLetterMessageInfo` từ Inspect.

### R1.16 Integration hạ tầng (Q5)
- `eng/scripts/test-integration.ps1`: chạy từng integration project **tuần tự**, từng TFM (`-f net8.0|net10.0|net11.0`), trait `Category!=Disruptive`; job riêng `-Category=Disruptive` (broker restart, close_all_connections, rebalance). CI matrix theo TFM.
- SQL container `MSSQL_MEMORY_LIMIT_MB=2048`. RabbitMQ pin **patch** tag (`rabbitmq:4.1.<x>-management`, `<x>` xác minh lúc thi công; ghi kèm digest trong fixture comment). Kafka `confluentinc/cp-kafka:7.9.0` + env `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`. Topic/group test xoá khi teardown (best-effort, `DeleteTopicsAsync`). Safety net Kafka 60 s.
- Broker-restart Kafka cần host port cố định (advertised listener) ⇒ **spike** đầu lane W3 Kafka; không ổn định ⇒ test ghi **Not run** kèm lý do, không xoá.

### R1.17 NIT từ chối / nhận một phần
| NIT | Quyết định |
|---|---|
| NIT4 (`x-delivery-limit` lớn cho DLQ) | **Từ chối phần args**: args DLQ đã đóng băng từ Pha 4 (đổi ⇒ 406). Xoay vòng là republish message mới nên không tiêu `delivery-count`. Nhận phần doc (Inspect là thao tác phá huỷ thứ tự). |
| NIT14 (đổi tên `CancelScheduled`) | **Giữ tên** (rõ nghĩa trong ngữ cảnh scheduling); nhận phần doc phạm vi: huỷ **toàn bộ** outbox message (mọi delivery) chỉ khi tất cả còn Pending. |
| NIT15 (MaxDepth thống nhất) | Nhận một phần: hai đường giữ nguồn MaxDepth riêng (IMapper vs gọi trực tiếp), có doc; không ép cùng giá trị. |
Mọi NIT khác: **nhận** (xem bảng R1.18).

### R1.18 Revision log

| ID | Thay đổi | Mục |
|---|---|---|
| B1 | Requeue/Inspect RabbitMQ qua default exchange + mandatory; return ⇒ nack requeue, không ack | §2.5, R1.1, test `Dlq_Requeue_EndpointWithoutRedelivery_Delivered`, `Dlq_Requeue_Returned_NotAcked_RemainsInDlq` |
| B2 | `Respond` đệm, gửi sau pipeline/commit, lỗi gửi không fail message | R1.2, ADR-020; `Respond_ThenCommitFails_NoResponseSent`, `Respond_ReplyQueueGone_RequestAcked` |
| B3 | Redeclare reply endpoint mọi đường recovery; Faulted ⇒ fail nhanh; health Degraded | R1.2; `RequestReply_AfterCloseAllConnections_Works(autoRecovery: true/false)` |
| B4 | Mediator giữ `async` | §5.1, R1.3, ADR-022; `SyncBehavior_SetsAsyncLocal_NotVisibleToCaller`, `Activity_Current_RestoredAfterSend` |
| B5 | `MaxRetryBudget` tĩnh + runtime; Warning 3005 EF retrying strategy; doc `consumer_timeout` | R1.4, ADR-017; `RetryBudget_*`, `InboxWithRetryingStrategy_Warns` |
| B6 | Phân loại lỗi produce DLQ Kafka, bản rút gọn, chặn partition + Unhealthy | R1.5, ADR-019; `DeadLetter_CopyTooLarge_ReducedCopy_OffsetStored`, `DeadLetter_ReducedCopyUnauthorized_PartitionBlocked_Unhealthy` |
| B7 | Giá trị tag hữu hạn (`aster.reply`, `_unknown`, `_other`, `_OTHER`) + meta-test giá trị | R1.6, ADR-018; `Metrics_TagValues_Bounded_UnderForgedTypes`, `_RequestReply` |
| B8 | `TenantId` cho saga, mismatch ⇒ rejected | R1.7, ADR-021; `Saga_SameCorrelationDifferentTenant_Rejected` |
| B9 | Enum alias metadata order; ma trận primitive differential; ignore-case ASCII-only | R1.8, R1.9, ADR-022; `Differential_PrimitiveMatrix_AllowedSetAndValuesEqual`, `EnumAlias_FirstDeclaredWins_BothPaths`, `NameMatch_NonAscii_ExactOnly_BothPaths` |
| NIT1 | OCE stop trong ScheduleRedelivery ⇒ abandon | R1.4 |
| NIT2 | Deserialize lại mỗi attempt ≥2; không WhenAny | R1.4 |
| NIT3 | Doc nhiều interval | R1.4 |
| NIT4 | Từ chối args; nhận doc | R1.17 |
| NIT5 | Group admin theo prefix; Inspect Assign+watermark | R1.5 |
| NIT6 | Health outbox snapshot/seek, readiness only | R1.10 |
| NIT7 | Horizon gồm `ReplayHorizon`; doc saga tái tạo | R1.10 |
| NIT8 | `TransportMessage.ReplyTo/InReplyTo`, xoá khỏi headers | R1.2 |
| NIT9 | Không baggage; tracestate ≤512; AC6.8 chỉ metric | R1.6 |
| NIT10 | Deny-list mở rộng; config trong bộ nhớ có doc | R1.5 |
| NIT11 | `auto.offset.reset` cố định + epoch | R1.5 |
| NIT12 | DescribeTopicsAsync, cache âm 1s, Warning prefix null | R1.5 |
| NIT13 | Saga MaxAttempts ≥5 mặc định; Warning không inbox; UpdatedAtUtc | R1.7 |
| NIT14 | Timeout 1s..5min; giữ tên CancelScheduled + doc | R1.2, R1.17 |
| NIT15 | Fingerprint; MaxDepth doc | R1.8, R1.17 |
| NIT16 | Model không ISymbol + test | R1.8 |
| NIT17 | Test Unshipped chỉ ở release build; DIM sau 1.0 | R1.14 |
| NIT18 | env+SemVer, cấm inherit, 1 pack, SHA256 vs SBOM, skip-duplicate, SBOM src | R1.14, ADR-023 |
| Q1.1 | DocLint + DocPresence | R1.15 |
| Q1.3 | Sentinel mở rộng | R1.15 |
| Q1.6 | Hàm thuần log/error + SaslPlaintext client | R1.5 |
| Q2.1 | Hook armed, CTS với TimeProvider, race seam | R1.13, R1.2 |
| Q2.3 | Port Kafka + fake + hook + rebalance 2 partition + env broker | R1.5, R1.16 |
| Q2.4 | NotBefore 3 tầng; race tường minh + stress; 1205; ma trận cleanup | R1.11, test-plan R1 |
| Q2.5 | Saga barrier seam, MaxAttempts 5 | R1.7 |
| Q3 | Hash SHA-256, snapshot chuẩn hoá+compile, tracking name, order runtime, package smoke | R1.8, §5.3, test-plan R1 |
| Q4 | AC-P1 byte, baseline W0, fairness, spike audit, bench.ps1 | R1.12, PRD AC-P1 |
| Q5 | Tuần tự, memory limit, pin patch, Disruptive job, teardown | R1.16 |
| Q6 | Worktree/lane, W0 khai báo type/seam/IVT, checksum Pha 3–5, owner OTel E2E, generator từ W1 | tasks-p6-p9.md (viết lại) |
| QA-P2 | Deferred perf §12, DocPresence, Kafka span tag test, sample SQL path | R1.12, R1.15, test-plan R1 |

---

## §R2. [ruling] Coordinator sau vòng 2 (đã chạm trần tranh luận). Ghi đè §2.5, §R1.1, §R1.5

Security vòng 2 xác nhận B1–B9 đã đóng và nêu 2 P1 mới. Cả hai được nhận nguyên văn; security đã xác nhận sẽ `[approved]` nếu áp đúng các hướng sau.

- **N1 (DLQ requeue lỗi trên quorum DLQ).** Không bao giờ `BasicNack(requeue:true)` trên `<endpoint>.dead-letter`.
  - Khi requeue tới queue chính thất bại (bị return, nack hoặc timeout): republish **bản sao** về cuối `<endpoint>.dead-letter` qua default exchange, `mandatory=true` và có confirm, rồi mới ack bản gốc (cùng cơ chế xoay vòng với Inspect).
  - Nếu bước đó cũng lỗi: đóng channel, để broker requeue và tính +1 delivery, rồi ném `MessagingException`. Không vòng lặp.
  - Doc ghi rõ `delivery-limit` mặc định là 20 trên RabbitMQ 4.x.
  - Args của DLQ giữ nguyên (đã đóng băng từ Pha 4).
  - Test: `Dlq_Requeue_Fails25Times_MessageStillInDlq` (RabbitMQ 4.1, main queue `reject-publish` đầy).
- **N2 (phân loại lỗi produce DLQ trên Kafka).** Mặc định là **tạm thời**: backoff và chặn partition, không mất dữ liệu.
  - Chỉ tạo bản rút gọn (bỏ body) cho allow-list tường minh: `MsgSizeTooLarge`, `Local_MsgSizeTooLarge`, `RecordListTooLarge`, `InvalidRecord`, `CorruptMessage`.
  - Lỗi quyền hoặc cấu hình (`*AuthorizationFailed`, `UnknownTopicOrPart` khi `CreateTopics=false`): chặn partition, health Unhealthy, log Error cố định.
  - Stop token đã huỷ hoặc gặp `Local_Purge_Queue`/`Local_Purge_InFlight`/`Local_Destroy`: **abandon**, không store offset, không tạo bản rút gọn.
  - Test: `ClassifyDeadLetterProduce_UnknownCode_Transient`, `ClassifyDeadLetterProduce_AllowListOnly_Reduced`, `DeadLetterProduce_PurgedOnStop_Abandoned_NoReducedCopy`.
- **Ghi chú P2 đã nhận từ cả hai reviewer**, builder phải làm:
  - Test allocation budget phải được chứng minh đỏ trên code baseline W0 trước khi tối ưu. W0.6 ghi lại byte đo được.
  - Chạy package smoke (SDK 9.0.300 và 11) ngay ở cổng W1, không đợi tới W4.
  - Test refusal của RabbitMQ dùng `write=^aster-never$`.
  - Lane Mapping chạy lại toàn bộ suite Pha 2 không đổi oracle làm bằng chứng.
  - Parity của fingerprint phủ kiểu lồng, generic và nullable.
- **Kết luận gate Plan:** QA `[approved]` (vòng 2); security `[approved]` có điều kiện, điều kiện được đáp ứng bằng §R2. Plan Pha 6–9 được **đóng băng**.
