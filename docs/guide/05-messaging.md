# 05 — Messaging Runtime & Transports (`InMemory`, `RabbitMQ`, `Kafka`)

`Aster.Messaging` là runtime trung tâm (transport-neutral) quản lý transport theo tên, allow-list contract, endpoint topology, scope tách biệt cho từng lần tiêu thụ, pipeline middleware, retry/redelivery/DLQ và vòng đời hosted service.

> **Lưu ý về ngữ nghĩa giao nhận:** Giao nhận thông điệp trong ASTER là **at-least-once** trên tất cả transport, **không** cung cấp `exactly-once`. Mọi consumer và `IDeadLetterObserver` phải xử lý an toàn khi nhận trùng message.

---

## 1. Cài đặt package

```xml
<ItemGroup>
  <!-- Runtime lõi (tự kéo Aster.Messaging.Abstractions và Aster.Messaging.Transport.Abstractions) -->
  <PackageReference Include="Aster.Messaging" Version="1.0.0-rc.4" />

  <!-- Chọn 1 hoặc nhiều transport bạn cần -->
  <PackageReference Include="Aster.Messaging.Transport.InMemory" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Transport.RabbitMQ" Version="1.0.0-rc.4" />
  <PackageReference Include="Aster.Messaging.Transport.Kafka" Version="1.0.0-rc.4" />
</ItemGroup>
```

---

## 2. Định nghĩa Message Contract, Consumer và Middleware

### Message Contract (`[AsterMessage]`)

Mọi message gửi/nhận bắt buộc gắn `[AsterMessage(name, version)]` (mặc định `version = 1`) với tên dài `1..256` ký tự khớp `^[a-z0-9]+([.-][a-z0-9]+)*$` và `Version >= 1`:

```csharp
using Aster.Messaging;

namespace Orders.Contracts;

[AsterMessage("orders.order-created", 1)]
public sealed record OrderCreated(Guid OrderId, string Sku, int Quantity);

[AsterMessage("inventory.reserved", 1)]
public sealed record InventoryReserved(Guid OrderId);
```

- Consumer/Saga tự động đăng ký contract của message nó xử lý vào allow-list `IMessageContractRegistry`.
- Nếu app **chỉ Publish/Send** mà không có consumer cho loại message đó trong cùng process, **bắt buộc** gọi `messaging.AddMessageContract<TMessage>()` (nếu không, phía nhận hoặc serializer allow-list sẽ từ chối bằng `MessageRejectedException`).

### Consumer (`IConsumer<TMessage>`) và Consume Middleware (`IConsumeMiddleware`)

```csharp
using Aster.Messaging;
using Microsoft.Extensions.Logging;
using Orders.Contracts;

namespace Inventory.Consumers;

public sealed class OrderCreatedConsumer(ILogger<OrderCreatedConsumer> logger) : IConsumer<OrderCreated>
{
    public async Task Consume(ConsumeContext<OrderCreated> context)
    {
        logger.LogInformation(
            "Handling Order {OrderId} (Attempt={Attempt}, Redelivery={Redelivery})",
            context.Message.OrderId,
            context.Delivery.Attempt,
            context.Delivery.RedeliveryCount);

        // Dùng context.PublishEndpoint / context.SendEndpointProvider để tự động truyền CorrelationId & CausationId
        await context.PublishEndpoint.Publish(
            new InventoryReserved(context.Message.OrderId),
            cancellationToken: context.CancellationToken);
    }
}

public sealed class CorrelationAuditMiddleware(ILogger<CorrelationAuditMiddleware> logger) : IConsumeMiddleware
{
    public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
    {
        logger.LogDebug(
            "Consuming endpoint {Endpoint} on transport {Transport}",
            context.EndpointName,
            context.TransportName);

        await next();
    }
}
```

Thứ tự chạy `IConsumeMiddleware` quanh consumer:
1. Builder `ConsumeMiddlewarePosition.Outer`
2. DI `services.AddAsterConsumeMiddleware<T>(ConsumeMiddlewarePosition.Outer)`
3. Builder `ConsumeMiddlewarePosition.Innermost`
4. DI `services.AddAsterConsumeMiddleware<T>(ConsumeMiddlewarePosition.Innermost)` *(ví dụ Transactional Inbox nằm ở đây)*
5. `IConsumer<TMessage>` hoặc Saga

---

## 3. Cấu hình Options & Bảo mật Secret (`appsettings.json`, User Secrets, Env Var)

**Không bao giờ** hardcode URI chứa mật khẩu, password SASL hay mật khẩu certificate trong code hoặc commit vào `appsettings.json`. Chỉ lưu placeholder hoặc tên trường không nhạy cảm trong `appsettings.json`:

```json
{
  "Messaging": {
    "Transport": "rabbitmq",
    "EndpointPrefetch": 32,
    "ConcurrentLimit": 8,
    "RabbitMQ": {
      "Uri": "amqp://REPLACE_USER:REPLACE_PASSWORD@localhost:5672/",
      "ClientProvidedName": "orders-api"
    },
    "Kafka": {
      "BootstrapServers": "localhost:9092",
      "ConsumerGroupPrefix": "orders.",
      "ClientId": "orders-worker",
      "SaslUsername": "orders-svc"
    }
  }
}
```

Nạp giá trị thật lúc chạy bằng **User Secrets** (dev) hoặc **biến môi trường** (CI/production):

```powershell
dotnet user-secrets init
dotnet user-secrets set "Messaging:RabbitMQ:Uri" "<your-amqp-uri>"
dotnet user-secrets set "Messaging:Kafka:SaslPassword" "<your-kafka-sasl-password>"
```

Hoặc qua biến môi trường (dùng `__` thay cho `:`):

```powershell
$env:Messaging__RabbitMQ__Uri = "<your-amqp-uri>"
$env:Messaging__Kafka__SaslPassword = "<your-kafka-sasl-password>"
```

Class options tương ứng để bind với `IOptions<MessagingAppOptions>`:

```csharp
public sealed class MessagingAppOptions
{
    public string Transport { get; set; } = "in-memory";
    public int EndpointPrefetch { get; set; } = 32;
    public int ConcurrentLimit { get; set; } = 8;
    public RabbitSettings RabbitMQ { get; set; } = new();
    public KafkaSettings Kafka { get; set; } = new();

    public sealed class RabbitSettings
    {
        public string? Uri { get; set; }
        public string ClientProvidedName { get; set; } = "aster-service";
    }

    public sealed class KafkaSettings
    {
        public string? BootstrapServers { get; set; }
        public string? ConsumerGroupPrefix { get; set; }
        public string? ClientId { get; set; }
        public string? SaslUsername { get; set; }
        public string? SaslPassword { get; set; }
    }
}
```

---

## 4. Đăng ký trong `Program.cs` (Minimal API và Worker Service)

### Mẫu A: ASP.NET Core Minimal API (Publisher + InMemory / RabbitMQ / Kafka)

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Aster.Messaging.Transport.Kafka;
using Aster.Messaging.Transport.RabbitMQ;
using Inventory.Consumers;
using Microsoft.Extensions.Options;
using Orders.Contracts;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<MessagingAppOptions>(
    builder.Configuration.GetSection("Messaging"));

var msgOpts = builder.Configuration
    .GetSection("Messaging")
    .Get<MessagingAppOptions>() ?? new MessagingAppOptions();

builder.Services.AddAsterMessaging(messaging =>
{
    if (string.Equals(msgOpts.Transport, "in-memory", StringComparison.OrdinalIgnoreCase))
    {
        messaging.AddTransport<InMemoryTransport>("in-memory", t =>
        {
            t.QueueCapacity = 10_000;
            t.DeadLetterCapacity = 1_000;
        });
        messaging.UseDefaultTransport("in-memory");
    }
    else if (string.Equals(msgOpts.Transport, "rabbitmq", StringComparison.OrdinalIgnoreCase))
    {
        messaging.AddTransport<RabbitMqTransport>("rabbitmq", t =>
        {
            t.ConnectionString(msgOpts.RabbitMQ.Uri
                ?? throw new InvalidOperationException("Missing Messaging:RabbitMQ:Uri."));
            t.PublisherConfirms = true;
            t.AutomaticRecovery = true;
            t.ConnectMode = RabbitMqStartupConnectMode.Block;
            t.ClientProvidedName = msgOpts.RabbitMQ.ClientProvidedName;
        });
        messaging.UseDefaultTransport("rabbitmq");
    }
    else if (string.Equals(msgOpts.Transport, "kafka", StringComparison.OrdinalIgnoreCase))
    {
        messaging.AddTransport<KafkaTransport>("kafka", t =>
        {
            t.BootstrapServers(msgOpts.Kafka.BootstrapServers
                ?? throw new InvalidOperationException("Missing Messaging:Kafka:BootstrapServers."));
            t.ConsumerGroupPrefix = msgOpts.Kafka.ConsumerGroupPrefix;
            t.ClientId = msgOpts.Kafka.ClientId;
            t.DefaultPartitionCount = 3;
            t.CreateTopics = true;
        });
        messaging.UseDefaultTransport("kafka");
    }

    messaging.MaxMessageBodyBytes = 4 * 1024 * 1024;
    messaging.AddMessageContract<OrderCreated>();
    messaging.AddMessageContract<InventoryReserved>();
});

var app = builder.Build();

app.MapPost("/orders", async (
    CreateOrderDto dto,
    IPublishEndpoint publishEndpoint,
    ISendEndpointProvider sendEndpointProvider,
    IOptions<MessagingAppOptions> _,
    CancellationToken ct) =>
{
    var evt = new OrderCreated(Guid.CreateVersion7(), dto.Sku, dto.Quantity);

    // 1. Publish fan-out tới mọi endpoint subscribe contract OrderCreated
    await publishEndpoint.Publish(evt, new PublishOptions
    {
        CorrelationId = evt.OrderId.ToString("N"),
        PartitionKey = dto.Sku, // dùng để định tuyến partition trên Kafka
    }, ct);

    // 2. Hoặc Send point-to-point tới 1 endpoint cụ thể (nếu muốn gửi trực tiếp)
    // var endpoint = await sendEndpointProvider.GetSendEndpoint(new EndpointAddress("inventory.order-created"), ct);
    // await endpoint.Send(evt, cancellationToken: ct);

    return Results.Accepted($"/orders/{evt.OrderId}", new { evt.OrderId });
});

app.Run();

public sealed record CreateOrderDto(string Sku, int Quantity);
```

### Mẫu B: Worker Service (`Host.CreateApplicationBuilder` — chạy Consumer, Retry, Redelivery, DLQ Observer)

```csharp
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Aster.Messaging.Transport.RabbitMQ;
using Inventory.Consumers;
using Microsoft.Extensions.Hosting;
using Orders.Contracts;

var builder = Host.CreateApplicationBuilder(args);

var msgOpts = builder.Configuration
    .GetSection("Messaging")
    .Get<MessagingAppOptions>() ?? new MessagingAppOptions();

builder.Services.AddAsterMessaging(messaging =>
{
    if (string.Equals(msgOpts.Transport, "rabbitmq", StringComparison.OrdinalIgnoreCase))
    {
        messaging.AddTransport<RabbitMqTransport>("rabbitmq", t =>
        {
            t.ConnectionString(msgOpts.RabbitMQ.Uri
                ?? throw new InvalidOperationException("Missing Messaging:RabbitMQ:Uri."));
            t.PublisherConfirms = true;
        });
        messaging.UseDefaultTransport("rabbitmq");
    }
    else
    {
        messaging.AddTransport<InMemoryTransport>("in-memory");
        messaging.UseDefaultTransport("in-memory");
    }

    messaging.MaxRetryBudget = TimeSpan.FromMinutes(15); // 1m..25m, mặc định 15m
    messaging.DefaultRetry.MaxAttempts = 3;              // 1..10, mặc định 1 (tắt)
    messaging.DefaultRetry.InitialDelay = TimeSpan.FromMilliseconds(200);
    messaging.DefaultRetry.MaxDelay = TimeSpan.FromSeconds(2);
    messaging.DefaultRetry.AttemptTimeout = TimeSpan.FromSeconds(30);

    // Delayed Redelivery (hỗ trợ trên InMemory & RabbitMQ; Kafka KHÔNG hỗ trợ)
    if (!string.Equals(msgOpts.Transport, "kafka", StringComparison.OrdinalIgnoreCase))
    {
        messaging.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(5));
        messaging.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(30));
    }

    messaging.AddMessageContract<InventoryReserved>();
    messaging.AddConsumer<OrderCreatedConsumer>();
    messaging.ConfigureEndpoint<OrderCreatedConsumer>(ep =>
    {
        ep.Name = "inventory.order-created";
        ep.ConcurrentMessageLimit = msgOpts.ConcurrentLimit;
        if (!string.Equals(msgOpts.Transport, "kafka", StringComparison.OrdinalIgnoreCase))
        {
            ep.PrefetchCount = msgOpts.EndpointPrefetch; // Kafka không hỗ trợ PrefetchCount
        }
    });

    messaging.UseConsumeMiddleware<CorrelationAuditMiddleware>();
    messaging.AddDeadLetterObserver<ConsoleDeadLetterObserver>();
});

using var host = builder.Build();
await host.RunAsync();

public sealed class ConsoleDeadLetterObserver(ILogger<ConsoleDeadLetterObserver> logger) : IDeadLetterObserver
{
    public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
    {
        // Idempotent theo (MessageId, RedeliveryCount, Reason); không log payload hay secret
        logger.LogError(
            "Dead-lettered MessageId={MessageId} Contract={Contract} Reason={Reason} ExceptionType={ExceptionType}",
            context.MessageId,
            context.Contract,
            context.Reason,
            context.ExceptionType ?? "none");
        return Task.CompletedTask;
    }
}
```

---

## 5. Cấu hình chi tiết từng Transport

### A. `InMemoryTransport`

- **Mục đích:** Unit/integration test hoặc dev cục bộ; **mất toàn bộ queue, redelivery timer và dead-letter khi tắt app**.
- **Tùy chọn:**
  - `QueueCapacity`: mặc định `10_000` (backpressure khi đầy).
  - `DeadLetterCapacity`: mặc định `1_000`.
  - `TimeProvider`: mặc định `TimeProvider.System` (có thể gán `FakeTimeProvider` trong test trước `Start`).
- **Tiện ích kiểm tra:** `transport.GetDeadLetters(endpointName)` hoặc qua `IDeadLetterAdmin`.

### B. `RabbitMqTransport` (`RabbitMQ.Client` 7.3.0)

- **Topology tự động tạo khi `Start`:**
  - Exchange dead-letter: `aster.dead-letter` (direct, durable) → quorum queue `<endpoint>.dead-letter`.
  - Queue chính của endpoint: quorum queue `<endpoint>` (`x-queue-type=quorum`, `x-overflow=reject-publish`, `x-dead-letter-strategy=at-least-once`).
  - Fanout exchange cho từng contract: `aster.<name>.v<version>` bind vào `<endpoint>`.
  - Khi bật `RedeliveryIntervals`: exchange `aster.redelivery` + các quorum queue `<endpoint>.retry.<ms>` (TTL cố định, không jitter phía broker).
- **Tùy chọn chính:**
  - `ConnectionString(uri)`: bắt buộc `amqp://` hoặc `amqps://`.
  - `PublisherConfirms = true` *(mặc định `true` — bắt buộc khi dùng OutboxDispatcher)*.
  - `AutomaticRecovery = true` *(mặc định `true`; đặt `false` nếu muốn `IRequestClient` fail-fast `TransportUnavailableException` khi mất kết nối)*.
  - `SeparateConsumerConnection = true` *(mặc định `true` — khuyến nghị chính thức của RabbitMQ, xem ADR-038)*: mỗi instance `RabbitMqTransport` mở **`2` kết nối** tới broker (`<ClientProvidedName>-consume` và `<ClientProvidedName>-publish`) để lưu lượng hoặc điều tiết luồng publish không làm nghẽn `basic.deliver`/`basic.ack`. Cần dự trù `max-connections >= 2 × số instance` trên broker (hoặc đặt `SeparateConsumerConnection = false` để dùng chung `1` kết nối như `1.0.0-rc.2`).
    - Cả hai kết nối đều bật `AutomaticRecovery`/`TopologyRecovery` độc lập (riêng kết nối consume đặt `TopologyRecoveryFilter { ConsumerFilter = _ => false }` để tránh requeue hai lần khi phục hồi) và cùng được kiểm tra bởi `ITransportHealthProbe.GetHealth()` (báo `Degraded` `"publish-connection-blocked"` nếu broker gửi `connection.blocked`, hoặc `Degraded` `"durable-consumer-paused"` nếu consumer bền vững đang tạm dừng trong khi kết nối đã mở).
    - Endpoint tạm cho Request/Reply (`Temporary = true`, queue `exclusive`) chạy trên kết nối consumer và vẫn giữ kết nối khi publish connection mất/bị chặn. Các consumer bền vững (`!Temporary`) tự động tạm dừng (`basic.cancel` + đóng kênh) khi publish connection mất, bị broker block (kèm thời gian dừng tối thiểu `1 s` và hysteresis tới `8 s` khi dao động), hoặc timeout publish-confirm và tự nối lại khi phục hồi (ở cả hai chế độ `SeparateConsumerConnection = true` và `false`) — không đẩy message sang DLQ vì lỗi hạ tầng.
    - Dead-letter republish (`DeadLetterAndAckAsync`) và delayed redelivery từ consumer vẫn publish-confirm trên kết nối publish/admin **trước khi** ack trên kết nối consumer (giữ nguyên **at-least-once**, không phải exactly-once; chỉ fallback `basic.reject(requeue: false)` khi DLQ publish lỗi lúc publish connection đang hoạt động).
  - `ConsumerAckBatchSize`: `1..4096` *(mặc định `32`; ngưỡng hiệu dụng chặn theo `Math.Max(1, prefetch / 2)`)* và `ConsumerAckFlushInterval`: `> 0..30 s` *(mặc định `5 ms`)*.
  - `ConsumerPrefetchMemoryBudgetBytes`: `long?`, mặc định **`null`** *(tắt, opt-in — count-bounded như phần do ASTER quản lý ở Kafka và Redis; lưu ý `librdkafka` tự có giới hạn byte riêng `queued.max.messages.kbytes`)*. Khi `Endpoint.PrefetchCount == null`, quorum queue hướng tới `256..1024` và temporary reply queue `16..64`, chặn bởi `(int)Math.Clamp(budget / MaxMessageBytes, 1L, ushort.MaxValue)` nếu bật ngân sách, và luôn giữ sàn `ConcurrentMessageLimit` (`Math.Clamp(Math.Max(..., concurrency), 1, ushort.MaxValue)`); ghi log `EventId 4024` (`Information`, một lần mỗi endpoint/instance) khi ngân sách làm giảm prefetch tự động và `EventId 4025` (`Debug`) mỗi lần mở kênh. Do `RabbitMQ.Client` 7.x lắp ráp toàn bộ body trong dispatcher trước khi ASTER kiểm `MaxMessageBytes`, bộ nhớ đệm tệ nhất mỗi endpoint xấp xỉ `effectivePrefetch × min(broker max_message_size, actual message size)` (mặc định `1024 × broker max_message_size`, ví dụ `16 GiB/endpoint` trên RabbitMQ 4.x `16 MiB`); ngân sách chỉ là hard bound khi `broker max_message_size <= MaxMessageBytes` (nên cấu hình `max_message_size` phía broker tương ứng).
  - `ConnectMode` (`RabbitMqStartupConnectMode`, alias cũ `StartupConnectMode` đã obsolete): `Block` *(mặc định)* hoặc `Background` (khởi động host ngay và retry kết nối nền; publish lúc chưa kết nối ném `TransportUnavailableException`).
  - `PublisherChannelCount`: `1..128` *(mặc định `Math.Clamp(Environment.ProcessorCount, 1, 16)` — tăng lên `32`/`64` cho workload multi-hop hoặc publish đơn đồng thời cao; đảm bảo `channel_max` của broker > `PublisherChannelCount + 2` kênh DLQ + `1` kênh admin/provision; `Start` ghi Warning `4020` nếu vượt `IConnection.ChannelMax`)*.
  - `MaxInFlightPublishesPerChannel`: `1..4096` *(mặc định `128`, ADR-040 — số lượng `BasicPublishAsync` confirm đang bay đồng thời tối đa trên mỗi kênh publisher và kênh DLQ; đặt `1` nếu muốn khóa tuần tự 1-in-flight/kênh; ném `ArgumentOutOfRangeException` nếu ngoài `1..4096` và bất biến sau `Start()`)*.
  - `MaxMessageBytes` *(alias cũ `MaxMessageSizeBytes` đã obsolete)*: mặc định `16 * 1024 * 1024` (16 MiB). Delivery vượt ngưỡng bị `basic.reject(requeue: false)` đưa nguyên vẹn sang DLQ.
  - **TLS 1.2+:** dùng `t.ConfigureTls(tls => ...)` với URI `amqps://`:
    ```csharp
    t.ConfigureTls(tls =>
    {
        tls.ServerName = "rabbit.internal";
        tls.SslProtocols = System.Security.Authentication.SslProtocols.Tls13
            | System.Security.Authentication.SslProtocols.Tls12;
        tls.ClientCertificatePath = "/certs/client.pfx";
        tls.ClientCertificatePasswordProvider = () => certPasswordFromSecretStore;
    });
    ```
- **Lưu ý vận hành RabbitMQ:**
  - Quorum queue trong RabbitMQ 4.x mặc định `delivery-limit = 20`.
  - Không đặt tên endpoint trùng `<x>.dead-letter` khi đã có endpoint `<x>`, và không bắt đầu bằng `amq.`.

### C. `KafkaTransport` (`Confluent.Kafka` 2.16.0)

- **Topology & Routing:**
  - Contract topic (`Publish`): `aster.<message-type>.v<schema-version>`.
  - Endpoint topic (`Send`): `<endpoint>`, DLQ topic: `<endpoint>.dead-letter`.
  - Consumer group ID: `<ConsumerGroupPrefix><endpoint>`.
  - `Envelope.PartitionKey` (UTF-8) được map làm Kafka record key để giữ thứ tự nghiêm ngặt **trong từng partition**.
  - Offset reset cố định ở `auto.offset.reset=earliest` cho consumer group mới.
- **Tùy chọn chính & Bảo mật SASL/TLS:**
  - `BootstrapServers("host1:9092,host2:9092")`: danh sách `host:port`, **cấm** chứa `://`, `@`, `/`, `\`, `?`.
  - `ConsumerGroupPrefix`: regex `^[a-z0-9]+([.-][a-z0-9]+)*\.?$`.
  - `MaxMessageBytes`: mặc định `4_521_984` (`4 MiB + 320 KiB` dự phòng header; tối đa `64` user headers).
  - `DefaultPartitionCount` (`1..1000`, mặc định `3`), `ReplicationFactor` (mặc định `-1` dùng default của broker), `CreateTopics` (mặc định `true`; nên đặt `false` trên production khi topic tạo sẵn qua IaC).
  - `CommitInterval` (`100 ms .. 60 s`, mặc định `5 s`), `HealthInterval` (mặc định `30 s`).
  - Bảo mật SASL/SSL (không lưu plaintext password trong field):
    ```csharp
    t.ConfigureSecurity(sec =>
    {
        sec.Protocol = KafkaSecurityProtocol.SaslSsl;
        sec.SaslMechanism = KafkaSaslMechanism.ScramSha512;
        sec.SaslUsername = msgOpts.Kafka.SaslUsername;
        sec.SaslPasswordProvider = () => msgOpts.Kafka.SaslPassword;
        sec.SslCaLocation = "/certs/ca.pem";
    });
    ```
    *(Ghi chú: `SaslPlaintext` + `Plain` bị chặn trừ khi bật rõ `sec.AllowPlaintextCredentials = true`.)*
- **Giới hạn v1 của Kafka (quan trọng!):**
  - `DelayedRedelivery = false` → cấu hình `DefaultRedelivery` hoặc `ep.Redelivery` sẽ ném `UnsupportedTransportCapabilityException` lúc startup.
  - `TemporaryEndpoints = false` → `AddRequestClient` trên Kafka sẽ ném `UnsupportedTransportCapabilityException` lúc startup.
  - `Prefetch = false` → đặt `ep.PrefetchCount` sẽ ném `UnsupportedTransportCapabilityException` lúc startup (hãy dùng `t.ClientProperties["queued.max.messages.kbytes"]` để tinh chỉnh buffer consumer librdkafka).
  - `ClientProperties` **cấm** ghi đè các key do ASTER quản lý (`bootstrap.servers`, `group.id`, `enable.auto.commit`, `enable.auto.offset.store`, `acks`, `enable.idempotence`, `isolation.level`, `security.protocol`, `sasl.*`, `ssl.key.password`, `ssl.keystore.password`, `enable.ssl.certificate.verification`, `ssl.endpoint.identification.algorithm`, `message.max.bytes`, `transactional.id`, `partition.assignment.strategy`, `group.instance.id`, `ssl.key.pem`, `ssl.certificate.pem`, `ssl_key`, `plugin.library.paths`, `allow.auto.create.topics`, `auto.offset.reset`, `ssl.engine.location`).

---

## 6. Retry, Phân loại lỗi, Multi-Transport & DLQ Admin

- **Phân loại lỗi (`IErrorClassifier`):** `DefaultErrorClassifier.Instance` coi các lỗi vĩnh viễn (`MessageRejectedException`, `ArgumentException`, `FormatException`, `InvalidCastException`, `NotSupportedException`, `NotImplementedException`, `System.Text.Json.JsonException`, `MessagingConfigurationException`, `UnsupportedTransportCapabilityException`, `SagaEventNotAllowedException`, `SagaDataTooLargeException`) là `ErrorDisposition.Permanent` — chuyển thẳng vào DLQ không retry/redelivery. Mọi lỗi khác mặc định là `Transient`.
- **Multi-transport:** Khi gọi `AddTransport` từ 2 lần trở lên:
  - Phải gọi `messaging.UseDefaultTransport("<tên>")`.
  - Mọi `ConfigureEndpoint<T>` và `AddRequestClient<,>` phải ghi rõ `.Transport = "<tên>"`.
  - Muốn gửi đích danh sang transport không phải mặc định, inject `IMessageBusProvider` và gọi `GetPublishEndpoint(name)` / `GetSendEndpointProvider(name)`.
- **DLQ Admin (`IDeadLetterAdmin`):** Inject `IDeadLetterAdmin` để `Inspect(transportName, endpointName, maxMessages, ct)` hoặc `Requeue(transportName, endpointName, maxMessages, ct)` (`maxMessages` trong `1..10_000`, chỉ áp dụng cho endpoint đã cấu hình trong topology, không áp dụng cho temporary reply endpoint).
- **Header dự trữ (`AsterHeaders`):** Không tự truyền header bắt đầu bằng `aster-`, `traceparent`, hoặc `tracestate` sai chuẩn trong `MessageOptions.Headers` (runtime sẽ từ chối).

---

## 7. Lỗi thường gặp lúc startup và cách đọc thông báo

| Thông báo lỗi | Nguyên nhân | Cách xử lý |
|---|---|---|
| `MessagingConfigurationException: At least one transport must be registered via AddTransport.` | Chưa gọi `AddTransport<...>()` trong `AddAsterMessaging`. | Đăng ký ít nhất 1 transport (`InMemoryTransport`, `RabbitMqTransport`, hoặc `KafkaTransport`). |
| `MessagingConfigurationException: Multiple transports are registered; UseDefaultTransport must be called explicitly.` | Có từ 2 transport trở lên nhưng thiếu `UseDefaultTransport(...)`. | Gọi `messaging.UseDefaultTransport("<tên>")` và chỉ định `ep.Transport` cho từng endpoint. |
| `MessagingConfigurationException: ... message type '...' is missing [AsterMessageAttribute].` | Kiểu message chưa gắn `[AsterMessage("ten.hop-le", 1)]`. | Gắn attribute lên record/class message (tên chữ thường, chỉ chứa `a-z`, `0-9`, `.`, `-`). |
| `MessagingConfigurationException: RabbitMQ connection string is required.` / `must use the 'amqp' or 'amqps' scheme.` | Chưa gọi `t.ConnectionString(...)` hoặc URI sai scheme. | Nạp chuỗi `amqp://` hoặc `amqps://` hợp lệ từ cấu hình / User Secrets / biến môi trường. |
| `MessagingConfigurationException: ConfigureTls requires an 'amqps://' connection URI...` | Gọi `t.ConfigureTls(...)` nhưng URI lại là `amqp://`. | Đổi URI sang `amqps://` hoặc bỏ `ConfigureTls` ở môi trường không bật TLS. |
| `MessagingConfigurationException: Kafka BootstrapServers is required.` / `without URI schemes or credentials.` | Truyền `http://` hoặc `user:pass@` vào `BootstrapServers(...)`. | Chỉ truyền `host:port` phân tách bằng dấu phẩy, cấu hình xác thực qua `ConfigureSecurity`. |
| `MessagingConfigurationException: ClientProperties key '...' is managed or prohibited...` | Gán key bị cấm vào `KafkaTransport.ClientProperties`. | Dùng các thuộc tính C# / `ConfigureSecurity` thay cho các key hệ thống bị khóa. |
| `UnsupportedTransportCapabilityException: Endpoint '...' configures delayed redelivery, which transport 'kafka' does not support.` | Cấu hình `DefaultRedelivery` hoặc `ep.Redelivery` khi endpoint chạy trên Kafka. | Bỏ `Redelivery` cho endpoint Kafka hoặc dùng Outbox `NotBefore` scheduling cho độ trễ có kiểm soát. |
| `UnsupportedTransportCapabilityException: Endpoint '...' configures PrefetchCount=..., which transport 'kafka' does not support.` | Đặt `ep.PrefetchCount` cho endpoint trên Kafka. | Bỏ `PrefetchCount` với Kafka; dùng `ClientProperties["queued.max.messages.kbytes"]` nếu cần. |
| `MessagingConfigurationException: ... worst-case immediate retry duration (...) exceeds MaxRetryBudget (...)` | Tổng `MaxAttempts * AttemptTimeout + backoff` vượt `MaxRetryBudget` (mặc định 15 phút, tối đa 25 phút). | Giảm `MaxAttempts`/`AttemptTimeout`/`InitialDelay`, tăng `MaxRetryBudget` (<= 25m) hoặc chuyển bớt sang Delayed Redelivery. |
