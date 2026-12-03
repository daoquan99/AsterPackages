using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Aster.LoadHarness.Reporting;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace Aster.LoadHarness.Scenarios.Comparison;

public sealed record BrokerWireProbeResult(
    int DeliveryMode,
    int PayloadBytes,
    int HeaderAndPropertyBytesEstimate,
    string ContentType,
    int ConnectionCount,
    int ChannelCount,
    string[] QueueNames);

/// <summary>
/// Pre-declares identical RabbitMQ quorum topology before starting each framework (ADR-030 R30-3)
/// and probes message persistence (<c>delivery_mode=2</c>), wire size, connections, channels, and queues
/// via the RabbitMQ Management HTTP API.
/// </summary>
public static class ComparisonRabbitMqTopology
{
    public const ushort ManagementPort = 15672;
    public const string DeadLetterExchangeName = "aster.dead-letter";
    public const string DeadLetterSuffix = ".dead-letter";

    public static RabbitMqContainer BuildRabbitMqManagementContainer()
    {
        var builder = new RabbitMqBuilder(LoadContainerHelpers.RabbitMqImage)
            .WithUsername(LoadContainerHelpers.RabbitMqUsername)
            .WithPassword(LoadContainerHelpers.RabbitMqPassword)
            .WithPortBinding(ManagementPort, assignRandomHostPort: true);
        return LoadRunContext.ApplyContainerLimits<RabbitMqBuilder, RabbitMqContainer, RabbitMqConfiguration>(builder).Build();
    }

    public static Dictionary<string, object?> BuildQuorumQueueArguments(string queueName) => new(StringComparer.Ordinal)
    {
        ["x-queue-type"] = "quorum",
        ["x-dead-letter-exchange"] = DeadLetterExchangeName,
        ["x-dead-letter-routing-key"] = queueName,
        ["x-dead-letter-strategy"] = "at-least-once",
        ["x-overflow"] = "reject-publish",
    };

    public static async Task PreDeclareTopologyAsync(
        string rabbitMqUri,
        ComparisonTopologySpec topology,
        string? probeQueueName,
        CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory { Uri = new Uri(rabbitMqUri) };
        await using var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.ExchangeDeclareAsync(
            exchange: DeadLetterExchangeName,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        await DeclareQuorumQueueAndExchangeAsync(channel, topology.Queue1Name, topology.Exchange1Name, cancellationToken).ConfigureAwait(false);

        if (topology.IsTwoHopWorkflow)
        {
            await DeclareQuorumQueueAndExchangeAsync(channel, topology.Queue2Name!, topology.Exchange2Name!, cancellationToken).ConfigureAwait(false);
        }

        if (!string.IsNullOrWhiteSpace(probeQueueName))
        {
            var probeArgs = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["x-queue-type"] = "quorum",
            };
            await channel.QueueDeclareAsync(
                queue: probeQueueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: probeArgs,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            await channel.QueueBindAsync(
                queue: probeQueueName,
                exchange: topology.Exchange1Name,
                routingKey: string.Empty,
                arguments: null,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
    }

    public static async Task DeleteProbeQueueAsync(
        string rabbitMqUri,
        string probeQueueName,
        CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory { Uri = new Uri(rabbitMqUri) };
        await using var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
        await channel.QueueDeleteAsync(probeQueueName, ifUnused: false, ifEmpty: false, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
    }

    public static async Task<BrokerWireProbeResult> ProbeBrokerStateAsync(
        int managementPort,
        ComparisonTopologySpec topology,
        string probeQueueName,
        IComparisonDriver driver,
        CancellationToken cancellationToken)
    {
        using var http = new HttpClient
        {
            BaseAddress = new Uri($"http://127.0.0.1:{managementPort}/"),
            Timeout = TimeSpan.FromSeconds(15),
        };
        var basicAuth = Convert.ToBase64String(
            Encoding.ASCII.GetBytes($"{LoadContainerHelpers.RabbitMqUsername}:{LoadContainerHelpers.RabbitMqPassword}"));
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", basicAuth);

        JsonElement sampleMessage = default;
        var foundSample = false;
        for (var attempt = 0; attempt < 40; attempt++)
        {
            using var getBody = new StringContent(
                "{\"count\":1,\"ackmode\":\"ack_requeue_false\",\"encoding\":\"auto\"}",
                Encoding.UTF8,
                "application/json");
            using var resp = await http.PostAsync(
                $"api/queues/%2F/{Uri.EscapeDataString(probeQueueName)}/get",
                getBody,
                cancellationToken).ConfigureAwait(false);

            if (resp.IsSuccessStatusCode)
            {
                var json = await resp.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                using var doc = JsonDocument.Parse(json);
                if (doc.RootElement.ValueKind == JsonValueKind.Array && doc.RootElement.GetArrayLength() > 0)
                {
                    sampleMessage = doc.RootElement[0].Clone();
                    foundSample = true;
                    break;
                }
            }

            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
        }

        if (!foundSample)
        {
            throw new InvalidOperationException(
                $"Management API wire probe failed: no sample message arrived in probe queue '{probeQueueName}'.");
        }

        var props = sampleMessage.GetProperty("properties");
        var deliveryMode = props.TryGetProperty("delivery_mode", out var dmProp) && dmProp.ValueKind == JsonValueKind.Number
            ? dmProp.GetInt32()
            : 0;
        var payloadBytes = sampleMessage.TryGetProperty("payload_bytes", out var pbProp) && pbProp.ValueKind == JsonValueKind.Number
            ? pbProp.GetInt32()
            : 0;
        var contentType = props.TryGetProperty("content_type", out var ctProp) && ctProp.ValueKind == JsonValueKind.String
            ? ctProp.GetString() ?? string.Empty
            : string.Empty;
        var headerAndPropertyBytesEstimate = Encoding.UTF8.GetByteCount(props.GetRawText());

        if (deliveryMode != 2)
        {
            throw new InvalidOperationException(
                $"[{driver.FrameworkName}] Expected persistent RabbitMQ delivery_mode=2, observed delivery_mode={deliveryMode}.");
        }

        var connectionsJson = await http.GetStringAsync("api/connections", cancellationToken).ConfigureAwait(false);
        var channelsJson = await http.GetStringAsync("api/channels", cancellationToken).ConfigureAwait(false);
        var queuesJson = await http.GetStringAsync("api/queues/%2F", cancellationToken).ConfigureAwait(false);

        int connectionCount;
        int channelCount;
        var queueNames = new List<string>();

        using (var connDoc = JsonDocument.Parse(connectionsJson))
        {
            connectionCount = connDoc.RootElement.ValueKind == JsonValueKind.Array ? connDoc.RootElement.GetArrayLength() : 0;
        }

        using (var chanDoc = JsonDocument.Parse(channelsJson))
        {
            channelCount = chanDoc.RootElement.ValueKind == JsonValueKind.Array ? chanDoc.RootElement.GetArrayLength() : 0;
        }

        using (var queuesDoc = JsonDocument.Parse(queuesJson))
        {
            if (queuesDoc.RootElement.ValueKind == JsonValueKind.Array)
            {
                foreach (var q in queuesDoc.RootElement.EnumerateArray())
                {
                    var name = q.TryGetProperty("name", out var nProp) ? nProp.GetString() ?? string.Empty : string.Empty;
                    if (string.IsNullOrEmpty(name))
                    {
                        continue;
                    }

                    queueNames.Add(name);

                    if (string.Equals(name, topology.Queue1Name, StringComparison.Ordinal)
                        || (topology.IsTwoHopWorkflow && string.Equals(name, topology.Queue2Name, StringComparison.Ordinal)))
                    {
                        var durable = q.TryGetProperty("durable", out var durProp) && durProp.GetBoolean();
                        var qType = q.TryGetProperty("type", out var typeProp) ? typeProp.GetString() : null;
                        if (!durable || !string.Equals(qType, "quorum", StringComparison.OrdinalIgnoreCase))
                        {
                            throw new InvalidOperationException(
                                $"[{driver.FrameworkName}] Queue '{name}' must be durable quorum, observed durable={durable}, type='{qType}'.");
                        }
                    }

                    if (!string.Equals(name, probeQueueName, StringComparison.Ordinal)
                        && (driver.IsMassTransit || driver.IsWolverine))
                    {
                        if (name.EndsWith("_error", StringComparison.OrdinalIgnoreCase)
                            || name.EndsWith("_skipped", StringComparison.OrdinalIgnoreCase)
                            || name.Contains("wolverine", StringComparison.OrdinalIgnoreCase))
                        {
                            throw new InvalidOperationException(
                                $"[{driver.FrameworkName}] Unexpected framework-created queue '{name}' found (auto-provision / error / skip / reply queues must be disabled per R30-3).");
                        }
                    }
                }
            }
        }

        if (!queueNames.Contains(topology.Queue1Name, StringComparer.Ordinal)
            || (topology.IsTwoHopWorkflow && !queueNames.Contains(topology.Queue2Name!, StringComparer.Ordinal)))
        {
            throw new InvalidOperationException(
                $"[{driver.FrameworkName}] Pre-declared queue missing from broker queues: [{string.Join(", ", queueNames)}].");
        }

        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"[comparison-probe] framework={driver.ScenarioLabel} delivery_mode={deliveryMode} wirePayloadBytes={payloadBytes} serializedBodyBytes={driver.SerializedBodyBytes} amqpPropsJsonBytes={headerAndPropertyBytesEstimate} contentType={contentType} connections={connectionCount} channels={channelCount} queues=[{string.Join(",", queueNames.OrderBy(static q => q, StringComparer.Ordinal))}]"));

        return new BrokerWireProbeResult(
            DeliveryMode: deliveryMode,
            PayloadBytes: payloadBytes,
            HeaderAndPropertyBytesEstimate: headerAndPropertyBytesEstimate,
            ContentType: contentType,
            ConnectionCount: connectionCount,
            ChannelCount: channelCount,
            QueueNames: [.. queueNames.OrderBy(static q => q, StringComparer.Ordinal)]);
    }

    private static async Task DeclareQuorumQueueAndExchangeAsync(
        IChannel channel,
        string queueName,
        string exchangeName,
        CancellationToken cancellationToken)
    {
        var dlqName = string.Concat(queueName, DeadLetterSuffix);
        var dlqArgs = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["x-queue-type"] = "quorum",
        };
        await channel.QueueDeclareAsync(
            queue: dlqName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: dlqArgs,
            cancellationToken: cancellationToken).ConfigureAwait(false);
        await channel.QueueBindAsync(
            queue: dlqName,
            exchange: DeadLetterExchangeName,
            routingKey: queueName,
            arguments: null,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        var queueArgs = BuildQuorumQueueArguments(queueName);
        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: queueArgs,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.ExchangeDeclareAsync(
            exchange: exchangeName,
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.QueueBindAsync(
            queue: queueName,
            exchange: exchangeName,
            routingKey: string.Empty,
            arguments: null,
            cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}
