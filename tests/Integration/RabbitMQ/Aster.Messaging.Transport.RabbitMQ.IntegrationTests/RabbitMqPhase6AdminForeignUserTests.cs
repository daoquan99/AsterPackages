using System.Globalization;
using System.Net.Http.Json;
using System.Text;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

/// <summary>
/// Security fix round 1 (P1-1): DLQ admin copies must not carry broker-validated or expiring basic properties
/// (user-id, expiration, app-id, priority, reply-to) of the original publisher.
/// </summary>
[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqPhase6AdminForeignUserTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

    private static EndpointDefinition Endpoint() => new("p6-foreign-" + Guid.NewGuid().ToString("N"), "rmq",
        [new MessageContractId("phase6.foreign", 1)], 1, 1, true);

    private async Task<string> CreateForeignUserUriAsync(string vhost)
    {
        var user = "p6-user-" + Guid.NewGuid().ToString("N");
        var password = Guid.NewGuid().ToString("N");
        using var created = await fixture.ManagementClient.PutAsJsonAsync(
            $"users/{Uri.EscapeDataString(user)}", new Dictionary<string, string> { ["password"] = password, ["tags"] = "" });
        created.EnsureSuccessStatusCode();
        using var permitted = await fixture.ManagementClient.PutAsJsonAsync(
            $"permissions/{Uri.EscapeDataString(vhost)}/{Uri.EscapeDataString(user)}",
            new Dictionary<string, string> { ["configure"] = ".*", ["write"] = ".*", ["read"] = ".*" });
        permitted.EnsureSuccessStatusCode();
        return $"amqp://{user}:{password}@{fixture.Hostname}:{fixture.AmqpPort.ToString(CultureInfo.InvariantCulture)}/{Uri.EscapeDataString(vhost)}";
    }

    private static async Task<(string MessageId, string CorrelationId, long UnixTimestamp, byte[] Body)> SeedFromForeignUserAsync(string foreignUri, string queue)
    {
        var user = new Uri(foreignUri).UserInfo.Split(':')[0];
        var messageId = "foreign-" + Guid.NewGuid().ToString("N");
        var correlationId = "foreign-corr-" + Guid.NewGuid().ToString("N");
        var unixTimestamp = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var body = Encoding.UTF8.GetBytes("{\"value\":\"foreign\"}");
        var properties = new BasicProperties
        {
            MessageId = messageId,
            CorrelationId = correlationId,
            ContentType = "application/json",
            Type = "phase6.foreign",
            Timestamp = new AmqpTimestamp(unixTimestamp),
            DeliveryMode = DeliveryModes.Persistent,
            UserId = user,
            AppId = "foreign-app",
            Expiration = "600000",
            Priority = 3,
            ReplyTo = "foreign-reply",
            Headers = new Dictionary<string, object?>
            {
                ["aster-schema-version"] = "1",
                ["aster-created-at"] = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
            },
        };
        await using var connection = await new ConnectionFactory { Uri = new Uri(foreignUri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true));
        await channel.BasicPublishAsync("", queue, true, properties, body);
        return (messageId, correlationId, unixTimestamp, body);
    }

    private static async Task<BasicGetResult> GetEventuallyAsync(IChannel channel, string queue)
    {
        using var timeout = new CancellationTokenSource(SafetyTimeout);
        while (true)
        {
            var result = await channel.BasicGetAsync(queue, true, timeout.Token);
            if (result is not null)
            {
                return result;
            }
            await Task.Yield();
        }
    }

    [Fact]
    public async Task Dlq_Inspect_MessageWithForeignUserId_RotatesWithoutUserId_CountPreserved()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var (messageId, correlationId, unixTimestamp, body) = await SeedFromForeignUserAsync(await CreateForeignUserUriAsync(vhost), dlq);

        var infos = await ((IDeadLetterQueueAdmin)transport).Inspect(endpoint.Name, 10);

        var info = Assert.Single(infos);
        Assert.Equal(messageId, info.MessageId);
        Assert.Equal(correlationId, info.CorrelationId);
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        Assert.Equal(1u, (await channel.QueueDeclarePassiveAsync(dlq)).MessageCount);
        var rotated = await GetEventuallyAsync(channel, dlq);
        Assert.Equal(messageId, rotated.BasicProperties.MessageId);
        Assert.Equal(correlationId, rotated.BasicProperties.CorrelationId);
        Assert.Equal("application/json", rotated.BasicProperties.ContentType);
        Assert.Equal("phase6.foreign", rotated.BasicProperties.Type);
        Assert.True(rotated.BasicProperties.IsTimestampPresent());
        Assert.Equal(unixTimestamp, rotated.BasicProperties.Timestamp.UnixTime);
        Assert.Equal(body, rotated.Body.ToArray());
        Assert.Null(rotated.BasicProperties.UserId);
        Assert.Null(rotated.BasicProperties.Expiration);
        Assert.Null(rotated.BasicProperties.AppId);
        Assert.Null(rotated.BasicProperties.ReplyTo);
        Assert.False(rotated.BasicProperties.IsPriorityPresent());
        Assert.Equal(DeliveryModes.Persistent, rotated.BasicProperties.DeliveryMode);
    }

    [Fact]
    public async Task Dlq_Requeue_MessageWithForeignUserId_MovedToEndpoint_WithoutUserId()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var (messageId, correlationId, unixTimestamp, body) = await SeedFromForeignUserAsync(await CreateForeignUserUriAsync(vhost), dlq);

        var requeued = await ((IDeadLetterQueueAdmin)transport).Requeue(endpoint.Name, 10);

        Assert.Equal(1, requeued);
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        var moved = await GetEventuallyAsync(channel, endpoint.Name);
        Assert.Equal(messageId, moved.BasicProperties.MessageId);
        Assert.Equal(correlationId, moved.BasicProperties.CorrelationId);
        Assert.Equal("application/json", moved.BasicProperties.ContentType);
        Assert.Equal("phase6.foreign", moved.BasicProperties.Type);
        Assert.True(moved.BasicProperties.IsTimestampPresent());
        Assert.Equal(unixTimestamp, moved.BasicProperties.Timestamp.UnixTime);
        Assert.Equal(body, moved.Body.ToArray());
        Assert.Null(moved.BasicProperties.UserId);
        Assert.Null(moved.BasicProperties.Expiration);
        Assert.Null(moved.BasicProperties.AppId);
        Assert.Null(moved.BasicProperties.ReplyTo);
        Assert.False(moved.BasicProperties.IsPriorityPresent());
        Assert.Equal(0u, (await channel.QueueDeclarePassiveAsync(dlq)).MessageCount);
    }

    [Fact]
    public async Task Dlq_Requeue_FailsOnMessageWithForeignUserId_RotatesToDlqWithoutUserId_No406()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport().ConnectionString(uri);
        await transport.Start("rmq");
        var endpoint = Endpoint();
        await transport.Provisioner.Provision(endpoint);
        var dlq = endpoint.Name + ".dead-letter";
        var (messageId, correlationId, unixTimestamp, body) = await SeedFromForeignUserAsync(await CreateForeignUserUriAsync(vhost), dlq);
        await using var connection = await new ConnectionFactory { Uri = new Uri(uri) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeleteAsync(endpoint.Name, false, false);

        await Assert.ThrowsAsync<MessagingException>(() => ((IDeadLetterQueueAdmin)transport).Requeue(endpoint.Name, 10));

        Assert.Equal(1u, (await channel.QueueDeclarePassiveAsync(dlq)).MessageCount);
        var rotated = await GetEventuallyAsync(channel, dlq);
        Assert.Equal(messageId, rotated.BasicProperties.MessageId);
        Assert.Equal(correlationId, rotated.BasicProperties.CorrelationId);
        Assert.Equal("application/json", rotated.BasicProperties.ContentType);
        Assert.Equal("phase6.foreign", rotated.BasicProperties.Type);
        Assert.True(rotated.BasicProperties.IsTimestampPresent());
        Assert.Equal(unixTimestamp, rotated.BasicProperties.Timestamp.UnixTime);
        Assert.Equal(body, rotated.Body.ToArray());
        Assert.Null(rotated.BasicProperties.UserId);
        Assert.Null(rotated.BasicProperties.Expiration);
        Assert.Null(rotated.BasicProperties.AppId);
        Assert.Null(rotated.BasicProperties.ReplyTo);
        Assert.False(rotated.BasicProperties.IsPriorityPresent());
    }
}
