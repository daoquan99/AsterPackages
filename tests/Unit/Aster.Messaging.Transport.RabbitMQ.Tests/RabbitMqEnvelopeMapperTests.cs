using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqEnvelopeMapperTests
{
    [Fact]
    public void FromDelivery_ByteHeaders_DecodesSchemaVersionTimestampAndSharedEmptyHeaders()
    {
        var createdAt = new DateTimeOffset(2026, 12, 3, 2, 15, 30, 123, TimeSpan.Zero);
        var props = new BasicProperties
        {
            MessageId = "msg-1",
            Type = "orders.created",
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [RabbitMqEnvelopeMapper.HeaderSchemaVersion] = Encoding.UTF8.GetBytes("2"),
                [RabbitMqEnvelopeMapper.HeaderCreatedAt] = Encoding.UTF8.GetBytes(createdAt.ToString("O")),
            },
        };

        var ea = new BasicDeliverEventArgs(
            consumerTag: "ctag",
            deliveryTag: 1,
            redelivered: false,
            exchange: "aster.orders.created.v2",
            routingKey: string.Empty,
            properties: props,
            body: Encoding.UTF8.GetBytes("{\"id\":1}"));

        var msg1 = RabbitMqEnvelopeMapper.FromDelivery(ea, ea.Body.ToArray(), "rmq", "orders", TimeProvider.System);
        var msg2 = RabbitMqEnvelopeMapper.FromDelivery(ea, ea.Body.ToArray(), "rmq", "orders", TimeProvider.System);

        Assert.Equal(2, msg1.Envelope.SchemaVersion);
        Assert.Equal(createdAt, msg1.Envelope.CreatedAtUtc);
        Assert.Empty(msg1.Envelope.Headers);
        Assert.Same(msg1.Envelope.Headers, msg2.Envelope.Headers);
    }

    [Fact]
    public void FromDelivery_UserHeadersIncludingEscapedXPrefix_Preserved()
    {
        var props = new BasicProperties
        {
            MessageId = "msg-2",
            Type = "orders.created",
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [RabbitMqEnvelopeMapper.HeaderSchemaVersion] = Encoding.UTF8.GetBytes("1"),
                [RabbitMqEnvelopeMapper.HeaderCreatedAt] = Encoding.UTF8.GetBytes("2026-12-03T00:00:00.0000000+00:00"),
                ["aster-u-x-custom"] = Encoding.UTF8.GetBytes("val-1"),
                ["tenant-note"] = Encoding.UTF8.GetBytes("note-1"),
            },
        };

        var ea = new BasicDeliverEventArgs("ctag", 2, false, "ex", "", props, ReadOnlyMemory<byte>.Empty);
        var msg = RabbitMqEnvelopeMapper.FromDelivery(ea, [], "rmq", "orders", TimeProvider.System);

        Assert.Equal("val-1", msg.Envelope.Headers["x-custom"]);
        Assert.Equal("note-1", msg.Envelope.Headers["tenant-note"]);
    }

    [Fact]
    public void FromDelivery_InvalidUtf8InHeader_ThrowsMessageRejectedException()
    {
        var props = new BasicProperties
        {
            MessageId = "msg-bad",
            Type = "orders.created",
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [RabbitMqEnvelopeMapper.HeaderSchemaVersion] = new byte[] { 0xFF, 0xFE },
                [RabbitMqEnvelopeMapper.HeaderCreatedAt] = Encoding.UTF8.GetBytes("2026-12-03T00:00:00+00:00"),
            },
        };

        var ea = new BasicDeliverEventArgs("ctag", 3, false, "ex", "", props, ReadOnlyMemory<byte>.Empty);
        Assert.Throws<MessageRejectedException>(() =>
            RabbitMqEnvelopeMapper.FromDelivery(ea, [], "rmq", "orders", TimeProvider.System));
    }
}
