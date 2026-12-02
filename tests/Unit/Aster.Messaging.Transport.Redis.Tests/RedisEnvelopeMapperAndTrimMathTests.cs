using System.Globalization;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis.Tests;

public sealed class RedisEnvelopeMapperAndTrimMathTests
{
    [Fact]
    public void Mapper_RoundTrip_AllFields()
    {
        var createdAt = new DateTimeOffset(2026, 5, 1, 12, 30, 45, TimeSpan.Zero);
        var payloadBytes = new byte[] { 0x00, 0xFF, 0x80, 0x01, 0x7F, (byte)'A' };
        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["tracestate"] = "congo=t61rcWkgMzE",
            [AsterHeaders.ReplyTo] = "reply-endpoint",
            [AsterHeaders.InReplyTo] = "corr-001",
            ["custom-a"] = "alpha",
            ["custom-b"] = "beta",
        };

        var envelope = new MessageEnvelope(
            MessageId: "msg-42",
            MessageType: "orders.created",
            SchemaVersion: 3,
            ContentType: "application/octet-stream",
            CreatedAtUtc: createdAt,
            CorrelationId: "corr-42",
            CausationId: "cause-41",
            TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            TenantId: "tenant-9",
            PartitionKey: "pk-9",
            Headers: headers,
            Body: payloadBytes);

        var entries = RedisEnvelopeMapper.ToStreamEntries(envelope);

        // Mutating source payload buffer after mapping must not alter mapped wire bytes.
        payloadBytes[1] = 0x11;

        var streamEntry = new StreamEntry("1700000000000-0", entries);
        var mapped = RedisEnvelopeMapper.FromStreamEntry(streamEntry);

        Assert.Equal("msg-42", mapped.Envelope.MessageId);
        Assert.Equal("orders.created", mapped.Envelope.MessageType);
        Assert.Equal(3, mapped.Envelope.SchemaVersion);
        Assert.Equal("application/octet-stream", mapped.Envelope.ContentType);
        Assert.Equal(createdAt, mapped.Envelope.CreatedAtUtc);
        Assert.Equal("corr-42", mapped.Envelope.CorrelationId);
        Assert.Equal("cause-41", mapped.Envelope.CausationId);
        Assert.Equal("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", mapped.Envelope.TraceParent);
        Assert.Equal("tenant-9", mapped.Envelope.TenantId);
        Assert.Equal("pk-9", mapped.Envelope.PartitionKey);
        Assert.Equal(new byte[] { 0x00, 0xFF, 0x80, 0x01, 0x7F, (byte)'A' }, mapped.Envelope.Body.ToArray());

        Assert.Equal("congo=t61rcWkgMzE", mapped.Envelope.Headers["tracestate"]);
        Assert.Equal("alpha", mapped.Envelope.Headers["custom-a"]);
        Assert.Equal("beta", mapped.Envelope.Headers["custom-b"]);

        // ReplyTo / InReplyTo map via rt / irt properties, not duplicated inside Headers dictionary.
        Assert.Equal("reply-endpoint", mapped.ReplyTo);
        Assert.Equal("corr-001", mapped.InReplyTo);
        Assert.False(mapped.Envelope.Headers.ContainsKey(AsterHeaders.ReplyTo));
        Assert.False(mapped.Envelope.Headers.ContainsKey(AsterHeaders.InReplyTo));
        Assert.False(mapped.Envelope.Headers.ContainsKey("ts"));
    }

    [Fact]
    public void Mapper_UnknownOrMissingField_Rejected()
    {
        var baseEntries = CreateValidEntries();

        // Missing any required field rejects.
        foreach (var required in new[] { "id", "type", "ver", "ct", "created", "body" })
        {
            var subset = baseEntries.Where(e => e.Name.ToString() != required).ToArray();
            Assert.Throws<MessageRejectedException>(() =>
                RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", subset)));
        }

        // Duplicate field name rejects.
        var duplicated = baseEntries.Append(new NameValueEntry("id", "other-id")).ToArray();
        Assert.Throws<MessageRejectedException>(() =>
            RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", duplicated)));

        // Invalid SchemaVersion rejects.
        var badVer = baseEntries.Where(e => e.Name != "ver").Append(new NameValueEntry("ver", "not-an-int")).ToArray();
        Assert.Throws<MessageRejectedException>(() =>
            RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", badVer)));

        // Invalid CreatedAtUtc rejects.
        var badDate = baseEntries.Where(e => e.Name != "created").Append(new NameValueEntry("created", "not-a-date")).ToArray();
        Assert.Throws<MessageRejectedException>(() =>
            RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", badDate)));

        // Empty header suffix "h:" rejects.
        var emptyHeaderName = baseEntries.Append(new NameValueEntry("h:", "val")).ToArray();
        Assert.Throws<MessageRejectedException>(() =>
            RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", emptyHeaderName)));

        // Unknown non-aster-* field rejects.
        var unknownField = baseEntries.Append(new NameValueEntry("unexpected", "val")).ToArray();
        Assert.Throws<MessageRejectedException>(() =>
            RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", unknownField)));

        // Forward-compatible aster-* metadata fields are safely ignored.
        var futureMetadata = baseEntries.Append(new NameValueEntry("aster-future-extension", "1")).ToArray();
        var ok = RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", futureMetadata));
        Assert.Equal("msg-1", ok.Envelope.MessageId);

        // Invalid UTF-8 in string metadata field rejects.
        var invalidUtf8 = baseEntries.Where(e => e.Name != "type").Append(new NameValueEntry("type", new byte[] { 0xFF, 0xFE })).ToArray();
        Assert.Throws<MessageRejectedException>(() =>
            RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("1-0", invalidUtf8)));
    }

    [Fact]
    public void Mapper_DeadLetterAndRequeue_PreservesOriginalAndStripsDlqFields()
    {
        var entries = CreateValidEntries()
            .Append(new NameValueEntry("h:x-trace", "abc"))
            .ToArray();
        var original = new StreamEntry("100-5", entries);

        var dlqEntries = RedisEnvelopeMapper.CreateDeadLetterEntries(
            original,
            reason: "consumer-faulted",
            exceptionType: "System.InvalidOperationException",
            originalStream: "{aster}:{e:orders}",
            originalId: "100-5");

        var dlqEntry = new StreamEntry("200-0", dlqEntries);
        var info = RedisEnvelopeMapper.ToDeadLetterMessageInfo(dlqEntry);
        Assert.Equal("msg-1", info.MessageId);
        Assert.Equal("orders.created", info.MessageType);
        Assert.Equal(1, info.SchemaVersion);
        Assert.Equal("consumer-faulted", info.Reason);
        Assert.Equal("System.InvalidOperationException", info.ExceptionType);
        Assert.Null(info.CorrelationId);

        var requeueEntries = RedisEnvelopeMapper.CreateRequeueEntries(dlqEntry);
        var requeuedNames = requeueEntries.Select(e => e.Name.ToString()).ToHashSet(StringComparer.Ordinal);
        Assert.DoesNotContain(AsterHeaders.DeadLetterReason, requeuedNames);
        Assert.DoesNotContain(AsterHeaders.ExceptionType, requeuedNames);
        Assert.DoesNotContain("aster-original-stream", requeuedNames);
        Assert.DoesNotContain("aster-original-id", requeuedNames);
        Assert.DoesNotContain(AsterHeaders.OriginalEndpoint, requeuedNames);

        var roundTripped = RedisEnvelopeMapper.FromStreamEntry(new StreamEntry("201-0", requeueEntries));
        Assert.Equal("msg-1", roundTripped.Envelope.MessageId);
        Assert.Equal("abc", roundTripped.Envelope.Headers["x-trace"]);
        Assert.Equal("hello"u8.ToArray(), roundTripped.Envelope.Body.ToArray());
    }

    [Fact]
    public void TrimMath_MinIdAcrossGroups()
    {
        // Numeric comparison across ms and seq boundaries.
        Assert.True(RedisStreamId.Parse("9-99") < RedisStreamId.Parse("10-0"));
        Assert.True(RedisStreamId.Parse("100-9") < RedisStreamId.Parse("100-10"));

        // Zero groups: signal full stream wipe (null SafeMinId with ShouldEmptyStream == true).
        var noGroups = RedisStreamMath.ComputeTrimTarget([], new Dictionary<string, RedisPendingSummary>());
        Assert.True(noGroups.ShouldEmptyStream);
        Assert.Null(noGroups.MinId);

        // Single group with no pending: uses LastDeliveredId.
        var g1 = new RedisStreamGroupMetadata("g1", 1, 0, "100-5");
        var res1 = RedisStreamMath.ComputeTrimTarget([g1], new Dictionary<string, RedisPendingSummary>());
        Assert.False(res1.ShouldEmptyStream);
        Assert.Equal(RedisStreamId.Parse("100-5"), res1.MinId);

        // Pending < LastDeliveredId: LowestPendingId wins so pending entries are never trimmed.
        var g2 = new RedisStreamGroupMetadata("g2", 1, 2, "120-0");
        var pending2 = new Dictionary<string, RedisPendingSummary>
        {
            ["g2"] = new RedisPendingSummary(2, "95-3", "110-0"),
        };
        var res2 = RedisStreamMath.ComputeTrimTarget([g2], pending2);
        Assert.Equal(RedisStreamId.Parse("95-3"), res2.MinId);

        // Multiple groups: minimum across all groups; unstarted group (0-0) prevents trimming anything.
        var g3 = new RedisStreamGroupMetadata("g3", 1, 0, "0-0");
        var res3 = RedisStreamMath.ComputeTrimTarget([g1, g2, g3], pending2);
        Assert.Equal(RedisStreamId.Zero, res3.MinId);

        // Two active groups where slower group has older pending entry.
        var g4 = new RedisStreamGroupMetadata("g4", 1, 1, "200-0");
        var pending4 = new Dictionary<string, RedisPendingSummary>
        {
            ["g2"] = new RedisPendingSummary(2, "95-3", "110-0"),
            ["g4"] = new RedisPendingSummary(1, "190-1", "190-1"),
        };
        var res4 = RedisStreamMath.ComputeTrimTarget([g2, g4], pending4);
        Assert.Equal(RedisStreamId.Parse("95-3"), res4.MinId);
    }

    private static NameValueEntry[] CreateValidEntries() =>
    [
        new NameValueEntry("id", "msg-1"),
        new NameValueEntry("type", "orders.created"),
        new NameValueEntry("ver", "1"),
        new NameValueEntry("ct", "text/plain"),
        new NameValueEntry("created", DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture)),
        new NameValueEntry("body", Encoding.UTF8.GetBytes("hello")),
    ];
}
