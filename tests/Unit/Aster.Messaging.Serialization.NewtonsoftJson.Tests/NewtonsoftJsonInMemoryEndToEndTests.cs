using System.Text;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Newtonsoft.Json;

namespace Aster.Messaging.Serialization.NewtonsoftJson.Tests;

public sealed class NewtonsoftJsonInMemoryEndToEndTests
{
    public sealed record LegacyBadge(string Label);

    public sealed class LegacyBadgeConverter : JsonConverter<LegacyBadge>
    {
        public override void WriteJson(JsonWriter writer, LegacyBadge? value, JsonSerializer serializer)
        {
            if (value is null)
            {
                writer.WriteNull();
                return;
            }

            writer.WriteValue($"badge:{value.Label}");
        }

        public override LegacyBadge? ReadJson(
            JsonReader reader,
            Type objectType,
            LegacyBadge? existingValue,
            bool hasExistingValue,
            JsonSerializer serializer)
        {
            if (reader.TokenType == JsonToken.Null)
            {
                return null;
            }

            if (reader.Value is not string raw || !raw.StartsWith("badge:", StringComparison.Ordinal))
            {
                throw new JsonSerializationException("Invalid badge payload.");
            }

            return new LegacyBadge(raw["badge:".Length..]);
        }
    }

    [AsterMessage("legacy.invoice.created", 1)]
    public sealed class LegacyInvoiceCreated
    {
        [JsonProperty("legacy_invoice_id")]
        public string InvoiceId { get; init; } = string.Empty;

        public decimal TotalAmount { get; init; }

        public LegacyBadge Badge { get; init; } = new(string.Empty);
    }

    private sealed class CapturingInvoiceConsumer(
        TaskCompletionSource<(LegacyInvoiceCreated Message, MessageEnvelope Envelope)> tcs)
        : IConsumer<LegacyInvoiceCreated>
    {
        public Task Consume(ConsumeContext<LegacyInvoiceCreated> context)
        {
            tcs.TrySetResult((context.Message, context.Envelope));
            return Task.CompletedTask;
        }
    }

    [Fact]
    public void UseNewtonsoftJson_NullBuilder_ThrowsArgumentNullException()
    {
        AsterMessagingBuilder builder = null!;
        Assert.Throws<ArgumentNullException>(() => builder.UseNewtonsoftJson());
    }

    [Fact]
    public void UseNewtonsoftJson_TypeNameHandlingWithoutBinder_ThrowsArgumentException()
    {
        var services = new ServiceCollection();

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<InMemoryTransport>("default");
                m.UseNewtonsoftJson(s => s.TypeNameHandling = TypeNameHandling.Auto);
            }));
    }

    [Fact]
    public async Task EndToEnd_InMemory_PublishAndConsume_UsesNewtonsoftJsonSerializer()
    {
        var tcs = new TaskCompletionSource<(LegacyInvoiceCreated Message, MessageEnvelope Envelope)>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings());
        builder.Services.AddSingleton(tcs);
        builder.Services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("default");
            m.UseNewtonsoftJson(settings =>
            {
                settings.Converters.Add(new LegacyBadgeConverter());
            });
            m.AddConsumer<CapturingInvoiceConsumer>();
        });

        using var host = builder.Build();

        Assert.IsType<NewtonsoftJsonMessageSerializer>(
            host.Services.GetRequiredService<IMessageSerializer>());

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new LegacyInvoiceCreated
        {
            InvoiceId = "INV-2026-001",
            TotalAmount = 550.25m,
            Badge = new LegacyBadge("PRIORITY"),
        });

        var (consumed, envelope) = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal("application/json", envelope.ContentType);
        var wireJson = Encoding.UTF8.GetString(envelope.Body.Span);
        Assert.Contains("\"legacy_invoice_id\":\"INV-2026-001\"", wireJson, StringComparison.Ordinal);
        Assert.Contains("\"TotalAmount\":550.25", wireJson, StringComparison.Ordinal);
        Assert.Contains("\"Badge\":\"badge:PRIORITY\"", wireJson, StringComparison.Ordinal);

        Assert.Equal("INV-2026-001", consumed.InvoiceId);
        Assert.Equal(550.25m, consumed.TotalAmount);
        Assert.Equal("PRIORITY", consumed.Badge.Label);

        await host.StopAsync();
    }
}
