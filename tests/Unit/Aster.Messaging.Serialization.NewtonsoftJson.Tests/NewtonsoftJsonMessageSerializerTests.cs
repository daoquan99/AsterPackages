using System.Buffers;
using System.Globalization;
using System.Text;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;
using Newtonsoft.Json.Linq;
using Newtonsoft.Json.Serialization;

namespace Aster.Messaging.Serialization.NewtonsoftJson.Tests;

public sealed class NewtonsoftJsonMessageSerializerTests
{
    private const string FixedRejectedMessage = "Message payload could not be deserialized.";

    public enum OrderPriority
    {
        Standard = 0,
        Express = 1,
    }

    public sealed record CustomerSnapshot(string FullName, int Tier);

    public sealed record OrderLine(string Sku, int Quantity);

    public sealed record ComplexOrderEnvelope(
        Guid CorrelationId,
        DateTimeOffset CreatedAtUtc,
        decimal TotalAmount,
        OrderPriority Priority,
        CustomerSnapshot Customer,
        List<OrderLine> Lines);

    public sealed class LegacyTag
    {
        public string Code { get; init; } = string.Empty;
    }

    public sealed class LegacyTagConverter : JsonConverter<LegacyTag>
    {
        public override void WriteJson(JsonWriter writer, LegacyTag? value, JsonSerializer serializer)
        {
            if (value is null)
            {
                writer.WriteNull();
                return;
            }

            writer.WriteValue($"TAG:{value.Code}");
        }

        public override LegacyTag? ReadJson(
            JsonReader reader,
            Type objectType,
            LegacyTag? existingValue,
            bool hasExistingValue,
            JsonSerializer serializer)
        {
            if (reader.TokenType == JsonToken.Null)
            {
                return null;
            }

            if (reader.Value is not string raw || !raw.StartsWith("TAG:", StringComparison.Ordinal))
            {
                throw new JsonSerializationException("Invalid tag payload.");
            }

            return new LegacyTag { Code = raw["TAG:".Length..] };
        }
    }

    public sealed class LegacyOrderLine
    {
        public string Sku { get; init; } = string.Empty;

        public int Quantity { get; init; }
    }

    public sealed class LegacyCustomer
    {
        public string FullName { get; init; } = string.Empty;

        public int Tier { get; init; }
    }

    public sealed class LegacyOrderCreated
    {
        [JsonProperty("legacy_order_id")]
        public string OrderId { get; init; } = string.Empty;

        public decimal Amount { get; init; }

        public string Currency { get; init; } = string.Empty;

        [JsonConverter(typeof(StringEnumConverter))]
        public OrderPriority Priority { get; init; }

        public DateTimeOffset CreatedAt { get; init; }

        public Guid CorrelationGuid { get; init; }

        public List<LegacyOrderLine> Items { get; init; } = [];

        public LegacyCustomer Customer { get; init; } = new();
    }

    public sealed class TaggedMessage
    {
        [JsonProperty("legacy_name")]
        public string LegacyName { get; init; } = string.Empty;

        public LegacyTag Tag { get; init; } = new();
    }

    public abstract class PolymorphicPayload;

    public sealed class AllowedSubPayload : PolymorphicPayload
    {
        public string Detail { get; init; } = string.Empty;
    }

    public sealed class ForbiddenSubPayload : PolymorphicPayload
    {
        public string Secret { get; init; } = string.Empty;
    }

    public sealed class PolymorphicEnvelope
    {
        public PolymorphicPayload? Payload { get; init; }
    }

    public sealed class PropertyAttributeEnvelope
    {
        [JsonProperty(TypeNameHandling = TypeNameHandling.All)]
        public object? Payload { get; init; }
    }

    public sealed class ItemAttributeEnvelope
    {
        [JsonProperty(ItemTypeNameHandling = TypeNameHandling.All)]
        public List<object> Items { get; init; } = [];
    }

    [JsonObject(ItemTypeNameHandling = TypeNameHandling.All)]
    public sealed class ObjectAttributeEnvelope
    {
        public object? Payload { get; init; }
    }

    public sealed class ResolverTargetEnvelope
    {
        public object? Payload { get; init; }
    }

    private sealed class PropertyTypeNameHandlingResolver : DefaultContractResolver
    {
        protected override JsonProperty CreateProperty(
            System.Reflection.MemberInfo member,
            MemberSerialization memberSerialization)
        {
            var property = base.CreateProperty(member, memberSerialization);
            if (property.DeclaringType == typeof(ResolverTargetEnvelope)
                && string.Equals(property.PropertyName, nameof(ResolverTargetEnvelope.Payload), StringComparison.Ordinal))
            {
                property.TypeNameHandling = TypeNameHandling.All;
            }

            return property;
        }
    }

    private sealed class EmptySubclassDefaultSerializationBinder : DefaultSerializationBinder;

    private sealed class ThrowingConverter(Func<Exception> exceptionFactory) : JsonConverter
    {
        public override bool CanConvert(Type objectType) => objectType == typeof(TaggedMessage);

        public override void WriteJson(JsonWriter writer, object? value, JsonSerializer serializer) =>
            writer.WriteNull();

        public override object? ReadJson(
            JsonReader reader,
            Type objectType,
            object? existingValue,
            JsonSerializer serializer) =>
            throw exceptionFactory();
    }

    private sealed class WrongTypeReturningConverter : JsonConverter
    {
        public override bool CanConvert(Type objectType) => objectType == typeof(TaggedMessage);

        public override void WriteJson(JsonWriter writer, object? value, JsonSerializer serializer) =>
            writer.WriteNull();

        public override object? ReadJson(
            JsonReader reader,
            Type objectType,
            object? existingValue,
            JsonSerializer serializer) =>
            "not-a-tagged-message";
    }

    private sealed class NonArrayMemoryManager(byte[] data) : MemoryManager<byte>
    {
        public override Span<byte> GetSpan() => data.AsSpan();

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }

    [Fact]
    public void ContentType_IsApplicationJson()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        Assert.Equal("application/json", serializer.ContentType);
    }

    [Fact]
    public void Serialize_And_Deserialize_NullArguments_ThrowArgumentNullException()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        var msg = new TaggedMessage { LegacyName = "x", Tag = new LegacyTag { Code = "a" } };

        Assert.Throws<ArgumentNullException>(() => serializer.Serialize(null!, typeof(TaggedMessage)));
        Assert.Throws<ArgumentNullException>(() => serializer.Serialize(msg, null!));
        Assert.Throws<ArgumentNullException>(() => serializer.Deserialize(ReadOnlyMemory<byte>.Empty, null!));
    }

    [Fact]
    public void RoundTrip_NestedRecordsListEnumDateTimeOffsetDecimalGuid_PreservesAllValues()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        var original = new ComplexOrderEnvelope(
            CorrelationId: Guid.Parse("a1b2c3d4-e5f6-4789-9abc-def012345678"),
            CreatedAtUtc: new DateTimeOffset(2026, 6, 15, 14, 22, 33, TimeSpan.FromHours(7)),
            TotalAmount: 98765.4321m,
            Priority: OrderPriority.Express,
            Customer: new CustomerSnapshot("Tran Thi B", 3),
            Lines:
            [
                new OrderLine("ITEM-1", 4),
                new OrderLine("ITEM-2", 9),
            ]);

        var bytes = serializer.Serialize(original, typeof(ComplexOrderEnvelope));

        // Verify UTF-8 without BOM and compact formatting by default.
        var span = bytes.Span;
        Assert.True(span.Length >= 3);
        Assert.False(span[0] == 0xEF && span[1] == 0xBB && span[2] == 0xBF);
        var json = Encoding.UTF8.GetString(span);
        Assert.DoesNotContain("\n", json, StringComparison.Ordinal);
        Assert.Contains("\"CorrelationId\":", json, StringComparison.Ordinal);
        Assert.Contains("\"TotalAmount\":98765.4321", json, StringComparison.Ordinal);

        var roundTripped = Assert.IsType<ComplexOrderEnvelope>(
            serializer.Deserialize(bytes, typeof(ComplexOrderEnvelope)));

        Assert.Equal(original.CorrelationId, roundTripped.CorrelationId);
        Assert.Equal(original.CreatedAtUtc, roundTripped.CreatedAtUtc);
        Assert.Equal(original.TotalAmount, roundTripped.TotalAmount);
        Assert.Equal(original.Priority, roundTripped.Priority);
        Assert.Equal(original.Customer, roundTripped.Customer);
        Assert.Equal(original.Lines, roundTripped.Lines);
    }

    [Fact]
    public void Defaults_PreserveNewtonsoftPascalCase_JsonProperty_And_CustomConverters()
    {
        var settings = new JsonSerializerSettings();
        settings.Converters.Add(new LegacyTagConverter());
        var serializer = new NewtonsoftJsonMessageSerializer(settings);

        var message = new TaggedMessage
        {
            LegacyName = "legacy-customer-42",
            Tag = new LegacyTag { Code = "VIP" },
        };

        var bytes = serializer.Serialize(message, typeof(TaggedMessage));
        var json = Encoding.UTF8.GetString(bytes.Span);

        Assert.Contains("\"legacy_name\":\"legacy-customer-42\"", json, StringComparison.Ordinal);
        Assert.Contains("\"Tag\":\"TAG:VIP\"", json, StringComparison.Ordinal);
        Assert.DoesNotContain("\"LegacyName\"", json, StringComparison.Ordinal);

        var deserialized = Assert.IsType<TaggedMessage>(
            serializer.Deserialize(bytes, typeof(TaggedMessage)));

        Assert.Equal("legacy-customer-42", deserialized.LegacyName);
        Assert.Equal("VIP", deserialized.Tag.Code);
    }

    [Fact]
    public void GoldenFiles_LegacyPascalCaseWithExtrasAndIgnoredType_ParseAndReserializeMatchingCanonical()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        var withExtrasBytes = File.ReadAllBytes(
            Path.Combine(AppContext.BaseDirectory, "TestData", "legacy", "legacy-order-with-extras.json"));
        var canonicalJson = File.ReadAllText(
            Path.Combine(AppContext.BaseDirectory, "TestData", "legacy", "legacy-order-canonical.json"));

        var parsed = Assert.IsType<LegacyOrderCreated>(
            serializer.Deserialize(withExtrasBytes, typeof(LegacyOrderCreated)));

        Assert.Equal("ORD-1998", parsed.OrderId);
        Assert.Equal(1234.56m, parsed.Amount);
        Assert.Equal("USD", parsed.Currency);
        Assert.Equal(OrderPriority.Express, parsed.Priority);
        Assert.Equal(DateTimeOffset.Parse("2026-01-15T08:30:00+07:00", CultureInfo.InvariantCulture), parsed.CreatedAt);
        Assert.Equal(Guid.Parse("d2f7a3c4-1122-4455-8899-aabbccddeeff"), parsed.CorrelationGuid);
        var line = Assert.Single(parsed.Items);
        Assert.Equal("SKU-01", line.Sku);
        Assert.Equal(2, line.Quantity);
        Assert.Equal("Nguyen Van A", parsed.Customer.FullName);
        Assert.Equal(2, parsed.Customer.Tier);

        var reserialized = serializer.Serialize(parsed, typeof(LegacyOrderCreated));
        var actualToken = ParseNormalized(Encoding.UTF8.GetString(reserialized.Span));
        var expectedToken = ParseNormalized(canonicalJson);

        Assert.True(
            JToken.DeepEquals(expectedToken, actualToken),
            $"Normalized JSON mismatch. Actual: {actualToken.ToString(Formatting.None)}");
    }

    [Theory]
    [InlineData(TypeNameHandling.Objects)]
    [InlineData(TypeNameHandling.Arrays)]
    [InlineData(TypeNameHandling.All)]
    [InlineData(TypeNameHandling.Auto)]
    public void Ctor_TypeNameHandlingWithoutBinder_ThrowsArgumentException(TypeNameHandling handling)
    {
        var settings = new JsonSerializerSettings { TypeNameHandling = handling };
        Assert.Throws<ArgumentException>(() => new NewtonsoftJsonMessageSerializer(settings));
    }

    [Theory]
    [InlineData(TypeNameHandling.Auto)]
    [InlineData(TypeNameHandling.All)]
    public void Ctor_TypeNameHandlingWithDefaultSerializationBinder_ThrowsArgumentException(TypeNameHandling handling)
    {
        var settings = new JsonSerializerSettings
        {
            TypeNameHandling = handling,
            SerializationBinder = new DefaultSerializationBinder(),
        };

        Assert.Throws<ArgumentException>(() => new NewtonsoftJsonMessageSerializer(settings));
    }

    [Fact]
    public void TypeNameHandling_WithAllowListSerializationBinder_AllowsListedType_AndRejectsUnlistedType()
    {
        var allowListedSettings = new JsonSerializerSettings
        {
            TypeNameHandling = TypeNameHandling.Auto,
            SerializationBinder = new AllowListSerializationBinder([typeof(AllowedSubPayload)]),
        };
        var serializer = new NewtonsoftJsonMessageSerializer(allowListedSettings);

        var validEnvelope = new PolymorphicEnvelope
        {
            Payload = new AllowedSubPayload { Detail = "ok" },
        };

        var validBytes = serializer.Serialize(validEnvelope, typeof(PolymorphicEnvelope));
        var roundTripped = Assert.IsType<PolymorphicEnvelope>(
            serializer.Deserialize(validBytes, typeof(PolymorphicEnvelope)));
        var allowedPayload = Assert.IsType<AllowedSubPayload>(roundTripped.Payload);
        Assert.Equal("ok", allowedPayload.Detail);

        // Craft a payload carrying an unlisted CLR type name alongside a secret value.
        var disallowedPayloadJson = $$"""
            {
              "Payload": {
                "$type": "{{typeof(ForbiddenSubPayload).FullName}}, {{typeof(ForbiddenSubPayload).Assembly.GetName().Name}}",
                "Secret": "DO-NOT-LEAK-THIS-SECRET"
              }
            }
            """;

        var ex = Assert.Throws<MessageRejectedException>(() =>
            serializer.Deserialize(Encoding.UTF8.GetBytes(disallowedPayloadJson), typeof(PolymorphicEnvelope)));

        Assert.Equal(FixedRejectedMessage, ex.Message);
        Assert.Null(ex.InnerException);
        Assert.DoesNotContain("DO-NOT-LEAK-THIS-SECRET", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(nameof(ForbiddenSubPayload), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Deserialize_DepthOver64_Rejected_EvenWhenSettingsMaxDepthIsNull()
    {
        var deepJson = new StringBuilder();
        const int depth = 70;
        for (var i = 0; i < depth; i++)
        {
            deepJson.Append("{\"a\":");
        }

        deepJson.Append('1');
        for (var i = 0; i < depth; i++)
        {
            deepJson.Append('}');
        }

        var payload = Encoding.UTF8.GetBytes(deepJson.ToString());

        var defaultSerializer = new NewtonsoftJsonMessageSerializer();
        var ex1 = Assert.Throws<MessageRejectedException>(() =>
            defaultSerializer.Deserialize(payload, typeof(object)));
        Assert.Equal(FixedRejectedMessage, ex1.Message);
        Assert.Null(ex1.InnerException);

        var nullMaxDepthSettings = new JsonSerializerSettings { MaxDepth = null };
        var guardedSerializer = new NewtonsoftJsonMessageSerializer(nullMaxDepthSettings);
        var ex2 = Assert.Throws<MessageRejectedException>(() =>
            guardedSerializer.Deserialize(payload, typeof(object)));
        Assert.Equal(FixedRejectedMessage, ex2.Message);
        Assert.Null(ex2.InnerException);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("null")]
    [InlineData("{\"legacy_name\":\"SUPER-SECRET-TOKEN-123\", broken")]
    [InlineData("{\"legacy_name\":\"SUPER-SECRET-TOKEN-123\"} trailing")]
    [InlineData("{\"legacy_name\":\"SUPER-SECRET-TOKEN-123\"}{\"legacy_name\":\"second\"}")]
    public void Deserialize_InvalidNullEmptyOrTrailingJson_ThrowsFixedMessageRejectedWithoutPayload(string rawJson)
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        var bytes = Encoding.UTF8.GetBytes(rawJson);

        var ex = Assert.Throws<MessageRejectedException>(() =>
            serializer.Deserialize(bytes, typeof(TaggedMessage)));

        Assert.Equal(FixedRejectedMessage, ex.Message);
        Assert.Null(ex.InnerException);
        Assert.DoesNotContain("SUPER-SECRET-TOKEN-123", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Deserialize_InvalidUtf8Bytes_ThrowsFixedMessageRejected()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        foreach (var invalidBytes in new[]
        {
            new byte[] { 0xFF, 0xFE, 0xFD },
            new byte[] { 0x80, 0x81 },
            new byte[] { 0xC3, 0x28 },
        })
        {
            var ex = Assert.Throws<MessageRejectedException>(() =>
                serializer.Deserialize(invalidBytes, typeof(TaggedMessage)));

            Assert.Equal(FixedRejectedMessage, ex.Message);
            Assert.Null(ex.InnerException);
        }
    }

    [Fact]
    public void Deserialize_Utf8Bom_IsStrippedAndParsed_AndBomOnlyIsRejected()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        var utf8Bom = new byte[] { 0xEF, 0xBB, 0xBF };
        var jsonBytes = Encoding.UTF8.GetBytes("{\"legacy_name\":\"with-bom\"}");
        var payloadWithBom = utf8Bom.Concat(jsonBytes).ToArray();

        var parsed = Assert.IsType<TaggedMessage>(
            serializer.Deserialize(payloadWithBom, typeof(TaggedMessage)));
        Assert.Equal("with-bom", parsed.LegacyName);

        var ex = Assert.Throws<MessageRejectedException>(() =>
            serializer.Deserialize(utf8Bom, typeof(TaggedMessage)));
        Assert.Equal(FixedRejectedMessage, ex.Message);
        Assert.Null(ex.InnerException);
    }

    [Fact]
    public void Deserialize_Utf16AndUtf32Boms_RejectedAsStrictUtf8()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        const string json = "{\"legacy_name\":\"SECRET-UTF16-OR-32\"}";

        var utf16LeWithBom = new byte[] { 0xFF, 0xFE }.Concat(Encoding.Unicode.GetBytes(json)).ToArray();
        var utf16BeWithBom = new byte[] { 0xFE, 0xFF }.Concat(Encoding.BigEndianUnicode.GetBytes(json)).ToArray();
        var utf32LeWithBom = new byte[] { 0xFF, 0xFE, 0x00, 0x00 }.Concat(Encoding.UTF32.GetBytes(json)).ToArray();
        var utf32BeEncoding = new UTF32Encoding(bigEndian: true, byteOrderMark: false);
        var utf32BeWithBom = new byte[] { 0x00, 0x00, 0xFE, 0xFF }.Concat(utf32BeEncoding.GetBytes(json)).ToArray();

        foreach (var nonUtf8Payload in new[] { utf16LeWithBom, utf16BeWithBom, utf32LeWithBom, utf32BeWithBom })
        {
            var ex = Assert.Throws<MessageRejectedException>(() =>
                serializer.Deserialize(nonUtf8Payload, typeof(TaggedMessage)));

            Assert.Equal(FixedRejectedMessage, ex.Message);
            Assert.Null(ex.InnerException);
            Assert.DoesNotContain("SECRET-UTF16-OR-32", ex.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void Deserialize_ConverterThrowsNotSupportedInvalidCastFormatOrOverflow_ThrowsFixedMessageRejectedWithoutSecret()
    {
        foreach (var factory in new Func<Exception>[]
        {
            () => new NotSupportedException("SECRET-CONVERTER-DETAIL-1"),
            () => new InvalidCastException("SECRET-CONVERTER-DETAIL-2"),
            () => new FormatException("SECRET-CONVERTER-DETAIL-3"),
            () => new OverflowException("SECRET-CONVERTER-DETAIL-4"),
        })
        {
            var settings = new JsonSerializerSettings();
            settings.Converters.Add(new ThrowingConverter(factory));
            var serializer = new NewtonsoftJsonMessageSerializer(settings);
            var payload = Encoding.UTF8.GetBytes("{\"legacy_name\":\"ok\"}");

            var ex = Assert.Throws<MessageRejectedException>(() =>
                serializer.Deserialize(payload, typeof(TaggedMessage)));

            Assert.Equal(FixedRejectedMessage, ex.Message);
            Assert.Null(ex.InnerException);
            Assert.DoesNotContain("SECRET-CONVERTER-DETAIL", ex.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void Deserialize_ConverterThrowsArgumentOrInvalidOperation_ThrowsFixedMessageRejectedWithoutSecret()
    {
        foreach (var factory in new Func<Exception>[]
        {
            () => new ArgumentException("SECRET-CONVERTER-DETAIL-5"),
            () => new InvalidOperationException("SECRET-CONVERTER-DETAIL-6"),
        })
        {
            var settings = new JsonSerializerSettings();
            settings.Converters.Add(new ThrowingConverter(factory));
            var serializer = new NewtonsoftJsonMessageSerializer(settings);
            var payload = Encoding.UTF8.GetBytes("{\"legacy_name\":\"ok\"}");

            var ex = Assert.Throws<MessageRejectedException>(() =>
                serializer.Deserialize(payload, typeof(TaggedMessage)));

            Assert.Equal(FixedRejectedMessage, ex.Message);
            Assert.Null(ex.InnerException);
            Assert.DoesNotContain("SECRET-CONVERTER-DETAIL", ex.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ReflectionPin_SerializationBinderAdapterField_ExistsWithExpectedName()
    {
        // Pin Newtonsoft.Json's internal SerializationBinderAdapter field inspected by IsCustomBinder so upgrades fail loudly if renamed.
        var adapterType = typeof(JsonSerializerSettings).Assembly.GetType(
            "Newtonsoft.Json.Serialization.SerializationBinderAdapter",
            throwOnError: true)!;
        var field = adapterType.GetField(
            "SerializationBinder",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic);
        Assert.NotNull(field);
    }

    [Theory]
    [InlineData(TypeNameHandling.Auto)]
    [InlineData(TypeNameHandling.All)]
    public void Ctor_TypeNameHandlingWithDefaultSerializationBinderSubclassOrLegacyAdapter_ThrowsArgumentException(
        TypeNameHandling handling)
    {
        var subclassSettings = new JsonSerializerSettings
        {
            TypeNameHandling = handling,
            SerializationBinder = new EmptySubclassDefaultSerializationBinder(),
        };
        Assert.Throws<ArgumentException>(() => new NewtonsoftJsonMessageSerializer(subclassSettings));

#pragma warning disable CS0618 // Testing obsolete Binder property wrapped in SerializationBinderAdapter
        var legacyDefaultBinderSettings = new JsonSerializerSettings
        {
            TypeNameHandling = handling,
            Binder = new DefaultSerializationBinder(),
        };
        Assert.Throws<ArgumentException>(() => new NewtonsoftJsonMessageSerializer(legacyDefaultBinderSettings));

        var legacySubclassBinderSettings = new JsonSerializerSettings
        {
            TypeNameHandling = handling,
            Binder = new EmptySubclassDefaultSerializationBinder(),
        };
        Assert.Throws<ArgumentException>(() => new NewtonsoftJsonMessageSerializer(legacySubclassBinderSettings));
#pragma warning restore CS0618
    }

    [Fact]
    public void AttributeAndResolverTypeNameHandling_DefaultSerializerDeniesTypeResolution_WhileRawNewtonsoftResolvesIt()
    {
        var forbiddenTypeName =
            $"{typeof(ForbiddenSubPayload).FullName}, {typeof(ForbiddenSubPayload).Assembly.GetName().Name}";

        var propertyPayloadJson = $$"""
            {
              "Payload": {
                "$type": "{{forbiddenTypeName}}",
                "Secret": "DO-NOT-LEAK-ATTR-SECRET"
              }
            }
            """;

        var itemPayloadJson = $$"""
            {
              "Items": [
                {
                  "$type": "{{forbiddenTypeName}}",
                  "Secret": "DO-NOT-LEAK-ITEM-SECRET"
                }
              ]
            }
            """;

        // Negative control (e): raw Newtonsoft.Json with default TypeNameHandling.None resolves $type via attributes/resolver!
        var rawPropResult = JsonConvert.DeserializeObject<PropertyAttributeEnvelope>(propertyPayloadJson);
        Assert.IsType<ForbiddenSubPayload>(rawPropResult?.Payload);

        var rawItemResult = JsonConvert.DeserializeObject<ItemAttributeEnvelope>(itemPayloadJson);
        Assert.IsType<ForbiddenSubPayload>(Assert.Single(rawItemResult!.Items));

        var rawObjResult = JsonConvert.DeserializeObject<ObjectAttributeEnvelope>(propertyPayloadJson);
        Assert.IsType<ForbiddenSubPayload>(rawObjResult?.Payload);

        var rawResolverResult = JsonConvert.DeserializeObject<ResolverTargetEnvelope>(
            propertyPayloadJson,
            new JsonSerializerSettings { ContractResolver = new PropertyTypeNameHandlingResolver() });
        Assert.IsType<ForbiddenSubPayload>(rawResolverResult?.Payload);

        // (a) [JsonProperty(TypeNameHandling = TypeNameHandling.All)] rejected by default DenyAllSerializationBinder
        var defaultSerializer = new NewtonsoftJsonMessageSerializer();
        var exProp = Assert.Throws<MessageRejectedException>(() =>
            defaultSerializer.Deserialize(Encoding.UTF8.GetBytes(propertyPayloadJson), typeof(PropertyAttributeEnvelope)));
        Assert.Equal(FixedRejectedMessage, exProp.Message);
        Assert.Null(exProp.InnerException);

        // (b) [JsonProperty(ItemTypeNameHandling = TypeNameHandling.All)] rejected
        var exItem = Assert.Throws<MessageRejectedException>(() =>
            defaultSerializer.Deserialize(Encoding.UTF8.GetBytes(itemPayloadJson), typeof(ItemAttributeEnvelope)));
        Assert.Equal(FixedRejectedMessage, exItem.Message);
        Assert.Null(exItem.InnerException);

        // (c) [JsonObject(ItemTypeNameHandling = TypeNameHandling.All)] rejected
        var exObj = Assert.Throws<MessageRejectedException>(() =>
            defaultSerializer.Deserialize(Encoding.UTF8.GetBytes(propertyPayloadJson), typeof(ObjectAttributeEnvelope)));
        Assert.Equal(FixedRejectedMessage, exObj.Message);
        Assert.Null(exObj.InnerException);

        // (d) Custom IContractResolver setting JsonProperty.TypeNameHandling rejected
        var resolverSerializer = new NewtonsoftJsonMessageSerializer(new JsonSerializerSettings
        {
            ContractResolver = new PropertyTypeNameHandlingResolver(),
        });
        var exResolver = Assert.Throws<MessageRejectedException>(() =>
            resolverSerializer.Deserialize(Encoding.UTF8.GetBytes(propertyPayloadJson), typeof(ResolverTargetEnvelope)));
        Assert.Equal(FixedRejectedMessage, exResolver.Message);
        Assert.Null(exResolver.InnerException);

        // Even if caller supplies DefaultSerializationBinder subclass under TypeNameHandling.None, DenyAll overrides it
        var subclassBinderSerializer = new NewtonsoftJsonMessageSerializer(new JsonSerializerSettings
        {
            TypeNameHandling = TypeNameHandling.None,
            SerializationBinder = new EmptySubclassDefaultSerializationBinder(),
        });
        Assert.Throws<MessageRejectedException>(() =>
            subclassBinderSerializer.Deserialize(Encoding.UTF8.GetBytes(propertyPayloadJson), typeof(PropertyAttributeEnvelope)));

        // (f) Explicit AllowListSerializationBinder containing ForbiddenSubPayload allows attribute-path deserialization
        var allowListSerializer = new NewtonsoftJsonMessageSerializer(new JsonSerializerSettings
        {
            SerializationBinder = new AllowListSerializationBinder([typeof(ForbiddenSubPayload)]),
        });
        var allowedProp = Assert.IsType<PropertyAttributeEnvelope>(
            allowListSerializer.Deserialize(Encoding.UTF8.GetBytes(propertyPayloadJson), typeof(PropertyAttributeEnvelope)));
        var resolvedSub = Assert.IsType<ForbiddenSubPayload>(allowedProp.Payload);
        Assert.Equal("DO-NOT-LEAK-ATTR-SECRET", resolvedSub.Secret);

        // (g) Serializing a contract with TypeNameHandling attributes still succeeds with default DenyAllSerializationBinder
        var serializedBytes = defaultSerializer.Serialize(
            new PropertyAttributeEnvelope { Payload = new AllowedSubPayload { Detail = "attr-serialize-ok" } },
            typeof(PropertyAttributeEnvelope));
        var serializedJson = Encoding.UTF8.GetString(serializedBytes.Span);
        Assert.Contains("\"$type\":", serializedJson, StringComparison.Ordinal);
        Assert.Contains("\"Detail\":\"attr-serialize-ok\"", serializedJson, StringComparison.Ordinal);
    }

    [Fact]
    public void Deserialize_ConverterReturnsUnassignableType_ThrowsFixedMessageRejected()
    {
        var settings = new JsonSerializerSettings();
        settings.Converters.Add(new WrongTypeReturningConverter());
        var serializer = new NewtonsoftJsonMessageSerializer(settings);
        var payload = Encoding.UTF8.GetBytes("{\"legacy_name\":\"ok\"}");

        var ex = Assert.Throws<MessageRejectedException>(() =>
            serializer.Deserialize(payload, typeof(TaggedMessage)));

        Assert.Equal(FixedRejectedMessage, ex.Message);
        Assert.Null(ex.InnerException);
    }

    [Fact]
    public void Deserialize_NonArrayBackedReadOnlyMemory_WorksViaCopyFallback()
    {
        var serializer = new NewtonsoftJsonMessageSerializer();
        var rawBytes = Encoding.UTF8.GetBytes("{\"Sku\":\"MEM-1\",\"Quantity\":7}");
        using var manager = new NonArrayMemoryManager(rawBytes);

        var line = Assert.IsType<LegacyOrderLine>(
            serializer.Deserialize(manager.Memory, typeof(LegacyOrderLine)));

        Assert.Equal("MEM-1", line.Sku);
        Assert.Equal(7, line.Quantity);
    }

    [Fact]
    public void MutatingSettingsAfterConstruction_DoesNotAffectSerializer()
    {
        var settings = new JsonSerializerSettings();
        var serializer = new NewtonsoftJsonMessageSerializer(settings);

        settings.ContractResolver = new CamelCasePropertyNamesContractResolver();
        settings.Formatting = Formatting.Indented;
        settings.MaxDepth = 1;
        settings.TypeNameHandling = TypeNameHandling.All;
        settings.Converters.Add(new ThrowingConverter(() => new InvalidOperationException("should-not-run")));

        var message = new TaggedMessage
        {
            LegacyName = "alpha",
            Tag = new LegacyTag { Code = "C1" },
        };

        var bytes = serializer.Serialize(message, typeof(TaggedMessage));
        var json = Encoding.UTF8.GetString(bytes.Span);

        Assert.Contains("\"legacy_name\":\"alpha\"", json, StringComparison.Ordinal);
        Assert.Contains("\"Tag\":{\"Code\":\"C1\"}", json, StringComparison.Ordinal);
        Assert.DoesNotContain("\n", json, StringComparison.Ordinal);
        Assert.DoesNotContain("$type", json, StringComparison.Ordinal);

        var roundTripped = Assert.IsType<TaggedMessage>(
            serializer.Deserialize(bytes, typeof(TaggedMessage)));
        Assert.Equal("alpha", roundTripped.LegacyName);
        Assert.Equal("C1", roundTripped.Tag.Code);
    }

    private static JToken ParseNormalized(string json)
    {
        using var sr = new StringReader(json);
        using var reader = new JsonTextReader(sr)
        {
            DateParseHandling = DateParseHandling.None,
            FloatParseHandling = FloatParseHandling.Decimal,
        };
        return JToken.ReadFrom(reader);
    }
}
