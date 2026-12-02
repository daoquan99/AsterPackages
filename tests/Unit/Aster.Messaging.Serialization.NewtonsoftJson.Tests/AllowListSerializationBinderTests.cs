using Newtonsoft.Json;

namespace Aster.Messaging.Serialization.NewtonsoftJson.Tests;

public sealed class AllowListSerializationBinderTests
{
    public sealed class AllowedAlpha;

    public sealed class AllowedBeta;

    public sealed class DisallowedGamma;

    public sealed class InnerItem
    {
        public string Name { get; init; } = string.Empty;
    }

    public sealed class NotAllowedItem
    {
        public string Secret { get; init; } = string.Empty;
    }

    public sealed class GenericWrapper<T>
    {
        public T? Value { get; init; }
    }

    public sealed class GenericPair<TFirst, TSecond>
    {
        public TFirst? First { get; init; }

        public TSecond? Second { get; init; }
    }

    public sealed class GenericEnvelope
    {
        public object? Payload { get; init; }
    }

    [Fact]
    public void Ctor_NullAllowedTypes_ThrowsArgumentNullException()
    {
        Assert.Throws<ArgumentNullException>(() => new AllowListSerializationBinder(null!));
    }

    [Fact]
    public void Ctor_NullElementInAllowedTypes_ThrowsArgumentException()
    {
        Assert.Throws<ArgumentException>(() => new AllowListSerializationBinder([typeof(AllowedAlpha), null!]));
    }

    [Fact]
    public void Ctor_OpenGenericType_ThrowsArgumentException()
    {
        Assert.Throws<ArgumentException>(() => new AllowListSerializationBinder([typeof(List<>)]));
    }

    [Fact]
    public void Ctor_CopiesInputSequence_PostConstructionMutationIgnored()
    {
        var list = new List<Type> { typeof(AllowedAlpha) };
        var binder = new AllowListSerializationBinder(list);

        list.Add(typeof(AllowedBeta));

        Assert.Equal(
            typeof(AllowedAlpha),
            binder.BindToType(typeof(AllowedAlpha).Assembly.GetName().Name, typeof(AllowedAlpha).FullName!));

        Assert.Throws<JsonSerializationException>(() =>
            binder.BindToType(typeof(AllowedBeta).Assembly.GetName().Name, typeof(AllowedBeta).FullName!));
    }

    [Fact]
    public void Ctor_DuplicateTypes_AreDeduplicated()
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha), typeof(AllowedAlpha)]);

        var resolved = binder.BindToType(
            typeof(AllowedAlpha).Assembly.GetName().Name,
            typeof(AllowedAlpha).FullName!);

        Assert.Equal(typeof(AllowedAlpha), resolved);
    }

    [Fact]
    public void BindToType_AllowedType_ResolvesForSimpleAndFullAssemblyName()
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        var fromSimple = binder.BindToType(
            typeof(AllowedAlpha).Assembly.GetName().Name,
            typeof(AllowedAlpha).FullName!);
        var fromFull = binder.BindToType(
            typeof(AllowedAlpha).Assembly.FullName,
            typeof(AllowedAlpha).FullName!);

        Assert.Equal(typeof(AllowedAlpha), fromSimple);
        Assert.Equal(typeof(AllowedAlpha), fromFull);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void BindToType_MissingAssemblyName_ThrowsJsonSerializationException(string? assemblyName)
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        Assert.Throws<JsonSerializationException>(() =>
            binder.BindToType(assemblyName, typeof(AllowedAlpha).FullName!));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void BindToType_MissingTypeName_ThrowsJsonSerializationException(string? typeName)
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        Assert.Throws<JsonSerializationException>(() =>
            binder.BindToType(typeof(AllowedAlpha).Assembly.GetName().Name, typeName!));
    }

    [Fact]
    public void BindToType_WrongAssemblyNameForAllowedType_ThrowsJsonSerializationException()
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        Assert.Throws<JsonSerializationException>(() =>
            binder.BindToType("Some.Other.Assembly", typeof(AllowedAlpha).FullName!));
    }

    [Fact]
    public void BindToType_DisallowedTypeInSameAssembly_ThrowsJsonSerializationException()
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        Assert.Throws<JsonSerializationException>(() =>
            binder.BindToType(typeof(DisallowedGamma).Assembly.GetName().Name, typeof(DisallowedGamma).FullName!));
    }

    [Fact]
    public void BindToName_NullSerializedType_ThrowsArgumentNullException()
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        Assert.Throws<ArgumentNullException>(() => binder.BindToName(null!, out _, out _));
    }

    [Fact]
    public void BindToName_ValidType_ReturnsNormalizedSimpleAssemblyAndTypeName()
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        binder.BindToName(typeof(AllowedAlpha), out var assemblyName, out var typeName);

        Assert.Equal(typeof(AllowedAlpha).Assembly.GetName().Name, assemblyName);
        Assert.Equal(typeof(AllowedAlpha).FullName, typeName);
    }

    [Fact]
    public void ClosedGeneric_BindToNameAndBindToType_NormalizeAssemblyDetailsInOuterAndTypeArguments()
    {
        var binder = new AllowListSerializationBinder(
        [
            typeof(GenericWrapper<InnerItem>),
            typeof(GenericPair<GenericWrapper<InnerItem>, int[,]>),
        ]);

        binder.BindToName(typeof(GenericWrapper<InnerItem>), out var simpleAsm, out var normalizedTypeName);
        var expectedAsm = typeof(GenericWrapper<InnerItem>).Assembly.GetName().Name!;
        var expectedSimpleInner = $"{typeof(InnerItem).FullName}, {typeof(InnerItem).Assembly.GetName().Name}";
        var expectedTypeName = $"{typeof(GenericWrapper<>).FullName}[[{expectedSimpleInner}]]";

        Assert.Equal(expectedAsm, simpleAsm);
        Assert.Equal(expectedTypeName, normalizedTypeName);
        Assert.DoesNotContain("Version=", normalizedTypeName!, StringComparison.Ordinal);
        Assert.DoesNotContain("Culture=", normalizedTypeName!, StringComparison.Ordinal);
        Assert.DoesNotContain("PublicKeyToken=", normalizedTypeName!, StringComparison.Ordinal);

        // Simple format (default Newtonsoft TypeNameAssemblyFormatHandling.Simple)
        Assert.Equal(typeof(GenericWrapper<InnerItem>), binder.BindToType(simpleAsm, normalizedTypeName!));

        // Full format (CLR FullName with Version/Culture/PublicKeyToken)
        Assert.Equal(
            typeof(GenericWrapper<InnerItem>),
            binder.BindToType(
                typeof(GenericWrapper<InnerItem>).Assembly.FullName,
                typeof(GenericWrapper<InnerItem>).FullName!));

        // Nested generic + multi-dimensional array type argument
        binder.BindToName(
            typeof(GenericPair<GenericWrapper<InnerItem>, int[,]>),
            out var pairAsm,
            out var pairTypeName);
        Assert.DoesNotContain("Version=", pairTypeName!, StringComparison.Ordinal);
        Assert.Equal(
            typeof(GenericPair<GenericWrapper<InnerItem>, int[,]>),
            binder.BindToType(pairAsm, pairTypeName!));
        Assert.Equal(
            typeof(GenericPair<GenericWrapper<InnerItem>, int[,]>),
            binder.BindToType(
                typeof(GenericPair<GenericWrapper<InnerItem>, int[,]>).Assembly.FullName,
                typeof(GenericPair<GenericWrapper<InnerItem>, int[,]>).FullName!));

        // Disallowed closed generic with unlisted type argument must be rejected
        var disallowedSimpleTypeName =
            $"{typeof(GenericWrapper<>).FullName}[[{typeof(NotAllowedItem).FullName}, {typeof(NotAllowedItem).Assembly.GetName().Name}]]";
        Assert.Throws<JsonSerializationException>(() =>
            binder.BindToType(expectedAsm, disallowedSimpleTypeName));
        Assert.Throws<JsonSerializationException>(() =>
            binder.BindToType(
                typeof(GenericWrapper<NotAllowedItem>).Assembly.FullName,
                typeof(GenericWrapper<NotAllowedItem>).FullName!));
    }

    [Theory]
    [InlineData(TypeNameAssemblyFormatHandling.Simple)]
    [InlineData(TypeNameAssemblyFormatHandling.Full)]
    public void ClosedGeneric_SerializerRoundTrip_AllowsListedWrapper_AndRejectsUnlistedWrapper(
        TypeNameAssemblyFormatHandling assemblyFormat)
    {
        var settings = new JsonSerializerSettings
        {
            TypeNameHandling = TypeNameHandling.Auto,
            TypeNameAssemblyFormatHandling = assemblyFormat,
            SerializationBinder = new AllowListSerializationBinder([typeof(GenericWrapper<InnerItem>)]),
        };
        var serializer = new NewtonsoftJsonMessageSerializer(settings);

        var envelope = new GenericEnvelope
        {
            Payload = new GenericWrapper<InnerItem>
            {
                Value = new InnerItem { Name = "allowed-generic" },
            },
        };

        var bytes = serializer.Serialize(envelope, typeof(GenericEnvelope));
        var roundTripped = Assert.IsType<GenericEnvelope>(
            serializer.Deserialize(bytes, typeof(GenericEnvelope)));
        var wrapper = Assert.IsType<GenericWrapper<InnerItem>>(roundTripped.Payload);
        Assert.Equal("allowed-generic", wrapper.Value?.Name);

        var disallowedJson = $$"""
            {
              "Payload": {
                "$type": "{{typeof(GenericWrapper<>).FullName}}[[{{typeof(NotAllowedItem).FullName}}, {{typeof(NotAllowedItem).Assembly.GetName().Name}}]], {{typeof(GenericWrapper<>).Assembly.GetName().Name}}",
                "Value": { "Secret": "DO-NOT-RESOLVE" }
              }
            }
            """;

        var ex = Assert.Throws<MessageRejectedException>(() =>
            serializer.Deserialize(System.Text.Encoding.UTF8.GetBytes(disallowedJson), typeof(GenericEnvelope)));
        Assert.Equal("Message payload could not be deserialized.", ex.Message);
        Assert.Null(ex.InnerException);
    }
}
