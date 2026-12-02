using Newtonsoft.Json;

namespace Aster.Messaging.Serialization.NewtonsoftJson.Tests;

public sealed class AllowListSerializationBinderTests
{
    public sealed class AllowedAlpha;

    public sealed class AllowedBeta;

    public sealed class DisallowedGamma;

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
    public void BindToName_ValidType_ReturnsAssemblyAndFullTypeName()
    {
        var binder = new AllowListSerializationBinder([typeof(AllowedAlpha)]);

        binder.BindToName(typeof(AllowedAlpha), out var assemblyName, out var typeName);

        Assert.Equal(typeof(AllowedAlpha).Assembly.FullName, assemblyName);
        Assert.Equal(typeof(AllowedAlpha).FullName, typeName);
    }
}
