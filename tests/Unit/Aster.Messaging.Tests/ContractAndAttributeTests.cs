using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Tests;

public sealed class ContractAndAttributeTests
{
    [Theory]
    [InlineData("")]
    [InlineData("Order.Created")]
    [InlineData("a..b")]
    [InlineData("-a")]
    [InlineData("a-")]
    [InlineData("a.b.")]
    [InlineData(".a")]
    [InlineData("a_b")]
    [InlineData("a b")]
    public void AsterMessage_InvalidNames_Throw(string name)
    {
        Assert.Throws<ArgumentException>(() => new AsterMessageAttribute(name));
    }

    [Fact]
    public void AsterMessage_NullOrOver256Name_Throws_And256IsValid()
    {
        Assert.Throws<ArgumentNullException>(() => new AsterMessageAttribute(null!));

        var valid256 = new string('a', 256);
        var attr = new AsterMessageAttribute(valid256);
        Assert.Equal(valid256, attr.Name);
        Assert.Equal(1, attr.Version);

        var invalid257 = new string('a', 257);
        Assert.Throws<ArgumentException>(() => new AsterMessageAttribute(invalid257));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MinValue)]
    public void AsterMessage_VersionZeroOrNegative_Throws(int version)
    {
        Assert.ThrowsAny<ArgumentException>(() => new AsterMessageAttribute("valid.name", version));
    }

    [Theory]
    [InlineData("valid_endpoint")]
    [InlineData("order-created.v1")]
    [InlineData("a")]
    public void EndpointAddress_ValidNames_Accepted(string name)
    {
        var address = new EndpointAddress(name);
        Assert.Equal(name, address.Name);
    }

    [Theory]
    [InlineData("")]
    [InlineData("Upper")]
    [InlineData("-start")]
    [InlineData("end-")]
    [InlineData("a__b")]
    [InlineData("a..b")]
    public void EndpointAddress_InvalidNames_Throw(string name)
    {
        Assert.Throws<ArgumentException>(() => new EndpointAddress(name));
    }

    [Fact]
    public void Registry_TwoTypesSameNameVersion_ReportsConfigError()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("default");
                b.AddMessageContract<OrderCreated>();
                b.AddMessageContract<DuplicateOrderCreated>();
            }));

        Assert.Contains(ex.Errors, e =>
            e.Contains("orders.created/v1", StringComparison.Ordinal)
            && e.Contains(nameof(OrderCreated), StringComparison.Ordinal)
            && e.Contains(nameof(DuplicateOrderCreated), StringComparison.Ordinal));
    }

    [Fact]
    public void Registry_TryGetByName_UnknownVersion_False()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
            b.AddMessageContract<OrderCreated>();
        });

        using var sp = services.BuildServiceProvider();
        var registry = sp.GetRequiredService<IMessageContractRegistry>();

        Assert.True(registry.TryGetByName("orders.created", 1, out var v1));
        Assert.Equal(typeof(OrderCreated), v1.ClrType);
        Assert.Equal(new MessageContractId("orders.created", 1), v1.Id);

        Assert.False(registry.TryGetByName("orders.created", 2, out _));
        Assert.False(registry.TryGetByName("unknown.msg", 1, out _));

        Assert.True(registry.TryGetByType(typeof(OrderCreated), out var byType));
        Assert.Equal(v1, byType);
        Assert.False(registry.TryGetByType(typeof(OrderCancelled), out _));
    }

    [Fact]
    public void MessageContractId_ToString_IsNameSlashV()
    {
        var id = new MessageContractId("orders.created", 2);
        Assert.Equal("orders.created/v2", id.ToString());
    }
}
