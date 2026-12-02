using Testcontainers.Redis;
using Aster.LoadHarness.Reporting;

namespace Aster.LoadHarness.Scenarios.Redis;

internal static class RedisLoadHelpers
{
    public const string RedisImage = "redis:7.4-alpine";

    public static RedisContainer BuildRedisContainer()
    {
        var builder = new RedisBuilder(RedisImage);
        return LoadRunContext.ApplyContainerLimits<RedisBuilder, RedisContainer, RedisConfiguration>(builder).Build();
    }

    public static string GetEndpointAddress(RedisContainer container) =>
        $"{container.Hostname}:{container.GetMappedPublicPort(6379)}";
}
