using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Persistence.MongoDb;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

public sealed class MongoDbScaffoldTests
{
    [Fact]
    public void MongoDb_TestHooksAndConformanceTypes_AreAccessible()
    {
        Assert.NotNull(typeof(MongoTestHooks));
        Assert.NotNull(typeof(IMongoOutboxPublisher));
        Assert.NotNull(typeof(OutboxStoreConformanceTests));
    }
}
