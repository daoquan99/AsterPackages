using System.Buffers.Binary;
using System.Data.SqlTypes;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class SqlServerSequentialGuidTests
{
    [Fact]
    public void NewId_100kSequentialCalls_StrictlyIncreasingUnderSqlGuidCompareTo()
    {
        var generator = new SqlServerOutboxIdGenerator();
        var frozen = new DateTimeOffset(2026, 12, 7, 1, 0, 0, TimeSpan.Zero);

        var previous = generator.NewId(frozen);
        var previousSql = new SqlGuid(previous);

        for (var i = 1; i < 100_000; i++)
        {
            var current = generator.NewId(frozen);
            var currentSql = new SqlGuid(current);
            Assert.True(
                currentSql.CompareTo(previousSql) > 0,
                $"Expected SqlGuid[{i}] ({current}) > SqlGuid[{i - 1}] ({previous}).");
            previous = current;
            previousSql = currentSql;
        }
    }

    [Fact]
    public void NewId_4Threads_250kEach_MonotonicPerThreadAnd1MUnique()
    {
        const int threadCount = 4;
        const int perThread = 250_000;
        var generator = new SqlServerOutboxIdGenerator();
        var barrier = new Barrier(threadCount);
        var perThreadIds = new Guid[threadCount][];
        for (var t = 0; t < threadCount; t++)
        {
            perThreadIds[t] = new Guid[perThread];
        }

        var frozen = new DateTimeOffset(2026, 12, 7, 2, 0, 0, TimeSpan.Zero);
        var threads = new Thread[threadCount];

        for (var t = 0; t < threadCount; t++)
        {
            var threadIndex = t;
            threads[t] = new Thread(() =>
            {
                var ids = perThreadIds[threadIndex];
                barrier.SignalAndWait();
                for (var i = 0; i < perThread; i++)
                {
                    ids[i] = generator.NewId(frozen);
                }
            });
            threads[t].Start();
        }

        foreach (var thread in threads)
        {
            thread.Join();
        }

        for (var t = 0; t < threadCount; t++)
        {
            var ids = perThreadIds[t];
            var prev = new SqlGuid(ids[0]);
            for (var i = 1; i < perThread; i++)
            {
                var curr = new SqlGuid(ids[i]);
                Assert.True(
                    curr.CompareTo(prev) > 0,
                    $"Thread {t} index {i} was not strictly increasing under SqlGuid.CompareTo.");
                prev = curr;
            }
        }

        var unique = new HashSet<Guid>(threadCount * perThread);
        for (var t = 0; t < threadCount; t++)
        {
            foreach (var id in perThreadIds[t])
            {
                Assert.True(unique.Add(id), $"Duplicate GUID encountered across concurrent threads: {id}");
            }
        }

        Assert.Equal(1_000_000, unique.Count);
    }

    [Fact]
    public void NewId_LayoutAndEntropy_TimestampInBytes10To15_CounterInBytes8To9_AtLeast56RandomBits()
    {
        var generator = new SqlServerOutboxIdGenerator();
        var timestamp = new DateTimeOffset(2026, 12, 7, 3, 15, 30, 456, TimeSpan.Zero);
        var expectedMs = timestamp.ToUnixTimeMilliseconds();

        Span<byte> randomZeroSeen = stackalloc byte[8];
        Span<byte> randomOneSeen = stackalloc byte[8];
        Span<byte> paddedMs = stackalloc byte[8];

        for (var i = 0; i < 512; i++)
        {
            var id = generator.NewId(timestamp);
            var raw = id.ToByteArray();

            // Bytes 10..15 hold timestamp ms big-endian (first evaluated by SqlGuid).
            paddedMs.Clear();
            raw.AsSpan(10, 6).CopyTo(paddedMs[2..]);
            var actualMs = BinaryPrimitives.ReadInt64BigEndian(paddedMs);
            Assert.Equal(expectedMs, actualMs);

            // Byte 8 variant bits 10xxxxxx and bytes 8..9 sub-counter increment strictly by 1.
            Assert.Equal(0x80, raw[8] & 0xC0);
            var subSeq = ((raw[8] & 0x3F) << 8) | raw[9];
            Assert.Equal(i, subSeq);

            // Version nibble (8 = RFC 9562 custom time-ordered layout) sits in ToByteArray()[7] upper bits.
            Assert.Equal(0x80, raw[7] & 0xF0);

            for (var b = 0; b < 8; b++)
            {
                randomZeroSeen[b] |= (byte)~raw[b];
                randomOneSeen[b] |= raw[b];
            }
        }

        // Verify next timestamp strictly moves bytes 10..15 forward and resets subSeq to 0.
        var later = timestamp.AddMilliseconds(5);
        var laterRaw = generator.NewId(later).ToByteArray();
        Span<byte> laterPadded = stackalloc byte[8];
        laterRaw.AsSpan(10, 6).CopyTo(laterPadded[2..]);
        Assert.Equal(later.ToUnixTimeMilliseconds(), BinaryPrimitives.ReadInt64BigEndian(laterPadded));
        Assert.Equal(0, ((laterRaw[8] & 0x3F) << 8) | laterRaw[9]);

        var observedRandomBits = 0;
        for (var b = 0; b < 8; b++)
        {
            var varied = (byte)(randomZeroSeen[b] & randomOneSeen[b]);
            for (var bit = 0; bit < 8; bit++)
            {
                if ((varied & (1 << bit)) != 0)
                {
                    observedRandomBits++;
                }
            }
        }

        Assert.True(observedRandomBits >= 56, $"Expected >= 56 independent random bits, observed {observedRandomBits}.");
    }

    [Fact]
    public async Task OutboxPublisher_SqlServerVsPostgreSqlDialect_UsesExpectedIdLayoutSingleAndBatch()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 4, 0, 0, TimeSpan.Zero));

        // 1. SQL Server DbContext (provider SQL Server, legacy ConfigureAsterOutboxEntities)
        await using (var sqlSp = BuildEfServiceProvider<SqlServerOutboxUnitDbContext>(fakeTime))
        {
            await using var scope = sqlSp.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<SqlServerOutboxUnitDbContext>();
            var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<SqlServerOutboxUnitDbContext>>();
            var batchPublisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<SqlServerOutboxUnitDbContext>>();

            await publisher.EnqueueAsync(new SampleOrderEvent("single-1"));
            fakeTime.Advance(TimeSpan.FromMilliseconds(1));
            await publisher.EnqueueAsync(new SampleOrderEvent("single-2"));
            fakeTime.Advance(TimeSpan.FromMilliseconds(1));
            await batchPublisher.EnqueueBatchAsync(
                Enumerable.Range(0, 10).Select(i => new SampleOrderEvent($"batch-{i}")).ToArray());

            var msgIds = db.Set<OutboxMessage>().Local.Select(x => x.Id).ToArray();
            var delIds = db.Set<OutboxDelivery>().Local.Select(x => x.Id).ToArray();

            Assert.Equal(12, msgIds.Length);
            Assert.Equal(12, delIds.Length);

            for (var i = 1; i < msgIds.Length; i++)
            {
                Assert.True(new SqlGuid(msgIds[i]).CompareTo(new SqlGuid(msgIds[i - 1])) > 0);
                Assert.True(new SqlGuid(delIds[i]).CompareTo(new SqlGuid(delIds[i - 1])) > 0);
            }

            foreach (var id in delIds)
            {
                var raw = id.ToByteArray();
                Assert.Equal(0x80, raw[8] & 0xC0);
                Assert.Equal(0x80, raw[7] & 0xF0);
            }
        }

        // 2. Explicit PostgreSql model dialect keeps UUIDv7 even on SqlServer EF provider builder
        await using (var pgSp = BuildEfServiceProvider<PostgreSqlDialectOutboxUnitDbContext>(fakeTime))
        {
            await using var scope = pgSp.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<PostgreSqlDialectOutboxUnitDbContext>();
            var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<PostgreSqlDialectOutboxUnitDbContext>>();
            var batchPublisher = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<PostgreSqlDialectOutboxUnitDbContext>>();

            await publisher.EnqueueAsync(new SampleOrderEvent("pg-single"));
            await batchPublisher.EnqueueBatchAsync(
                Enumerable.Range(0, 5).Select(i => new SampleOrderEvent($"pg-batch-{i}")).ToArray());

            var delIds = db.Set<OutboxDelivery>().Local.Select(x => x.Id).ToArray();
            Assert.Equal(6, delIds.Length);

            for (var i = 1; i < delIds.Length; i++)
            {
                if (i >= 2)
                {
                    Assert.True(delIds[i].CompareTo(delIds[i - 1]) > 0);
                }

#if NET9_0_OR_GREATER
                Assert.Equal(7, delIds[i].Version);
#endif
            }
        }
    }

    private static ServiceProvider BuildEfServiceProvider<TDbContext>(TimeProvider timeProvider)
        where TDbContext : DbContext
    {
        var services = new ServiceCollection();
        services.AddSingleton(timeProvider);
        services.AddDbContext<TDbContext>(o =>
            o.UseSqlServer("Server=127.0.0.1;Database=Dummy;Trusted_Connection=True;"));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("inmemory");
            m.AddMessageContract<SampleOrderEvent>();
        });
        services.AddAsterOutbox<TDbContext>(o => o.DefaultTransport = "inmemory");
        return services.BuildServiceProvider();
    }

    [AsterMessage("unit.sqlguid.sample-order", 1)]
    private sealed record SampleOrderEvent(string OrderId);

    private sealed class SqlServerOutboxUnitDbContext(DbContextOptions<SqlServerOutboxUnitDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        }
    }

    private sealed class PostgreSqlDialectOutboxUnitDbContext(DbContextOptions<PostgreSqlDialectOutboxUnitDbContext> options)
        : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        }
    }
}
