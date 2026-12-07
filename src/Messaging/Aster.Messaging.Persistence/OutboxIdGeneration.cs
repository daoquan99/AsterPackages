using System.Security.Cryptography;

namespace Aster.Messaging.Persistence;

/// <summary>
/// Internal seam for provider-specific outbox message and delivery identifier generation.
/// </summary>
internal interface IOutboxIdGenerator
{
    Guid NewId(DateTimeOffset utcNow);

    Guid NewBatchId(DateTimeOffset batchTimestamp, int ordinal);
}

/// <summary>
/// Generates 128-bit identifiers whose most significant bytes under SQL Server's
/// <c>uniqueidentifier</c> / <see cref="System.Data.SqlTypes.SqlGuid"/> byte-comparison order
/// increase monotonically, preventing clustered index page splits on SQL Server primary keys.
/// </summary>
/// <remarks>
/// <para>
/// Byte layout in RFC 9562 big-endian input order (<see cref="Guid(ReadOnlySpan{byte}, bool)"/> with <c>bigEndian: true</c>),
/// ordered from highest to lowest comparison weight under <see cref="System.Data.SqlTypes.SqlGuid.CompareTo(System.Data.SqlTypes.SqlGuid)"/>:
/// </para>
/// <list type="bullet">
/// <item><description><c>bytes[10..15]</c> (48 bits): Unix epoch milliseconds big-endian (first 6 bytes compared by SQL Server).</description></item>
/// <item><description><c>bytes[8..9]</c> (16 bits): RFC 9562 variant <c>10</c> in bits 7..6 of <c>bytes[8]</c> plus 14-bit process-wide monotonic sub-counter (<c>0..16,383</c>) big-endian (next 2 bytes compared by SQL Server).</description></item>
/// <item><description><c>bytes[0..5], bytes[6](low 4 bits), bytes[7]</c> (60 bits): Per-thread CSPRNG random bits; <c>bytes[6](high 4 bits)</c> = <c>0x80</c> (RFC 9562 custom UUIDv8 version nibble).</description></item>
/// </list>
/// <para>
/// <b>Cross-process collision math:</b> A single process allocates strictly increasing 62-bit stamps
/// <c>(effectiveMs &lt;&lt; 14) | subSeq</c> via an atomic CAS loop (rolling overflow past 16,383 IDs/ms into
/// <c>effectiveMs</c>), eliminating intra-process duplicates. Across <c>k</c> independent processes that allocate
/// the exact same <c>(effectiveMs, subSeq)</c> slot concurrently, 60 CSPRNG random bits provide
/// <c>2^60 (~1.153e18)</c> distinct values per slot, giving birthday collision probability
/// <c>k*(k-1) / (2 * 2^60)</c> per colliding slot (for <c>k = 100</c> pods hitting the identical slot in the same
/// millisecond, <c>~4.3e-15</c>).
/// </para>
/// </remarks>
internal sealed class SqlServerOutboxIdGenerator : IOutboxIdGenerator
{
    internal const int CounterBits = 14;
    internal const int CounterMask = (1 << CounterBits) - 1;
    internal const int RandomBits = 60;

    private const long MaxTimestampMs = (1L << 48) - 1;

    [ThreadStatic]
    private static EntropyBuffer? t_entropy;

    private long _lastStamp;

    public static SqlServerOutboxIdGenerator Shared { get; } = new();

    public Guid NewId(DateTimeOffset utcNow) =>
        CreateGuidFromStamp(ReserveStamp(utcNow.ToUnixTimeMilliseconds()));

    public Guid NewBatchId(DateTimeOffset batchTimestamp, int ordinal)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(ordinal);
        return CreateGuidFromStamp(ReserveStamp(batchTimestamp.ToUnixTimeMilliseconds()));
    }

    /// <summary>
    /// Creates the minimum <see cref="Guid"/> boundary for <paramref name="cutoffUtc"/> under SQL Server
    /// <c>uniqueidentifier</c> sorting, suitable for clustered primary-key range pruning (<c>WHERE [Id] &lt; @cutoffId</c>).
    /// </summary>
    internal static Guid CreateLowerBound(DateTimeOffset cutoffUtc)
    {
        var ms = Math.Clamp(cutoffUtc.ToUnixTimeMilliseconds(), 0L, MaxTimestampMs);
        Span<byte> bytes = stackalloc byte[16];
        bytes.Clear();
        bytes[8] = 0x80;
        bytes[10] = (byte)(ms >> 40);
        bytes[11] = (byte)(ms >> 32);
        bytes[12] = (byte)(ms >> 24);
        bytes[13] = (byte)(ms >> 16);
        bytes[14] = (byte)(ms >> 8);
        bytes[15] = (byte)ms;
        return new Guid(bytes, bigEndian: true);
    }

    private long ReserveStamp(long unixMs)
    {
        var clampedMs = Math.Clamp(unixMs, 0L, MaxTimestampMs);
        var baseStamp = clampedMs << CounterBits;

        var spinner = default(SpinWait);
        while (true)
        {
            var prev = Volatile.Read(ref _lastStamp);
            var next = baseStamp > prev ? baseStamp : prev + 1;
            if (Interlocked.CompareExchange(ref _lastStamp, next, prev) == prev)
            {
                return next;
            }

            spinner.SpinOnce();
        }
    }

    private static Guid CreateGuidFromStamp(long stamp)
    {
        var effectiveMs = stamp >> CounterBits;
        var subSeq = (int)(stamp & CounterMask);

        Span<byte> bytes = stackalloc byte[16];
        FillRandom8(bytes[..8]);

        // Preserve RFC 9562 version nibble 8 (custom layout) in upper 4 bits of bytes[6], leaving 60 random bits across bytes[0..7].
        bytes[6] = (byte)(0x80 | (bytes[6] & 0x0F));

        // Preserve RFC 9562 variant bits 10xxxxxx in bytes[8] while keeping unsigned big-endian ordering across bytes[8..9].
        bytes[8] = (byte)(0x80 | ((subSeq >> 8) & 0x3F));
        bytes[9] = (byte)(subSeq & 0xFF);

        // Highest-weight bytes under SQL Server uniqueidentifier comparison: 48-bit ms timestamp big-endian in bytes[10..15].
        bytes[10] = (byte)(effectiveMs >> 40);
        bytes[11] = (byte)(effectiveMs >> 32);
        bytes[12] = (byte)(effectiveMs >> 24);
        bytes[13] = (byte)(effectiveMs >> 16);
        bytes[14] = (byte)(effectiveMs >> 8);
        bytes[15] = (byte)effectiveMs;

        return new Guid(bytes, bigEndian: true);
    }

    private static void FillRandom8(Span<byte> target)
    {
        var buffer = t_entropy ??= new EntropyBuffer();
        buffer.Next8(target);
    }

    private sealed class EntropyBuffer
    {
        private const int BufferSize = 1024;
        private readonly byte[] _bytes = new byte[BufferSize];
        private int _offset = BufferSize;

        public void Next8(Span<byte> destination)
        {
            if (_offset + 8 > BufferSize)
            {
                RandomNumberGenerator.Fill(_bytes);
                _offset = 0;
            }

            _bytes.AsSpan(_offset, 8).CopyTo(destination);
            _offset += 8;
        }
    }
}
