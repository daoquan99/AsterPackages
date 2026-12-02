using System.Diagnostics;
using Aster.Messaging;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Message contract carried across load harness scenarios with a process-local
/// <see cref="Stopwatch"/> timestamp embedded directly in the JSON body (ADR-025 §3).
/// </summary>
[AsterMessage("aster.load.message", 1)]
public sealed record LoadTestMessage(
    string RunId,
    long Sequence,
    long SentTimestamp,
    string Padding);

/// <summary>
/// Helpers for sizing and constructing <see cref="LoadTestMessage"/> payloads.
/// </summary>
public static class LoadPayloadHelper
{
    private const int JsonEnvelopeOverheadBytes = 76;

    /// <summary>
    /// Creates a reusable ASCII padding string sized to approximate <paramref name="targetPayloadBytes"/>.
    /// </summary>
    public static string CreatePadding(int targetPayloadBytes)
    {
        var padLength = Math.Max(0, targetPayloadBytes - JsonEnvelopeOverheadBytes);
        return padLength == 0 ? string.Empty : new string('a', padLength);
    }

    /// <summary>
    /// Creates a <see cref="LoadTestMessage"/> stamped with the current <see cref="Stopwatch"/> timestamp.
    /// </summary>
    public static LoadTestMessage CreateMessage(string runId, long sequence, string padding) =>
        new(runId, sequence, Stopwatch.GetTimestamp(), padding);
}
