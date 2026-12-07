using System.Globalization;
using System.Text.RegularExpressions;

namespace Aster.Architecture.Tests;

public sealed partial class EventIdUniquenessTests
{
    private static readonly Dictionary<int, HashSet<string>> DocumentedCategoryScopedOverlaps = new()
    {
        // MessagingRuntime (Aster.Messaging.MessagingRuntime) vs OutboxDispatcher (Aster.Messaging.Persistence.EntityFrameworkCore.OutboxDispatcher)
        [2001] = new HashSet<string>(["Aster.Messaging", "Aster.Messaging.Persistence"], StringComparer.Ordinal),
        [2002] = new HashSet<string>(["Aster.Messaging", "Aster.Messaging.Persistence"], StringComparer.Ordinal),
        [2003] = new HashSet<string>(["Aster.Messaging", "Aster.Messaging.Persistence"], StringComparer.Ordinal),
        // MessagingCleanupService (Aster.Messaging.Persistence.EntityFrameworkCore.MessagingCleanupService) vs MongoMessagingStartupValidator (Aster.Messaging.Persistence.MongoDb.MongoMessagingStartupValidator)
        [3201] = new HashSet<string>(["Aster.Messaging.Persistence.EFCore", "Aster.Messaging.Persistence.MongoDb"], StringComparer.Ordinal),
    };

    [Fact]
    public void EventIds_UniqueWithinEachPackage()
    {
        var occurrences = ScanSrcEventIds();
        Assert.True(
            occurrences.Count >= 151,
            $"Expected at least 151 EventId declarations across src/, found {occurrences.Count}.");

        var singleLineBaseline = ScanSrcEventIdsSingleLineBaseline();
        Assert.True(
            singleLineBaseline.Count >= 151,
            $"Expected independent single-line baseline to find at least 151 EventId declarations across src/, found {singleLineBaseline.Count}.");
        Assert.True(
            occurrences.Count >= singleLineBaseline.Count,
            $"Scanner found {occurrences.Count} EventId declarations, fewer than independent single-line baseline ({singleLineBaseline.Count}).");
        foreach (var expected in singleLineBaseline)
        {
            Assert.Contains(
                occurrences,
                actual => actual.Package == expected.Package
                          && actual.EventId == expected.EventId
                          && actual.RelativePath == expected.RelativePath
                          && actual.LineNumber == expected.LineNumber);
        }

        var duplicates = FindDuplicateEventIdsPerPackage(occurrences);
        Assert.True(
            duplicates.Count == 0,
            "Duplicate EventIds found within the same package:" + Environment.NewLine + string.Join(Environment.NewLine, duplicates));
    }

    [Fact]
    public void EventIds_CrossPackageOverlaps_MatchDocumentedCategoryScopedSet()
    {
        var occurrences = ScanSrcEventIds();
        var overlaps = occurrences
            .GroupBy(static o => o.EventId)
            .Where(static g => g.Select(static x => x.Package).Distinct(StringComparer.Ordinal).Count() > 1)
            .OrderBy(static g => g.Key)
            .ToArray();

        var failures = new List<string>();
        foreach (var group in overlaps)
        {
            var actualPackages = group.Select(static x => x.Package).ToHashSet(StringComparer.Ordinal);
            if (!DocumentedCategoryScopedOverlaps.TryGetValue(group.Key, out var expectedPackages)
                || !actualPackages.SetEquals(expectedPackages))
            {
                failures.Add(
                    $"EventId {group.Key} appears across unexpected packages: {string.Join(", ", group.Select(static x => $"{x.Package} ({x.RelativePath}:{x.LineNumber})"))}");
            }
        }

        foreach (var (expectedId, expectedPkgs) in DocumentedCategoryScopedOverlaps)
        {
            var actualPkgs = occurrences
                .Where(o => o.EventId == expectedId)
                .Select(static o => o.Package)
                .ToHashSet(StringComparer.Ordinal);
            if (!actualPkgs.SetEquals(expectedPkgs))
            {
                failures.Add(
                    $"Documented category-scoped EventId {expectedId} expected packages [{string.Join(", ", expectedPkgs)}], found [{string.Join(", ", actualPkgs)}].");
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));

        var observabilityPath = Path.Combine(ProjectDependencyTests.RepoRoot(), "docs", "site", "articles", "observability.md");
        var observabilityText = File.ReadAllText(observabilityPath);
        Assert.Contains("unique per logger category", observabilityText, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("2001`–`2003", observabilityText, StringComparison.Ordinal);
        Assert.Contains("3201", observabilityText, StringComparison.Ordinal);
    }

    [Fact]
    public void FindDuplicateEventIdsPerPackage_DetectsDuplicatesWithinSamePackage_AllowsDistinctPackages()
    {
        var samePackageDup = new[]
        {
            new EventIdOccurrence("Aster.Example", 42, "src/Example/A.cs", 10),
            new EventIdOccurrence("Aster.Example", 42, "src/Example/B.cs", 20),
            new EventIdOccurrence("Aster.Other", 42, "src/Other/C.cs", 30),
        };

        var duplicates = FindDuplicateEventIdsPerPackage(samePackageDup);
        var single = Assert.Single(duplicates);
        Assert.Contains("Aster.Example", single, StringComparison.Ordinal);
        Assert.Contains("42", single, StringComparison.Ordinal);

        var distinctPackagesOnly = new[]
        {
            new EventIdOccurrence("Aster.Example", 42, "src/Example/A.cs", 10),
            new EventIdOccurrence("Aster.Other", 42, "src/Other/C.cs", 30),
        };

        Assert.Empty(FindDuplicateEventIdsPerPackage(distinctPackagesOnly));
    }

    [Fact]
    public void ScanTextEventIds_HandlesPositionalNamedMultiLineAndIgnoresCommentsAndStrings()
    {
        const string sampleSource = """
            using Microsoft.Extensions.Logging;

            namespace Sample;

            internal static partial class SampleLog
            {
                // [LoggerMessage(9991, LogLevel.Information, "commented positional")]
                // EventId = 9992
                /*
                   [LoggerMessage(EventId = 9993, Level = LogLevel.Warning, Message = "block comment")]
                   new EventId(9994, "block comment")
                */
                [LoggerMessage(2001, LogLevel.Information, "EventId = 9995 new EventId(9996)")]
                public static partial void Positional(ILogger logger);

                [LoggerMessage(
                    EventId =
                        2002,
                    Level = LogLevel.Warning,
                    Message = "multi-line named property")]
                public static partial void MultiLineNamedProperty(ILogger logger);

                [LoggerMessage(
                    2003,
                    LogLevel.Error,
                    "multi-line positional")]
                public static partial void MultiLinePositional(ILogger logger);

                [LoggerMessage(
                    level: LogLevel.Debug,
                    message: "named param ) with parens",
                    eventId:
                        2004)]
                public static partial void NamedEventIdArg(ILogger logger);

                [LoggerMessageAttribute(2005, LogLevel.Information, "attribute suffix")]
                public static partial void AttributeSuffix(ILogger logger);

                private static readonly EventId InlineCtor = new EventId(
                    2006,
                    "multi-line ctor");
            }
            """;

        var occurrences = ScanTextEventIds(sampleSource, "Aster.Sample", "src/Sample/SampleLog.cs");

        Assert.Equal(
            [2001, 2002, 2003, 2004, 2005, 2006],
            occurrences.Select(static o => o.EventId).ToArray());
        Assert.Equal(13, occurrences[0].LineNumber);
        Assert.Equal(18, occurrences[1].LineNumber);
        Assert.Equal(24, occurrences[2].LineNumber);
        Assert.Equal(33, occurrences[3].LineNumber);
        Assert.Equal(36, occurrences[4].LineNumber);
        Assert.Equal(40, occurrences[5].LineNumber);
    }

    internal static IReadOnlyList<EventIdOccurrence> ScanSrcEventIds()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var results = new List<EventIdOccurrence>();

        foreach (var csproj in ProjectDependencyTests.SrcProjects())
        {
            var packageName = Path.GetFileNameWithoutExtension(csproj);
            var projectDir = Path.GetDirectoryName(csproj)!;

            foreach (var csFile in Directory.GetFiles(projectDir, "*.cs", SearchOption.AllDirectories))
            {
                if (csFile.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
                    .Any(static segment => segment is "bin" or "obj"))
                {
                    continue;
                }

                var relPath = Path.GetRelativePath(root, csFile).Replace('\\', '/');
                var content = File.ReadAllText(csFile);
                results.AddRange(ScanTextEventIds(content, packageName, relPath));
            }
        }

        return results;
    }

    internal static IReadOnlyList<EventIdOccurrence> ScanSrcEventIdsSingleLineBaseline()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var results = new List<EventIdOccurrence>();

        foreach (var csproj in ProjectDependencyTests.SrcProjects())
        {
            var packageName = Path.GetFileNameWithoutExtension(csproj);
            var projectDir = Path.GetDirectoryName(csproj)!;

            foreach (var csFile in Directory.GetFiles(projectDir, "*.cs", SearchOption.AllDirectories))
            {
                if (csFile.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar)
                    .Any(static segment => segment is "bin" or "obj"))
                {
                    continue;
                }

                var relPath = Path.GetRelativePath(root, csFile).Replace('\\', '/');
                var lineNumber = 0;
                foreach (var line in File.ReadLines(csFile))
                {
                    lineNumber++;
                    if (line.TrimStart().StartsWith("//", StringComparison.Ordinal))
                    {
                        continue;
                    }

                    foreach (Match match in SingleLineBaselinePattern().Matches(line))
                    {
                        var idGroup = match.Groups["id"];
                        if (idGroup.Success
                            && int.TryParse(idGroup.Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id))
                        {
                            results.Add(new EventIdOccurrence(packageName, id, relPath, lineNumber));
                        }
                    }
                }
            }
        }

        return results;
    }

    internal static IReadOnlyList<EventIdOccurrence> ScanTextEventIds(string source, string packageName, string relativePath)
    {
        var sanitized = StripCommentsAndStringLiteralsPreserveNewlines(source);
        var results = new List<EventIdOccurrence>();

        var lineNumber = 1;
        var lastIndex = 0;

        foreach (Match match in EventIdPattern().Matches(sanitized))
        {
            var idGroup = match.Groups["id"];
            if (!idGroup.Success
                || !int.TryParse(idGroup.Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id))
            {
                continue;
            }

            lineNumber += CountNewlines(sanitized, lastIndex, idGroup.Index);
            lastIndex = idGroup.Index;
            results.Add(new EventIdOccurrence(packageName, id, relativePath, lineNumber));
        }

        return results;
    }

    private static int CountNewlines(string text, int startInclusive, int endExclusive)
    {
        var count = 0;
        for (var i = startInclusive; i < endExclusive; i++)
        {
            if (text[i] == '\n')
            {
                count++;
            }
        }

        return count;
    }

    private static string StripCommentsAndStringLiteralsPreserveNewlines(string source)
    {
        var buffer = source.ToCharArray();
        var length = buffer.Length;
        var i = 0;

        while (i < length)
        {
            var ch = buffer[i];

            // Line comment: //...
            if (ch == '/' && i + 1 < length && buffer[i + 1] == '/')
            {
                buffer[i++] = ' ';
                buffer[i++] = ' ';
                while (i < length && buffer[i] != '\n')
                {
                    if (buffer[i] != '\r')
                    {
                        buffer[i] = ' ';
                    }

                    i++;
                }

                continue;
            }

            // Block comment: /*...*/
            if (ch == '/' && i + 1 < length && buffer[i + 1] == '*')
            {
                buffer[i++] = ' ';
                buffer[i++] = ' ';
                while (i < length)
                {
                    if (buffer[i] == '*' && i + 1 < length && buffer[i + 1] == '/')
                    {
                        buffer[i++] = ' ';
                        buffer[i++] = ' ';
                        break;
                    }

                    if (buffer[i] is not ('\r' or '\n'))
                    {
                        buffer[i] = ' ';
                    }

                    i++;
                }

                continue;
            }

            // Char literal: '...'
            if (ch == '\'')
            {
                i++;
                while (i < length)
                {
                    if (buffer[i] == '\\' && i + 1 < length)
                    {
                        buffer[i++] = ' ';
                        buffer[i++] = ' ';
                        continue;
                    }

                    if (buffer[i] == '\'')
                    {
                        i++;
                        break;
                    }

                    if (buffer[i] is not ('\r' or '\n'))
                    {
                        buffer[i] = ' ';
                    }

                    i++;
                }

                continue;
            }

            // Raw string literal: """...""" (or $"""...""", $$"""...""", etc.)
            if (ch == '"' || (ch == '$' && i + 1 < length && buffer[i + 1] == '"'))
            {
                if (ch == '$')
                {
                    while (i < length && buffer[i] == '$')
                    {
                        i++;
                    }
                }

                var quoteCount = 0;
                while (i + quoteCount < length && buffer[i + quoteCount] == '"')
                {
                    quoteCount++;
                }

                if (quoteCount >= 3)
                {
                    i += quoteCount;
                    while (i < length)
                    {
                        if (buffer[i] == '"')
                        {
                            var run = 0;
                            while (i + run < length && buffer[i + run] == '"')
                            {
                                run++;
                            }

                            if (run >= quoteCount)
                            {
                                i += run;
                                break;
                            }

                            for (var q = 0; q < run; q++)
                            {
                                buffer[i + q] = ' ';
                            }

                            i += run;
                            continue;
                        }

                        if (buffer[i] is not ('\r' or '\n'))
                        {
                            buffer[i] = ' ';
                        }

                        i++;
                    }

                    continue;
                }

                // Regular string literal: "..."
                i++;
                while (i < length)
                {
                    if (buffer[i] == '\\' && i + 1 < length)
                    {
                        buffer[i++] = ' ';
                        buffer[i++] = ' ';
                        continue;
                    }

                    if (buffer[i] == '"')
                    {
                        i++;
                        break;
                    }

                    if (buffer[i] is not ('\r' or '\n'))
                    {
                        buffer[i] = ' ';
                    }

                    i++;
                }

                continue;
            }

            // Verbatim string literal: @"..." or $@"..." or @$"..."
            if ((ch == '@' && i + 1 < length && buffer[i + 1] == '"')
                || (ch == '$' && i + 2 < length && buffer[i + 1] == '@' && buffer[i + 2] == '"')
                || (ch == '@' && i + 2 < length && buffer[i + 1] == '$' && buffer[i + 2] == '"'))
            {
                while (i < length && buffer[i] != '"')
                {
                    i++;
                }

                if (i < length)
                {
                    i++;
                    while (i < length)
                    {
                        if (buffer[i] == '"')
                        {
                            if (i + 1 < length && buffer[i + 1] == '"')
                            {
                                buffer[i++] = ' ';
                                buffer[i++] = ' ';
                                continue;
                            }

                            i++;
                            break;
                        }

                        if (buffer[i] is not ('\r' or '\n'))
                        {
                            buffer[i] = ' ';
                        }

                        i++;
                    }
                }

                continue;
            }

            i++;
        }

        return new string(buffer);
    }

    internal static IReadOnlyList<string> FindDuplicateEventIdsPerPackage(IEnumerable<EventIdOccurrence> occurrences) =>
        occurrences
            .GroupBy(static o => (o.Package, o.EventId))
            .Where(static g => g.Count() > 1)
            .OrderBy(static g => g.Key.Package, StringComparer.Ordinal)
            .ThenBy(static g => g.Key.EventId)
            .Select(static g =>
                $"{g.Key.Package} EventId {g.Key.EventId}: {string.Join(", ", g.Select(static x => $"{x.RelativePath}:{x.LineNumber}"))}")
            .ToArray();

    internal sealed record EventIdOccurrence(string Package, int EventId, string RelativePath, int LineNumber);

    [GeneratedRegex(
        @"(?:\bEventId\s*=\s*(?<id>\d+)\b|\[\s*(?:(?:global::)?Microsoft\.Extensions\.Logging\.)?LoggerMessage(?:Attribute)?\s*\(\s*(?:(?:eventId\s*:\s*)?(?<id>\d+)\b|[^\]]*\beventId\s*:\s*(?<id>\d+)\b)|\bnew\s+(?:(?:global::)?Microsoft\.Extensions\.Logging\.)?EventId\s*\(\s*(?<id>\d+)\b)",
        RegexOptions.CultureInvariant)]
    private static partial Regex EventIdPattern();

    [GeneratedRegex(
        @"^\s*(?:EventId\s*=\s*(?<id>\d+)\b|\[\s*(?:(?:global::)?Microsoft\.Extensions\.Logging\.)?LoggerMessage(?:Attribute)?\s*\(\s*(?:eventId\s*:\s*)?(?<id>\d+)\b)",
        RegexOptions.CultureInvariant)]
    private static partial Regex SingleLineBaselinePattern();
}
