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
        Assert.NotEmpty(occurrences);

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
                var lines = File.ReadAllLines(csFile);
                for (var i = 0; i < lines.Length; i++)
                {
                    var line = lines[i];
                    foreach (Match match in EventIdPattern().Matches(line))
                    {
                        var rawId = match.Groups["attrId"].Success
                            ? match.Groups["attrId"].Value
                            : match.Groups["ctorId"].Value;
                        if (int.TryParse(rawId, NumberStyles.Integer, CultureInfo.InvariantCulture, out var id))
                        {
                            results.Add(new EventIdOccurrence(packageName, id, relPath, i + 1));
                        }
                    }
                }
            }
        }

        return results;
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

    [GeneratedRegex(@"(?:\bEventId\s*=\s*(?<attrId>\d+)|\bnew\s+EventId\s*\(\s*(?<ctorId>\d+))", RegexOptions.CultureInvariant)]
    private static partial Regex EventIdPattern();
}
