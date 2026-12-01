using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>Each ASTER2001–2010 has a positive (id, severity, location) and a negative test (test-plan-p6-p9 §5.3).</summary>
public sealed class DiagnosticTests
{
    private static string Source(string types, string members, string classDeclaration = "[GenerateMappings] public static partial class M") => $$"""
        using System;
        using System.Collections.Generic;
        using Aster.Mapping;

        namespace D
        {
        {{types}}

            {{classDeclaration}}
            {
        {{members}}
            }
        }
        """;

    private const string SimpleTypes = """
            public sealed class S { public int Id { get; set; } public string Name { get; set; } = ""; }
            public sealed class T { public long Id { get; set; } public string Name { get; set; } = ""; }
        """;

    private static void AssertSingle(string source, string id, DiagnosticSeverity severity, string locationText)
    {
        var result = GeneratorHarness.Run(source);
        var diagnostic = Assert.Single(result.WithId(id));
        Assert.Equal(severity, diagnostic.Severity);
        Assert.Equal("Input.cs", diagnostic.Location.GetLineSpan().Path);
        var text = source.Substring(diagnostic.Location.SourceSpan.Start, diagnostic.Location.SourceSpan.Length);
        Assert.StartsWith(locationText, text, StringComparison.Ordinal);
    }

    private static void AssertClean(string source)
    {
        var result = GeneratorHarness.Run(source);
        Assert.Empty(result.GeneratorDiagnostics);
        Assert.Empty(result.CompilationProblems());
    }

    [Fact]
    public void ASTER2001_UnmappedMember()
    {
        const string types = """
                public sealed class S { public int Id { get; set; } }
                public sealed class T { public int Id { get; set; } public int Extra { get; set; } }
            """;
        AssertSingle(Source(types, "public static partial T ToT(S source);"), "ASTER2001", DiagnosticSeverity.Error, "ToT");
        AssertClean(Source(types, "[IgnoreMember(nameof(T.Extra))] public static partial T ToT(S source);"));
    }

    [Fact]
    public void ASTER2002_NoConversionRule()
    {
        const string types = """
                public sealed class S { public long Id { get; set; } }
                public sealed class T { public int Id { get; set; } }
                public sealed class U { public decimal Id { get; set; } }
            """;
        AssertSingle(Source(types, "public static partial T ToT(S source);"), "ASTER2002", DiagnosticSeverity.Error, "ToT");
        AssertClean(Source(types, "public static partial U ToU(S source);"));
    }

    [Fact]
    public void ASTER2003_ComplexMemberWithoutPartialMethod()
    {
        const string types = """
                public sealed class C { public int V { get; set; } }
                public sealed class CD { public int V { get; set; } }
                public sealed class S { public C? Child { get; set; } }
                public sealed class T { public CD? Child { get; set; } }
            """;
        AssertSingle(Source(types, "public static partial T ToT(S source);"), "ASTER2003", DiagnosticSeverity.Error, "ToT");
        AssertClean(Source(types, "public static partial T ToT(S source);\npublic static partial CD ToCd(C source);"));
    }

    [Fact]
    public void ASTER2004_UnknownMemberName()
    {
        AssertSingle(
            Source(SimpleTypes, "[MapMember(\"Nope\", nameof(T.Name))] public static partial T ToT(S source);"),
            "ASTER2004",
            DiagnosticSeverity.Error,
            "ToT");
        AssertSingle(
            Source(SimpleTypes, "[IgnoreMember(\"Missing\")] public static partial T ToT(S source);"),
            "ASTER2004",
            DiagnosticSeverity.Error,
            "ToT");
        AssertClean(Source(SimpleTypes, "[MapMember(nameof(S.Name), nameof(T.Name))] public static partial T ToT(S source);"));
    }

    [Fact]
    public void ASTER2005_AmbiguousNameMatch()
    {
        const string types = """
                public sealed class S { public int Value { get; set; } public int VALUE { get; set; } }
                public sealed class T { public int value { get; set; } }
                public sealed class U { public int Value { get; set; } }
            """;
        AssertSingle(Source(types, "public static partial T ToT(S source);"), "ASTER2005", DiagnosticSeverity.Error, "ToT");
        AssertClean(Source(types, "public static partial U ToU(S source);"));
    }

    [Fact]
    public void ASTER2006_ConstructorOrRequired()
    {
        const string types = """
                public sealed class S { public int Id { get; set; } }
                public sealed class T { public required int Id { get; set; } }
                public sealed class R { public R(int id, string missing) { } }
            """;
        AssertSingle(Source(types, "[IgnoreMember(nameof(T.Id))] public static partial T ToT(S source);"), "ASTER2006", DiagnosticSeverity.Error, "ToT");
        AssertSingle(Source(types, "public static partial R ToR(S source);"), "ASTER2006", DiagnosticSeverity.Error, "ToR");
        AssertClean(Source(types, "public static partial T ToT(S source);"));
    }

    [Fact]
    public void ASTER2007_EnumMissingNameOrFlags()
    {
        const string types = """
                public enum E1 { A, B, C }
                public enum E2 { A, B }
                public enum E3 { C, B, A }
                [Flags] public enum F { None = 0, A = 1 }
                public sealed class S { public E1 V { get; set; } }
                public sealed class T { public E2 V { get; set; } }
                public sealed class U { public E3 V { get; set; } }
                public sealed class SF { public F V { get; set; } }
                public sealed class TS { public string V { get; set; } = ""; }
            """;
        AssertSingle(Source(types, "public static partial T ToT(S source);"), "ASTER2007", DiagnosticSeverity.Error, "ToT");
        AssertSingle(Source(types, "public static partial TS ToTs(SF source);"), "ASTER2007", DiagnosticSeverity.Error, "ToTs");
        AssertClean(Source(types, "public static partial U ToU(S source);"));
    }

    [Fact]
    public void ASTER2008_InvalidDeclaration()
    {
        AssertSingle(
            Source(SimpleTypes, "public static partial T ToT(S source);", "[GenerateMappings] public partial class M"),
            "ASTER2008",
            DiagnosticSeverity.Error,
            "M");
        AssertSingle(
            Source(SimpleTypes, "public static partial T ToT(S source, int extra);"),
            "ASTER2008",
            DiagnosticSeverity.Error,
            "ToT");
        AssertSingle(
            Source(SimpleTypes, "public static partial X ToX<X>(S source) where X : new();"),
            "ASTER2008",
            DiagnosticSeverity.Error,
            "ToX");
        AssertClean(Source(SimpleTypes, "public static partial T ToT(S source);"));
    }

    [Fact]
    public void ASTER2009_DuplicatePairSameKind()
    {
        AssertSingle(
            Source(SimpleTypes, "public static partial T ToT(S source);\npublic static partial T Again(S source);"),
            "ASTER2009",
            DiagnosticSeverity.Error,
            "Again");
        AssertClean(Source(SimpleTypes, "public static partial T ToT(S source);\npublic static partial void ToT(S source, T destination);"));
    }

    [Fact]
    public void ASTER2010_MaxDepthOutOfRange_ClampedTo64()
    {
        var source = Source(SimpleTypes, "public static partial T ToT(S source);", "[GenerateMappings(MaxDepth = 0)] public static partial class M");
        AssertSingle(source, "ASTER2010", DiagnosticSeverity.Warning, "GenerateMappings");
        Assert.Contains("return __Map_0(@source, 0, 64);", GeneratorHarness.Run(source).GeneratedSource(), StringComparison.Ordinal);
        AssertClean(Source(SimpleTypes, "public static partial T ToT(S source);", "[GenerateMappings(MaxDepth = 1024)] public static partial class M"));
    }

    [Fact]
    public void NoAttribute_NoOutput()
    {
        var result = GeneratorHarness.Run(Source(SimpleTypes, "public static T ToT(S source) => new();", "public static partial class M"));
        Assert.Empty(result.GeneratorDiagnostics);
        Assert.Empty(result.DriverResult.Results.SelectMany(r => r.GeneratedSources));
    }
}
