using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;

namespace Aster.Mediator.SourceGenerator.Model;

// Incremental pipeline models (tech-design-p6-p9 §R1.8 / NIT16): only strings, numbers, enums, EquatableArray<T> and
// other models. Never ISymbol, Compilation, SyntaxNode, SemanticModel or Location, so cached steps never root a
// compilation and compare by value.

/// <summary>Source location captured as plain values; converted to a <see cref="Location"/> only when reporting.</summary>
internal sealed record LocationInfo(
    string FilePath,
    int Start,
    int Length,
    int StartLine,
    int StartCharacter,
    int EndLine,
    int EndCharacter)
{
    public static LocationInfo? From(Location? location)
    {
        if (location is null || !location.IsInSource)
        {
            return null;
        }

        var lineSpan = location.GetLineSpan();
        return new LocationInfo(
            lineSpan.Path ?? string.Empty,
            location.SourceSpan.Start,
            location.SourceSpan.Length,
            lineSpan.StartLinePosition.Line,
            lineSpan.StartLinePosition.Character,
            lineSpan.EndLinePosition.Line,
            lineSpan.EndLinePosition.Character);
    }

    public Location ToLocation() =>
        Location.Create(
            FilePath,
            new TextSpan(Start, Length),
            new LinePositionSpan(new LinePosition(StartLine, StartCharacter), new LinePosition(EndLine, EndCharacter)));
}

/// <summary>What the generator can do with a discovered handler class.</summary>
internal enum HandlerKind
{
    /// <summary>Concrete, accessible from generated code: registered by the module.</summary>
    Registrable = 0,

    /// <summary>Not accessible from generated code (private/protected nesting, file-local, inaccessible type argument).</summary>
    Inaccessible = 1,

    /// <summary>Open generic handler: skipped like the runtime does.</summary>
    OpenGeneric = 2,
}

/// <summary>One <c>IRequestHandler&lt;TRequest, TResponse&gt;</c> implemented by a handler.</summary>
/// <param name="RequestType">Fully qualified C# type name used in generated code.</param>
/// <param name="ResponseType">Fully qualified C# type name used in generated code (nullable annotations preserved).</param>
/// <param name="RequestKey">Runtime identity of the request type (nullability, tuple names and dynamic erased).</param>
/// <param name="ResponseKey">Runtime identity of the response type.</param>
/// <param name="RequestDisplay">Human-readable request name for diagnostics.</param>
/// <param name="ResponseDisplay">Human-readable response name for diagnostics.</param>
internal sealed record RequestRegistration(
    string RequestType,
    string ResponseType,
    string RequestKey,
    string ResponseKey,
    string RequestDisplay,
    string ResponseDisplay);

/// <summary>A class declaration that implements at least one Mediator handler interface.</summary>
internal sealed record HandlerModel(
    string HandlerType,
    string HandlerKey,
    string HandlerDisplay,
    HandlerKind Kind,
    EquatableArray<RequestRegistration> Requests,
    EquatableArray<string> Notifications,
    LocationInfo? Location);

/// <summary>Compilation-level facts needed by the generator.</summary>
internal sealed record CompilationModel(string AssemblyName, bool HasMediator, bool HasGeneratedContracts);

/// <summary>A diagnostic to report, captured as plain values.</summary>
internal sealed record DiagnosticInfo(string Id, EquatableArray<string> Arguments, LocationInfo? Location);

/// <summary>Final output of the pipeline: optional module source plus diagnostics.</summary>
internal sealed record GenerationModel(string? HintName, string? Source, EquatableArray<DiagnosticInfo> Diagnostics);
