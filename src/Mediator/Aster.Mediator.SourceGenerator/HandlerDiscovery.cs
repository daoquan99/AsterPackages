using System.Text;
using Aster.Mediator.SourceGenerator.Model;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Aster.Mediator.SourceGenerator;

/// <summary>
/// Syntax predicate and semantic transform: turns a class declaration into a symbol-free <see cref="HandlerModel"/>
/// using the same handler rules as the runtime reflection scan (concrete class, not open generic).
/// </summary>
internal static class HandlerDiscovery
{
    internal const string RequestHandlerMetadataName = "Aster.Mediator.IRequestHandler`2";
    internal const string NotificationHandlerMetadataName = "Aster.Mediator.INotificationHandler`1";
    internal const string RegistrarMetadataName = "Aster.Mediator.AsterGeneratedMediatorRegistrar";
    internal const string ModuleAttributeMetadataName = "Aster.Mediator.AsterGeneratedMediatorModuleAttribute";
    internal const string ModuleInterfaceMetadataName = "Aster.Mediator.IAsterGeneratedMediatorModule";

    private static readonly SymbolDisplayFormat CodeFormat = SymbolDisplayFormat.FullyQualifiedFormat
        .WithMiscellaneousOptions(
            SymbolDisplayFormat.FullyQualifiedFormat.MiscellaneousOptions
            | SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier);

    private static readonly SymbolDisplayFormat DisplayFormat = SymbolDisplayFormat.CSharpErrorMessageFormat;

    public static bool IsCandidate(SyntaxNode node) => node switch
    {
        ClassDeclarationSyntax { BaseList: not null } => true,
        RecordDeclarationSyntax { BaseList: not null } record => !record.ClassOrStructKeyword.IsKind(SyntaxKind.StructKeyword),
        _ => false,
    };

    public static CompilationModel DescribeCompilation(Compilation compilation) =>
        new(
            compilation.AssemblyName ?? string.Empty,
            compilation.GetTypeByMetadataName(RequestHandlerMetadataName) is not null,
            compilation.GetTypeByMetadataName(RegistrarMetadataName) is not null
                && compilation.GetTypeByMetadataName(ModuleAttributeMetadataName) is not null
                && compilation.GetTypeByMetadataName(ModuleInterfaceMetadataName) is not null);

    public static HandlerModel? Transform(GeneratorSyntaxContext context, CancellationToken ct)
    {
        if (context.SemanticModel.GetDeclaredSymbol(context.Node, ct) is not INamedTypeSymbol symbol
            || symbol.TypeKind != TypeKind.Class
            || symbol.IsAbstract)
        {
            return null;
        }

        var compilation = context.SemanticModel.Compilation;
        var requestHandler = compilation.GetTypeByMetadataName(RequestHandlerMetadataName);
        var notificationHandler = compilation.GetTypeByMetadataName(NotificationHandlerMetadataName);
        if (requestHandler is null || notificationHandler is null)
        {
            return null;
        }

        var requests = new List<RequestRegistration>();
        var notifications = new List<string>();
        var notificationKeys = new HashSet<string>(StringComparer.Ordinal);
        var allTypeArgumentsAccessible = true;

        foreach (var iface in symbol.AllInterfaces)
        {
            ct.ThrowIfCancellationRequested();
            var definition = iface.OriginalDefinition;
            if (SymbolEqualityComparer.Default.Equals(definition, requestHandler))
            {
                var request = iface.TypeArguments[0];
                var response = iface.TypeArguments[1];
                if (request is IErrorTypeSymbol || response is IErrorTypeSymbol)
                {
                    return null;
                }

                allTypeArgumentsAccessible &= IsAccessibleFromGeneratedCode(request, compilation) && IsAccessibleFromGeneratedCode(response, compilation);
                AddRequest(requests, new RequestRegistration(
                    request.ToDisplayString(CodeFormat),
                    response.ToDisplayString(CodeFormat),
                    RuntimeKey(request),
                    RuntimeKey(response),
                    request.ToDisplayString(DisplayFormat),
                    response.ToDisplayString(DisplayFormat)),
                    request);
            }
            else if (SymbolEqualityComparer.Default.Equals(definition, notificationHandler))
            {
                var notification = iface.TypeArguments[0];
                if (notification is IErrorTypeSymbol)
                {
                    return null;
                }

                allTypeArgumentsAccessible &= IsAccessibleFromGeneratedCode(notification, compilation);

                // Interfaces differing only by nullability/tuple names are one runtime interface: keep the first.
                if (notificationKeys.Add(RuntimeKey(notification)))
                {
                    notifications.Add(notification.ToDisplayString(CodeFormat));
                }
            }
        }

        if (requests.Count == 0 && notifications.Count == 0)
        {
            return null;
        }

        var kind = IsOpenGeneric(symbol)
            ? HandlerKind.OpenGeneric
            : !allTypeArgumentsAccessible || !IsAccessibleFromGeneratedCode(symbol, compilation)
                ? HandlerKind.Inaccessible
                : HandlerKind.Registrable;

        var location = context.Node is TypeDeclarationSyntax declaration
            ? declaration.Identifier.GetLocation()
            : context.Node.GetLocation();

        return new HandlerModel(
            symbol.ToDisplayString(CodeFormat),
            RuntimeKey(symbol),
            symbol.ToDisplayString(DisplayFormat),
            kind,
            EquatableArray<RequestRegistration>.From(requests),
            EquatableArray<string>.From(notifications),
            LocationInfo.From(location));
    }

    /// <summary>
    /// Adds a request registration, collapsing interfaces that are the same runtime interface (differing only by
    /// nullability, tuple names or <c>dynamic</c>). When a handler implements such variants, the variant whose response
    /// annotation matches the request's own <c>IRequest&lt;TResponse&gt;</c> declaration is kept, so the generated
    /// <c>TRequest : IRequest&lt;TResponse&gt;</c> constraint has no nullability mismatch.
    /// </summary>
    private static void AddRequest(List<RequestRegistration> requests, RequestRegistration candidate, ITypeSymbol request)
    {
        for (var i = 0; i < requests.Count; i++)
        {
            var existing = requests[i];
            if (existing.RequestKey != candidate.RequestKey || existing.ResponseKey != candidate.ResponseKey)
            {
                continue;
            }

            if (!DeclaresResponse(request, existing.ResponseType) && DeclaresResponse(request, candidate.ResponseType))
            {
                requests[i] = candidate;
            }

            return;
        }

        requests.Add(candidate);
    }

    private static bool DeclaresResponse(ITypeSymbol request, string responseCode)
    {
        foreach (var iface in request.AllInterfaces)
        {
            if (iface.OriginalDefinition.MetadataName == "IRequest`1"
                && iface.ContainingNamespace?.ToDisplayString() == "Aster.Mediator"
                && iface.TypeArguments[0].ToDisplayString(CodeFormat) == responseCode)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsOpenGeneric(INamedTypeSymbol symbol)
    {
        for (var current = symbol; current is not null; current = current.ContainingType)
        {
            if (current.TypeParameters.Length > 0)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Whether a type can be named from a top-level internal class of the compilation's assembly. Uses Roslyn's
    /// accessibility rules (<see cref="Compilation.IsSymbolAccessibleWithin"/>), so <c>internal</c> or
    /// <c>protected internal</c> types of other assemblies without InternalsVisibleTo are rejected, and recurses into
    /// generic arguments and array element types.
    /// </summary>
    internal static bool IsAccessibleFromGeneratedCode(ITypeSymbol type, Compilation compilation)
    {
        switch (type)
        {
            case IArrayTypeSymbol array:
                return IsAccessibleFromGeneratedCode(array.ElementType, compilation);
            case ITypeParameterSymbol:
            case IPointerTypeSymbol:
            case IFunctionPointerTypeSymbol:
            case IErrorTypeSymbol:
                return false;
            case INamedTypeSymbol named:
                if (named.IsFileLocal)
                {
                    return false;
                }

                for (var current = named; current is not null; current = current.ContainingType)
                {
                    if (current.DeclaredAccessibility is not (Accessibility.Public or Accessibility.Internal or Accessibility.ProtectedOrInternal)
                        || !compilation.IsSymbolAccessibleWithin(current.OriginalDefinition, compilation.Assembly))
                    {
                        return false;
                    }
                }

                foreach (var argument in named.TypeArguments)
                {
                    if (!IsAccessibleFromGeneratedCode(argument, compilation))
                    {
                        return false;
                    }
                }

                return true;
            default:
                return true;
        }
    }

    /// <summary>
    /// Runtime type identity (like <c>Type</c> equality): erases nullable reference annotations, tuple element names and
    /// <c>dynamic</c> (which is <c>object</c> at runtime).
    /// </summary>
    internal static string RuntimeKey(ITypeSymbol type)
    {
        var builder = new StringBuilder();
        AppendRuntimeKey(builder, type);
        return builder.ToString();
    }

    private static void AppendRuntimeKey(StringBuilder builder, ITypeSymbol type)
    {
        switch (type)
        {
            case IDynamicTypeSymbol:
                builder.Append("System.Object");
                return;
            case IArrayTypeSymbol array:
                AppendRuntimeKey(builder, array.ElementType);
                builder.Append('[').Append(',', array.Rank - 1).Append(']');
                return;
            case INamedTypeSymbol named:
                var definition = named.IsTupleType && named.TupleUnderlyingType is { } underlying ? underlying : named;
                AppendDefinitionName(builder, definition.OriginalDefinition);
                if (definition.TypeArguments.Length > 0 && !definition.IsUnboundGenericType)
                {
                    builder.Append('[');
                    for (var i = 0; i < definition.TypeArguments.Length; i++)
                    {
                        if (i > 0)
                        {
                            builder.Append(',');
                        }

                        AppendRuntimeKey(builder, definition.TypeArguments[i]);
                    }

                    builder.Append(']');
                }

                return;
            default:
                builder.Append(type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat));
                return;
        }
    }

    private static void AppendDefinitionName(StringBuilder builder, INamedTypeSymbol definition)
    {
        if (definition.ContainingType is { } containing)
        {
            AppendDefinitionName(builder, containing);
            builder.Append('+');
        }
        else if (definition.ContainingNamespace is { IsGlobalNamespace: false } ns)
        {
            builder.Append(ns.ToDisplayString()).Append('.');
        }

        builder.Append(definition.MetadataName);
    }
}
