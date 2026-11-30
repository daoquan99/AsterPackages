using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using Aster.Mapping.SourceGenerator.Model;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Aster.Mapping.SourceGenerator;

/// <summary>Turns one <c>[GenerateMappings]</c> class into a value-equatable <see cref="MappingClassModel"/>.</summary>
internal static class MappingClassAnalyzer
{
    public const string GenerateMappingsAttribute = "Aster.Mapping.GenerateMappingsAttribute";
    private const string MapMemberAttribute = "Aster.Mapping.MapMemberAttribute";
    private const string IgnoreMemberAttribute = "Aster.Mapping.IgnoreMemberAttribute";
    private const int DefaultMaxDepth = 64;

    private static readonly string GeneratorVersion =
        typeof(MappingClassAnalyzer).Assembly.GetName().Version?.ToString() ?? "1.0.0.0";

    public static MappingClassModel Analyze(GeneratorAttributeSyntaxContext context, CancellationToken cancellationToken)
    {
        var type = (INamedTypeSymbol)context.TargetSymbol;
        var syntax = (ClassDeclarationSyntax)context.TargetNode;
        var hintName = HintName(type);
        var diagnostics = new List<DiagnosticInfo>();

        var classError = ValidateClass(type, syntax);
        if (classError is not null)
        {
            diagnostics.Add(Info(MappingDiagnostics.InvalidDeclaration, syntax.Identifier.GetLocation(), classError));
            return new MappingClassModel(hintName, null, new EquatableArray<DiagnosticInfo>(diagnostics));
        }

        var maxDepth = ReadMaxDepth(context.Attributes[0], diagnostics);
        var methods = CollectMethods(type, diagnostics, cancellationToken);

        var createMaps = new Dictionary<TypePair, int>();
        var intoMaps = new Dictionary<TypePair, int>();
        foreach (var method in methods.Where(m => m.Valid))
        {
            var registry = method.IsInto ? intoMaps : createMaps;
            if (registry.TryGetValue(method.Pair, out var firstIndex))
            {
                method.Valid = false;
                diagnostics.Add(Info(
                    MappingDiagnostics.DuplicateMethod,
                    method.Location,
                    method.Symbol.Name,
                    TypeShapes.Format(method.Source),
                    TypeShapes.Format(method.Destination),
                    methods[firstIndex].Symbol.Name));
                continue;
            }

            registry[method.Pair] = method.Index;
        }

        var planner = new GenPlanner(context.SemanticModel.Compilation, createMaps);
        var emitter = new GenEmitter();
        var bodies = new List<string>();
        foreach (var method in methods.Where(m => m.Valid))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var errors = new List<GenError>();
            var rules = BuildRules(method, errors);
            var plan = errors.Count == 0 ? planner.PlanMap(method.Source, method.Destination, rules, errors) : null;
            foreach (var error in errors)
            {
                diagnostics.Add(Info(error.Descriptor, method.Location, error.Args));
            }

            if (plan is null || errors.Count > 0)
            {
                method.Valid = false;
                continue;
            }

            method.Planned = true;
            bodies.Add(method.IsInto
                ? emitter.EmitIntoMethod(InternalName(method), plan)
                : emitter.EmitCreateMethod(InternalName(method), plan));
        }

        var source = Emit(type, methods, createMaps, intoMaps, maxDepth, bodies, emitter.Helpers);
        return new MappingClassModel(hintName, source, new EquatableArray<DiagnosticInfo>(diagnostics));
    }

    public static Diagnostic ToDiagnostic(DiagnosticInfo info)
    {
        var location = info.Location is { } l
            ? Location.Create(
                l.FilePath,
                new Microsoft.CodeAnalysis.Text.TextSpan(l.SpanStart, l.SpanLength),
                new Microsoft.CodeAnalysis.Text.LinePositionSpan(
                    new Microsoft.CodeAnalysis.Text.LinePosition(l.StartLine, l.StartCharacter),
                    new Microsoft.CodeAnalysis.Text.LinePosition(l.EndLine, l.EndCharacter)))
            : Location.None;
        return Diagnostic.Create(MappingDiagnostics.Get(info.Id), location, info.MessageArgs.Cast<object>().ToArray());
    }

    private static string? ValidateClass(INamedTypeSymbol type, ClassDeclarationSyntax syntax)
    {
        if (!type.IsStatic || !syntax.Modifiers.Any(SyntaxKind.PartialKeyword))
        {
            return $"[GenerateMappings] class '{type.Name}' must be declared 'static partial'";
        }

        if (type.IsGenericType)
        {
            return $"[GenerateMappings] class '{type.Name}' must not be generic";
        }

        for (var containing = type.ContainingType; containing is not null; containing = containing.ContainingType)
        {
            var declaration = containing.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax() as TypeDeclarationSyntax;
            if (containing.IsGenericType || declaration is null || !declaration.Modifiers.Any(SyntaxKind.PartialKeyword))
            {
                return $"[GenerateMappings] class '{type.Name}' is nested in '{containing.Name}', which must be a non-generic partial type";
            }
        }

        return null;
    }

    private static int ReadMaxDepth(AttributeData attribute, List<DiagnosticInfo> diagnostics)
    {
        foreach (var argument in attribute.NamedArguments)
        {
            if (argument.Key == "MaxDepth" && argument.Value.Value is int value)
            {
                if (value is >= 1 and <= 1024)
                {
                    return value;
                }

                var location = attribute.ApplicationSyntaxReference?.GetSyntax().GetLocation();
                diagnostics.Add(Info(MappingDiagnostics.MaxDepthOutOfRange, location, TypeShapes.Invariant(value)));
                return DefaultMaxDepth;
            }
        }

        return DefaultMaxDepth;
    }

    private static List<MethodInfo> CollectMethods(INamedTypeSymbol type, List<DiagnosticInfo> diagnostics, CancellationToken cancellationToken)
    {
        var result = new List<MethodInfo>();

        // Partial class parts may live in several files; GetMembers() follows syntax-tree order, which is not stable
        // across builds. Sort by (file path, position) so output is byte-identical for any input tree order.
        var members = type.GetMembers()
            .Select(m => (Member: m, Location: m.Locations.FirstOrDefault()))
            .OrderBy(x => x.Location?.SourceTree?.FilePath ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(x => x.Location?.SourceSpan.Start ?? 0)
            .Select(x => x.Member);
        foreach (var member in members)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (member is not IMethodSymbol { MethodKind: MethodKind.Ordinary, IsPartialDefinition: true, PartialImplementationPart: null } method)
            {
                continue;
            }

            var location = method.Locations.FirstOrDefault();
            var info = new MethodInfo(method, result.Count, location);
            result.Add(info);

            var problem = ValidateMethod(method);
            if (problem is not null)
            {
                diagnostics.Add(Info(MappingDiagnostics.InvalidDeclaration, location, problem));
                continue;
            }

            info.IsInto = method.ReturnsVoid;
            info.Source = method.Parameters[0].Type;
            info.Destination = info.IsInto ? method.Parameters[1].Type : method.ReturnType;
            info.Pair = new TypePair(info.Source, info.Destination);
            info.Valid = true;
        }

        return result;
    }

    private static string? ValidateMethod(IMethodSymbol method)
    {
        var name = method.Name;
        if (!method.IsStatic)
        {
            return $"partial mapping method '{name}' must be static";
        }

        if (method.IsGenericMethod)
        {
            return $"partial mapping method '{name}' must not be generic";
        }

        if (method.ReturnsByRef || method.ReturnsByRefReadonly || method.Parameters.Any(p => p.RefKind != RefKind.None || p.IsParams))
        {
            return $"partial mapping method '{name}' must not use ref, in, out or params";
        }

        if (!method.ReturnsVoid && method.Parameters.Length != 1)
        {
            return $"partial mapping method '{name}' must take exactly one source parameter";
        }

        if (method.ReturnsVoid && method.Parameters.Length != 2)
        {
            return $"partial map-into method '{name}' must take a source and a destination parameter";
        }

        var types = method.Parameters.Select(p => p.Type).ToList();
        if (!method.ReturnsVoid)
        {
            types.Add(method.ReturnType);
        }

        if (types.Any(t => t.TypeKind is TypeKind.TypeParameter or TypeKind.Pointer or TypeKind.FunctionPointer or TypeKind.Dynamic or TypeKind.Error))
        {
            return $"partial mapping method '{name}' uses an unsupported parameter or return type";
        }

        var destination = method.ReturnsVoid ? method.Parameters[1].Type : method.ReturnType;
        if (destination.TypeKind is not (TypeKind.Class or TypeKind.Struct or TypeKind.Interface) || destination.SpecialType != SpecialType.None)
        {
            return $"partial mapping method '{name}' must map to a class or struct type";
        }

        if (method.ReturnsVoid && destination.IsValueType)
        {
            return $"partial map-into method '{name}' requires a reference-type destination";
        }

        return null;
    }

    private static Dictionary<string, GenRule> BuildRules(MethodInfo method, List<GenError> errors)
    {
        var rules = new Dictionary<string, GenRule>(StringComparer.Ordinal);
        var prefix = GenPlanner.Prefix(method.Source, method.Destination);
        var destProps = TypeShapes.GetPublicProperties(method.Destination);
        var sourceReadable = TypeShapes.GetReadableProperties(method.Source);

        foreach (var attribute in method.Symbol.GetAttributes())
        {
            var attributeName = attribute.AttributeClass?.ToDisplayString();
            var isMap = attributeName == MapMemberAttribute;
            var isIgnore = attributeName == IgnoreMemberAttribute;
            if (!isMap && !isIgnore)
            {
                continue;
            }

            var args = attribute.ConstructorArguments;
            var destName = (isMap ? (args.Length > 1 ? args[1].Value : null) : (args.Length > 0 ? args[0].Value : null)) as string;
            var sourceName = isMap && args.Length > 0 ? args[0].Value as string : null;

            var destProp = string.IsNullOrEmpty(destName) ? null : destProps.FirstOrDefault(p => p.Name == destName);
            if (destProp is null)
            {
                errors.Add(new GenError(
                    MappingDiagnostics.UnknownMember,
                    prefix,
                    $"destination member '{destName}' does not exist on '{TypeShapes.Format(method.Destination)}'."));
                continue;
            }

            ShapeProperty? sourceProp = null;
            if (isMap)
            {
                sourceProp = string.IsNullOrEmpty(sourceName) ? null : sourceReadable.FirstOrDefault(p => p.Name == sourceName);
                if (sourceProp is null)
                {
                    errors.Add(new GenError(
                        MappingDiagnostics.UnknownMember,
                        prefix,
                        $"source member '{sourceName}' is not a readable public property of '{TypeShapes.Format(method.Source)}'."));
                    continue;
                }
            }

            if (rules.ContainsKey(destProp.Name))
            {
                errors.Add(new GenError(MappingDiagnostics.UnknownMember, prefix, $"duplicate configuration for destination member '{destProp.Name}'."));
                continue;
            }

            rules[destProp.Name] = new GenRule(isMap ? GenRuleKind.MapFrom : GenRuleKind.Ignore, destProp, sourceProp);
        }

        return rules;
    }

    private static string Emit(
        INamedTypeSymbol type,
        List<MethodInfo> methods,
        Dictionary<TypePair, int> createMaps,
        Dictionary<TypePair, int> intoMaps,
        int maxDepth,
        List<string> bodies,
        IReadOnlyList<string> helpers)
    {
        var sb = new StringBuilder();
        sb.Append("// <auto-generated/>\n");
        sb.Append("#nullable enable annotations\n");
        sb.Append("#nullable disable warnings\n\n");

        var hasNamespace = type.ContainingNamespace is { IsGlobalNamespace: false };
        if (hasNamespace)
        {
            sb.Append("namespace ").Append(type.ContainingNamespace.ToDisplayString()).Append("\n{\n");
        }

        var containing = new List<INamedTypeSymbol>();
        for (var c = type.ContainingType; c is not null; c = c.ContainingType)
        {
            containing.Insert(0, c);
        }

        foreach (var c in containing)
        {
            sb.Append("partial ").Append(TypeKeyword(c)).Append(' ').Append(GenEmitter.Id(c.Name)).Append("\n{\n");
        }

        sb.Append("    [global::System.CodeDom.Compiler.GeneratedCode(\"Aster.Mapping.SourceGenerator\", \"").Append(GeneratorVersion).Append("\")]\n");
        sb.Append("    static partial class ").Append(GenEmitter.Id(type.Name)).Append("\n    {\n");

        var maxDepthLiteral = TypeShapes.Invariant(maxDepth);
        foreach (var method in methods.Where(m => m.Pair.Source is not null))
        {
            AppendPartialImplementation(sb, method, maxDepthLiteral);
        }

        AppendRegister(sb, methods, createMaps, intoMaps);

        foreach (var body in bodies)
        {
            sb.Append('\n').Append(body);
        }

        // Failed create methods still get an internal stub so that other maps referencing them compile.
        foreach (var method in methods.Where(m => !m.Planned && !m.IsInto && m.Pair.Source is not null
            && createMaps.TryGetValue(m.Pair, out var index) && index == m.Index))
        {
            sb.Append('\n').Append("        private static ").Append(GenEmitter.TypeName(method.Destination)).Append(' ').Append(InternalName(method))
                .Append('(').Append(GenEmitter.TypeName(method.Source)).Append(" source, int depth, int maxDepth) => throw ")
                .Append(ConfigurationErrorException()).Append(";\n");
        }

        foreach (var helper in helpers)
        {
            sb.Append('\n').Append(helper);
        }

        sb.Append('\n').Append(GenEmitter.EmitCheckDepthHelper());
        sb.Append("    }\n");

        foreach (var unused in containing)
        {
            sb.Append("}\n");
        }

        if (hasNamespace)
        {
            sb.Append("}\n");
        }

        return sb.ToString();
    }

    private static void AppendPartialImplementation(StringBuilder sb, MethodInfo method, string maxDepth)
    {
        var symbol = method.Symbol;
        sb.Append("        ").Append(Accessibility(symbol.DeclaredAccessibility)).Append("static partial ")
            .Append(symbol.ReturnsVoid ? "void" : GenEmitter.AnnotatedTypeName(symbol.ReturnType)).Append(' ')
            .Append(GenEmitter.Id(symbol.Name)).Append('(');
        for (var i = 0; i < symbol.Parameters.Length; i++)
        {
            if (i > 0)
            {
                sb.Append(", ");
            }

            if (i == 0 && symbol.IsExtensionMethod)
            {
                sb.Append("this ");
            }

            sb.Append(GenEmitter.AnnotatedTypeName(symbol.Parameters[i].Type)).Append(' ').Append(GenEmitter.Id(symbol.Parameters[i].Name));
        }

        sb.Append(")\n        {\n");
        if (!method.Planned)
        {
            sb.Append("            throw ").Append(ConfigurationErrorException()).Append(";\n        }\n\n");
            return;
        }

        foreach (var parameter in symbol.Parameters)
        {
            if (!parameter.Type.IsValueType || TypeShapes.IsNullableValueType(parameter.Type, out _))
            {
                var id = GenEmitter.Id(parameter.Name);
                sb.Append("            if (").Append(id).Append(" is null)\n            {\n")
                    .Append("                throw new global::System.ArgumentNullException(nameof(").Append(id).Append("));\n")
                    .Append("            }\n\n");
            }
        }

        var source = GenEmitter.Id(symbol.Parameters[0].Name);
        if (method.IsInto)
        {
            sb.Append("            ").Append(InternalName(method)).Append('(').Append(source).Append(", ")
                .Append(GenEmitter.Id(symbol.Parameters[1].Name)).Append(", 0, ").Append(maxDepth).Append(");\n");
        }
        else
        {
            sb.Append("            return ").Append(InternalName(method)).Append('(').Append(source).Append(", 0, ").Append(maxDepth).Append(");\n");
        }

        sb.Append("        }\n\n");
    }

    private static void AppendRegister(
        StringBuilder sb,
        List<MethodInfo> methods,
        Dictionary<TypePair, int> createMaps,
        Dictionary<TypePair, int> intoMaps)
    {
        sb.Append("        /// <summary>Registers the generated maps of this class with an ASTER mapping configuration.</summary>\n");
        sb.Append("        /// <param name=\"configuration\">The mapping configuration.</param>\n");
        sb.Append("        public static void RegisterAsterMappings(global::Aster.Mapping.MappingConfiguration configuration)\n        {\n");
        sb.Append("            if (configuration is null)\n            {\n")
            .Append("                throw new global::System.ArgumentNullException(nameof(configuration));\n            }\n");
        foreach (var pair in createMaps)
        {
            var create = methods[pair.Value];
            if (!create.Planned)
            {
                continue;
            }

            var source = GenEmitter.TypeName(create.Source);
            var destination = GenEmitter.TypeName(create.Destination);
            var into = intoMaps.TryGetValue(pair.Key, out var intoIndex) && methods[intoIndex].Planned
                ? "static (source, destination, depth, maxDepth) => " + InternalName(methods[intoIndex]) + "(source, destination, depth, maxDepth)"
                : "null";
            sb.Append("\n            configuration.AddGeneratedMap<").Append(source).Append(", ").Append(destination).Append(">(\n")
                .Append("                static (source, depth, maxDepth) => ").Append(InternalName(create)).Append("(source, depth, maxDepth),\n")
                .Append("                ").Append(into).Append(",\n")
                .Append("                ").Append(TypeShapes.Literal(TypeShapes.Fingerprint(create.Source, create.Destination))).Append(");\n");
        }

        sb.Append("        }\n");
    }

    private static string ConfigurationErrorException() =>
        "new global::System.InvalidOperationException(\"This generated mapping has ASTER2xxx configuration errors; see the build diagnostics.\")";

    private static string InternalName(MethodInfo method) =>
        (method.IsInto ? "__MapInto_" : "__Map_") + TypeShapes.Invariant(method.Index);

    private static string Accessibility(Accessibility accessibility) => accessibility switch
    {
        Microsoft.CodeAnalysis.Accessibility.Public => "public ",
        Microsoft.CodeAnalysis.Accessibility.Internal => "internal ",
        Microsoft.CodeAnalysis.Accessibility.Private => "private ",
        Microsoft.CodeAnalysis.Accessibility.ProtectedOrInternal => "protected internal ",
        Microsoft.CodeAnalysis.Accessibility.ProtectedAndInternal => "private protected ",
        Microsoft.CodeAnalysis.Accessibility.Protected => "protected ",
        _ => string.Empty,
    };

    private static string TypeKeyword(INamedTypeSymbol type) => type switch
    {
        { IsRecord: true, IsValueType: true } => "record struct",
        { IsRecord: true } => "record",
        { TypeKind: TypeKind.Struct } => "struct",
        { TypeKind: TypeKind.Interface } => "interface",
        _ => "class",
    };

    private static string HintName(INamedTypeSymbol type)
    {
        var name = type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat.WithGlobalNamespaceStyle(SymbolDisplayGlobalNamespaceStyle.Omitted));
        var sb = new StringBuilder();
        foreach (var c in name)
        {
            sb.Append(char.IsLetterOrDigit(c) || c == '.' || c == '_' ? c : '_');
        }

        return sb.Append(".AsterMapping.g.cs").ToString();
    }

    private static DiagnosticInfo Info(DiagnosticDescriptor descriptor, Location? location, params string[] args) =>
        new(descriptor.Id, ToLocationInfo(location), new EquatableArray<string>(args));

    private static LocationInfo? ToLocationInfo(Location? location)
    {
        if (location is null || !location.IsInSource)
        {
            return null;
        }

        var span = location.GetLineSpan();
        return new LocationInfo(
            span.Path,
            location.SourceSpan.Start,
            location.SourceSpan.Length,
            span.StartLinePosition.Line,
            span.StartLinePosition.Character,
            span.EndLinePosition.Line,
            span.EndLinePosition.Character);
    }

    private sealed class MethodInfo
    {
        public MethodInfo(IMethodSymbol symbol, int index, Location? location)
        {
            Symbol = symbol;
            Index = index;
            Location = location;
        }

        public IMethodSymbol Symbol { get; }

        public int Index { get; }

        public Location? Location { get; }

        public bool IsInto { get; set; }

        public bool Valid { get; set; }

        public bool Planned { get; set; }

        public ITypeSymbol Source { get; set; } = null!;

        public ITypeSymbol Destination { get; set; } = null!;

        public TypePair Pair { get; set; }
    }
}
