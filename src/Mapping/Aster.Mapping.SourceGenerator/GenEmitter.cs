using System.Collections.Generic;
using System.Linq;
using System.Text;
using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator;

/// <summary>
/// Emits C# for planned maps. Semantics mirror the runtime expression compiler (MappingCompiler) exactly: depth checks,
/// null handling, enum switch on first-declared names, collection copy (enumerated once), exception types and messages.
/// </summary>
internal sealed class GenEmitter
{
    public const string Support = "global::Aster.Mapping.GeneratedMappingSupport";

    private static readonly SymbolDisplayFormat Plain = SymbolDisplayFormat.FullyQualifiedFormat;

    private static readonly SymbolDisplayFormat Annotated = SymbolDisplayFormat.FullyQualifiedFormat.AddMiscellaneousOptions(
        SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier);

    private readonly List<string> _helpers = new();
    private int _helperIndex;
    private readonly Dictionary<string, string> _helperNames = new(StringComparer.Ordinal);

    public IReadOnlyList<string> Helpers => _helpers;

    public static string TypeName(ITypeSymbol type) => type.ToDisplayString(Plain);

    public static string AnnotatedTypeName(ITypeSymbol type) => type.ToDisplayString(Annotated);

    public static string Id(string name) => "@" + name;

    public string EmitCreateMethod(string methodName, GenMapPlan plan)
    {
        var sb = new StringBuilder();
        var source = TypeName(plan.Source);
        var destination = TypeName(plan.Destination);
        sb.Append("        private static ").Append(destination).Append(' ').Append(methodName)
            .Append('(').Append(source).Append(" source, int depth, int maxDepth)\n");
        sb.Append("        {\n");
        AppendDepthCheck(sb, "depth", plan.Source, plan.Destination);

        var args = new List<string>();
        foreach (var arg in plan.CtorArgs)
        {
            if (arg.Value.UseDefault)
            {
                continue;
            }

            var value = "source." + Id(arg.Value.Property!.Name);
            args.Add(Id(arg.Parameter.Name) + ": " + Convert(arg.Conversion!, value, "depth"));
        }

        var bindings = plan.CreateBindings
            .Select(b => Id(b.Destination.Name) + " = " + Convert(b.Conversion, "source." + Id(b.Source.Name), "depth"))
            .ToList();

        if (plan.UseDefaultStruct && bindings.Count == 0)
        {
            sb.Append("            return default(").Append(destination).Append(");\n");
        }
        else
        {
            sb.Append("            return new ").Append(destination).Append('(').Append(string.Join(", ", args)).Append(')');
            if (bindings.Count > 0)
            {
                sb.Append("\n            {\n");
                foreach (var binding in bindings)
                {
                    sb.Append("                ").Append(binding).Append(",\n");
                }

                sb.Append("            }");
            }

            sb.Append(";\n");
        }

        sb.Append("        }\n");
        return sb.ToString();
    }

    public string EmitIntoMethod(string methodName, GenMapPlan plan)
    {
        var sb = new StringBuilder();
        var source = TypeName(plan.Source);
        var destination = TypeName(plan.Destination);
        sb.Append("        private static ").Append(destination).Append(' ').Append(methodName)
            .Append('(').Append(source).Append(" source, ").Append(destination).Append(" destination, int depth, int maxDepth)\n");
        sb.Append("        {\n");
        if (plan.HasCtorOnlyMembers)
        {
            var message = "Cannot map from '" + TypeShapes.Format(plan.Source) + "' into an existing instance of '"
                + TypeShapes.Format(plan.Destination) + "' because the mapping contains constructor-only or init-only members.";
            sb.Append("            throw new global::Aster.Mapping.MappingException(").Append(TypeShapes.Literal(message)).Append(");\n");
        }
        else
        {
            AppendDepthCheck(sb, "depth", plan.Source, plan.Destination);
            foreach (var binding in plan.ExistingBindings)
            {
                sb.Append("            destination.").Append(Id(binding.Destination.Name)).Append(" = ")
                    .Append(Convert(binding.Conversion, "source." + Id(binding.Source.Name), "depth")).Append(";\n");
            }

            sb.Append("            return destination;\n");
        }

        sb.Append("        }\n");
        return sb.ToString();
    }

    public static string EmitCheckDepthHelper() =>
        "        private static void __CheckDepth(int depth, int maxDepth, string sourceName, string destinationName)\n"
        + "        {\n"
        + "            if (depth > maxDepth)\n"
        + "            {\n"
        + "                throw new global::Aster.Mapping.MappingException(\"Maximum mapping depth (\" + maxDepth.ToString(global::System.Globalization.CultureInfo.CurrentCulture) + \") exceeded while mapping from '\" + sourceName + \"' to '\" + destinationName + \"'.\");\n"
        + "            }\n"
        + "\n"
        + "            if (!global::System.Runtime.CompilerServices.RuntimeHelpers.TryEnsureSufficientExecutionStack())\n"
        + "            {\n"
        + "                throw new global::Aster.Mapping.MappingException(\"Insufficient execution stack while mapping from '\" + sourceName + \"' to '\" + destinationName + \"'.\");\n"
        + "            }\n"
        + "        }\n";

    private static void AppendDepthCheck(StringBuilder sb, string depth, ITypeSymbol source, ITypeSymbol destination)
    {
        sb.Append("            if (").Append(depth).Append(" > 0)\n");
        sb.Append("            {\n");
        sb.Append("                __CheckDepth(").Append(depth).Append(", maxDepth, ")
            .Append(TypeShapes.Literal(TypeShapes.Format(source))).Append(", ")
            .Append(TypeShapes.Literal(TypeShapes.Format(destination))).Append(");\n");
        sb.Append("            }\n\n");
    }

    /// <summary>Returns an expression converting <paramref name="value"/> (the value expression is evaluated a single time).</summary>
    private string Convert(GenConversion conversion, string value, string depth)
    {
        switch (conversion.Kind)
        {
            case GenConversionKind.Identity:
                return value;
            case GenConversionKind.Numeric:
                return "(" + TypeName(conversion.Destination) + ")(" + value + ")";
            case GenConversionKind.NullableWrap:
                return "(" + TypeName(conversion.Destination) + ")(" + Convert(conversion.Inner!, value, depth) + ")";
            case GenConversionKind.NestedMap when conversion.Source.IsValueType && !TypeShapes.IsNullableValueType(conversion.Source, out _):
                return "__Map_" + TypeShapes.Invariant(conversion.NestedMethodIndex) + "(" + value + ", " + depth + " + 1, maxDepth)";
            default:
                return AddHelper(conversion) + "(" + value + ", " + depth + ", maxDepth)";
        }
    }

    private string AddHelper(GenConversion conversion)
    {
        const string name = "__CONV_NAME__";
        var sb = new StringBuilder();
        var sourceType = TypeName(conversion.Source);
        var destinationType = TypeName(conversion.Destination);
        sb.Append("        private static ").Append(destinationType).Append(' ').Append(name)
            .Append('(').Append(sourceType).Append(" value, int depth, int maxDepth)\n");
        sb.Append("        {\n");

        switch (conversion.Kind)
        {
            case GenConversionKind.NestedMap:
            {
                sb.Append("            if (value is null)\n            {\n");
                if (conversion.Destination.IsValueType && !TypeShapes.IsNullableValueType(conversion.Destination, out _))
                {
                    AppendNullToNonNullable(sb, conversion.Source, conversion.Destination);
                }
                else
                {
                    sb.Append("                return default!;\n");
                }

                sb.Append("            }\n\n");
                sb.Append("            return __Map_").Append(TypeShapes.Invariant(conversion.NestedMethodIndex)).Append("(value, depth + 1, maxDepth);\n");
                break;
            }

            case GenConversionKind.NullableUnwrap:
                sb.Append("            if (!value.HasValue)\n            {\n");
                AppendNullToNonNullable(sb, conversion.Source, conversion.Destination);
                sb.Append("            }\n\n");
                sb.Append("            return ").Append(Convert(conversion.Inner!, "value.GetValueOrDefault()", "depth")).Append(";\n");
                break;

            case GenConversionKind.NullableToNullable:
                sb.Append("            if (!value.HasValue)\n            {\n                return null;\n            }\n\n");
                sb.Append("            return ").Append(Convert(conversion.Inner!, "value.GetValueOrDefault()", "depth")).Append(";\n");
                break;

            case GenConversionKind.NullableToRef:
                sb.Append("            if (!value.HasValue)\n            {\n                return default!;\n            }\n\n");
                sb.Append("            return ").Append(Convert(conversion.Inner!, "value.GetValueOrDefault()", "depth")).Append(";\n");
                break;

            case GenConversionKind.RefToNullable:
                sb.Append("            if (value is null)\n            {\n                return null;\n            }\n\n");
                sb.Append("            return ").Append(Convert(conversion.Inner!, "value", "depth")).Append(";\n");
                break;

            case GenConversionKind.EnumToString:
            {
                sb.Append("            switch (value)\n            {\n");
                foreach (var field in FirstDeclaredPerValue(conversion.Source))
                {
                    sb.Append("                case ").Append(sourceType).Append('.').Append(Id(field.Name)).Append(": return ")
                        .Append(TypeShapes.Literal(field.Name)).Append(";\n");
                }

                sb.Append("                default: throw ").Append(Support).Append(".UndefinedEnumValue(")
                    .Append(TypeShapes.Literal(TypeShapes.Format(conversion.Source))).Append(");\n");
                sb.Append("            }\n");
                break;
            }

            case GenConversionKind.EnumToEnum:
            {
                sb.Append("            switch (value)\n            {\n");
                foreach (var field in FirstDeclaredPerValue(conversion.Source))
                {
                    sb.Append("                case ").Append(sourceType).Append('.').Append(Id(field.Name)).Append(": return ")
                        .Append(destinationType).Append('.').Append(Id(field.Name)).Append(";\n");
                }

                sb.Append("                default: throw ").Append(Support).Append(".UndefinedEnumValue(")
                    .Append(TypeShapes.Literal(TypeShapes.Format(conversion.Source))).Append(");\n");
                sb.Append("            }\n");
                break;
            }

            case GenConversionKind.StringToEnum:
            {
                sb.Append("            switch (value)\n            {\n");
                foreach (var field in TypeShapes.GetEnumFields(conversion.Destination))
                {
                    sb.Append("                case ").Append(TypeShapes.Literal(field.Name)).Append(": return ")
                        .Append(destinationType).Append('.').Append(Id(field.Name)).Append(";\n");
                }

                sb.Append("                default: throw ").Append(Support).Append(".InvalidEnumName(")
                    .Append(TypeShapes.Literal(TypeShapes.Format(conversion.Destination))).Append(");\n");
                sb.Append("            }\n");
                break;
            }

            case GenConversionKind.Collection:
                AppendCollectionBody(sb, conversion);
                break;

            default:
                sb.Append("            return ").Append(Convert(conversion, "value", "depth")).Append(";\n");
                break;
        }

        sb.Append("        }\n");
        // Identical helpers (same conversion reached through several paths) are emitted once.
        var body = sb.ToString();
        if (_helperNames.TryGetValue(body, out var existing))
        {
            return existing;
        }

        var helperName = "__Conv_" + TypeShapes.Invariant(_helperIndex++);
        _helperNames[body] = helperName;
        _helpers.Add(body.Replace(name, helperName));
        return helperName;
    }

    private void AppendCollectionBody(StringBuilder sb, GenConversion conversion)
    {
        var sourceElement = TypeName(conversion.SourceElement!);
        var destElement = TypeName(conversion.DestinationElement!);
        var element = conversion.Inner!;
        var increment = element.Kind == GenConversionKind.Collection;

        if (!conversion.Source.IsValueType)
        {
            sb.Append("            if (value is null)\n            {\n                return null!;\n            }\n\n");
        }

        sb.Append("            var nextDepth = ").Append(increment ? "depth + 1" : "depth").Append(";\n");
        sb.Append("            if (nextDepth > 0)\n            {\n");
        sb.Append("                __CheckDepth(nextDepth, maxDepth, ")
            .Append(TypeShapes.Literal(TypeShapes.Format(conversion.Source))).Append(", ")
            .Append(TypeShapes.Literal(TypeShapes.Format(conversion.Destination))).Append(");\n");
        sb.Append("            }\n\n");
        sb.Append("            var items = (global::System.Collections.Generic.IEnumerable<").Append(sourceElement).Append(">)value;\n");

        if (conversion.CollectionToArray)
        {
            sb.Append("            if (items is ").Append(sourceElement).Append("[] array)\n            {\n");
            sb.Append("                var result = new ").Append(ArrayOf(conversion.DestinationElement!, "array.Length")).Append(";\n");
            sb.Append("                for (var i = 0; i < array.Length; i++)\n                {\n");
            sb.Append("                    result[i] = ").Append(Convert(element, "array[i]", "nextDepth")).Append(";\n");
            sb.Append("                }\n\n                return result;\n            }\n\n");
            sb.Append("            if (items is global::System.Collections.Generic.List<").Append(sourceElement).Append("> list)\n            {\n");
            sb.Append("                var result = new ").Append(ArrayOf(conversion.DestinationElement!, "list.Count")).Append(";\n");
            sb.Append("                for (var i = 0; i < list.Count; i++)\n                {\n");
            sb.Append("                    result[i] = ").Append(Convert(element, "list[i]", "nextDepth")).Append(";\n");
            sb.Append("                }\n\n                return result;\n            }\n\n");
            sb.Append("            var buffer = new global::System.Collections.Generic.List<").Append(destElement).Append(">();\n");
            sb.Append("            foreach (var item in items)\n            {\n");
            sb.Append("                buffer.Add(").Append(Convert(element, "item", "nextDepth")).Append(");\n");
            sb.Append("            }\n\n            return buffer.ToArray();\n");
        }
        else
        {
            var listType = "global::System.Collections.Generic.List<" + destElement + ">";
            sb.Append("            if (items is ").Append(sourceElement).Append("[] array)\n            {\n");
            sb.Append("                var fromArray = new ").Append(listType).Append("(array.Length);\n");
            sb.Append("                for (var i = 0; i < array.Length; i++)\n                {\n");
            sb.Append("                    fromArray.Add(").Append(Convert(element, "array[i]", "nextDepth")).Append(");\n");
            sb.Append("                }\n\n                return fromArray;\n            }\n\n");
            sb.Append("            if (items is global::System.Collections.Generic.List<").Append(sourceElement).Append("> list)\n            {\n");
            sb.Append("                var fromList = new ").Append(listType).Append("(list.Count);\n");
            sb.Append("                for (var i = 0; i < list.Count; i++)\n                {\n");
            sb.Append("                    fromList.Add(").Append(Convert(element, "list[i]", "nextDepth")).Append(");\n");
            sb.Append("                }\n\n                return fromList;\n            }\n\n");
            sb.Append("            var buffer = new ").Append(listType).Append("();\n");
            sb.Append("            foreach (var item in items)\n            {\n");
            sb.Append("                buffer.Add(").Append(Convert(element, "item", "nextDepth")).Append(");\n");
            sb.Append("            }\n\n            return buffer;\n");
        }
    }

    /// <summary><c>new T[n]</c>, also correct when T itself is an array type (<c>new int[n][]</c>).</summary>
    private static string ArrayOf(ITypeSymbol elementType, string length)
    {
        var ranks = new StringBuilder();
        var innermost = elementType;
        while (innermost is IArrayTypeSymbol array)
        {
            ranks.Append('[').Append(',', array.Rank - 1).Append(']');
            innermost = array.ElementType;
        }

        return TypeName(innermost) + "[" + length + "]" + ranks.ToString();
    }

    private static void AppendNullToNonNullable(StringBuilder sb, ITypeSymbol source, ITypeSymbol destination)
    {
        sb.Append("                throw ").Append(Support).Append(".NullToNonNullable(")
            .Append(TypeShapes.Literal(TypeShapes.Format(source))).Append(", ")
            .Append(TypeShapes.Literal(TypeShapes.Format(destination))).Append(", \"\");\n");
    }

    /// <summary>First declared enum field per distinct value (tech-design-p6-p9 §R1.8: first declared name wins).</summary>
    private static List<IFieldSymbol> FirstDeclaredPerValue(ITypeSymbol enumType)
    {
        var seen = new HashSet<object>();
        var result = new List<IFieldSymbol>();
        foreach (var field in TypeShapes.GetEnumFields(enumType))
        {
            if (field.ConstantValue is { } value && seen.Add(value))
            {
                result.Add(field);
            }
        }

        return result;
    }
}
