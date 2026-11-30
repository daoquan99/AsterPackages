using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using Aster.Mediator.SourceGenerator.Model;

namespace Aster.Mediator.SourceGenerator;

/// <summary>
/// Turns the collected handler models into the final <see cref="GenerationModel"/>: diagnostics plus, when the whole
/// assembly can use compile-time registration, the module source (tech-design-p6-p9 §5.3, §R1.8).
/// </summary>
internal static class ModuleBuilder
{
    internal const string HintName = "AsterMediator.g.cs";
    internal const string ModuleNamePrefix = "AsterMediatorModule_";

    public static GenerationModel Build(ImmutableArray<HandlerModel> handlers, CompilationModel compilation, string generatorVersion)
    {
        var diagnostics = new List<DiagnosticInfo>();

        if (!compilation.HasMediator || !compilation.HasGeneratedContracts)
        {
            diagnostics.Add(new DiagnosticInfo(MediatorDiagnostics.MediatorNotReferenced.Id, EquatableArray<string>.Empty, null));
            return new GenerationModel(null, null, EquatableArray<DiagnosticInfo>.From(diagnostics));
        }

        // Deterministic declaration order; partial classes with several base lists collapse to the first declaration.
        var ordered = handlers
            .OrderBy(static h => h.Location?.FilePath ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(static h => h.Location?.Start ?? 0)
            .ToList();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var unique = new List<HandlerModel>(ordered.Count);
        foreach (var handler in ordered)
        {
            if (seen.Add(handler.HandlerKey))
            {
                unique.Add(handler);
            }
        }

        var registrable = new List<HandlerModel>();
        var anyInaccessible = false;
        foreach (var handler in unique)
        {
            switch (handler.Kind)
            {
                case HandlerKind.OpenGeneric:
                    diagnostics.Add(Diagnostic(MediatorDiagnostics.OpenGenericHandler.Id, handler.Location, handler.HandlerDisplay));
                    break;
                case HandlerKind.Inaccessible:
                    anyInaccessible = true;
                    diagnostics.Add(Diagnostic(MediatorDiagnostics.InaccessibleHandler.Id, handler.Location, handler.HandlerDisplay));
                    break;
                default:
                    registrable.Add(handler);
                    break;
            }
        }

        // Duplicate (TRequest, TResponse) claimed by two DIFFERENT handler types inside the assembly: compile-time error,
        // same rule as the runtime scan.
        // Inaccessible handlers still take part because the reflection fallback would register them too.
        var owners = new Dictionary<string, HandlerModel>(StringComparer.Ordinal);
        var anyDuplicate = false;
        foreach (var handler in unique)
        {
            if (handler.Kind == HandlerKind.OpenGeneric)
            {
                continue;
            }

            foreach (var request in handler.Requests)
            {
                var key = request.RequestKey + "|" + request.ResponseKey;
                if (owners.TryGetValue(key, out var first))
                {
                    if (first.HandlerKey == handler.HandlerKey)
                    {
                        // Same handler type re-implementing the same runtime interface: not a duplicate.
                        continue;
                    }

                    anyDuplicate = true;
                    diagnostics.Add(Diagnostic(
                        MediatorDiagnostics.DuplicateRequestHandler.Id,
                        handler.Location,
                        request.RequestDisplay,
                        request.ResponseDisplay,
                        first.HandlerDisplay,
                        handler.HandlerDisplay));
                }
                else
                {
                    owners.Add(key, handler);
                }
            }
        }

        if (anyInaccessible || anyDuplicate || registrable.Count == 0)
        {
            return new GenerationModel(null, null, EquatableArray<DiagnosticInfo>.From(diagnostics));
        }

        var source = Emit(ModuleName(compilation.AssemblyName), generatorVersion, registrable);
        return new GenerationModel(HintName, source, EquatableArray<DiagnosticInfo>.From(diagnostics));
    }

    /// <summary><c>AsterMediatorModule_</c> + first 16 hex chars of SHA-256(UTF-8 assembly name); never <c>GetHashCode</c>.</summary>
    public static string ModuleName(string assemblyName)
    {
        using var sha = SHA256.Create();
        var hash = sha.ComputeHash(Encoding.UTF8.GetBytes(assemblyName));
        var builder = new StringBuilder(ModuleNamePrefix, ModuleNamePrefix.Length + 16);
        for (var i = 0; i < 8; i++)
        {
            builder.Append(hash[i].ToString("x2", System.Globalization.CultureInfo.InvariantCulture));
        }

        return builder.ToString();
    }

    private static DiagnosticInfo Diagnostic(string id, LocationInfo? location, params string[] arguments) =>
        new(id, new EquatableArray<string>(arguments), location);

    private static string Emit(string moduleName, string generatorVersion, List<HandlerModel> handlers)
    {
        var sb = new StringBuilder();
        sb.Append("// <auto-generated/>\n");
        sb.Append("#nullable enable\n");
        sb.Append('\n');
        sb.Append("[assembly: global::Aster.Mediator.AsterGeneratedMediatorModuleAttribute(typeof(global::Aster.Mediator.Generated.")
            .Append(moduleName).Append("))]\n");
        sb.Append('\n');
        sb.Append("namespace Aster.Mediator.Generated\n");
        sb.Append("{\n");
        sb.Append("    [global::System.CodeDom.Compiler.GeneratedCode(\"Aster.Mediator.SourceGenerator\", \"")
            .Append(generatorVersion).Append("\")]\n");
        sb.Append("    internal sealed class ").Append(moduleName).Append(" : global::Aster.Mediator.IAsterGeneratedMediatorModule\n");
        sb.Append("    {\n");
        sb.Append("        public int ContractVersion => 1;\n");
        sb.Append('\n');
        sb.Append("        public void Register(global::Aster.Mediator.AsterGeneratedMediatorRegistrar registrar)\n");
        sb.Append("        {\n");
        foreach (var handler in handlers)
        {
            foreach (var request in handler.Requests)
            {
                sb.Append("            registrar.AddRequestHandler<")
                    .Append(request.RequestType).Append(", ")
                    .Append(request.ResponseType).Append(", ")
                    .Append(handler.HandlerType).Append(">();\n");
            }

            foreach (var notification in handler.Notifications)
            {
                sb.Append("            registrar.AddNotificationHandler<")
                    .Append(notification).Append(", ")
                    .Append(handler.HandlerType).Append(">();\n");
            }
        }

        sb.Append("        }\n");
        sb.Append("    }\n");
        sb.Append("}\n");
        return sb.ToString();
    }
}
