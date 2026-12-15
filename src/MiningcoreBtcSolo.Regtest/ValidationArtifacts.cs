using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using MiningcoreBtcSolo.Rpc;

namespace MiningcoreBtcSolo.Regtest;

internal static class ValidationArtifacts
{
    private static readonly string ProductionPath = typeof(BitcoinRpcClient).Assembly.Location;

    public static void WriteRunHeader()
    {
        Console.WriteLine($"validation runtime={RuntimeInformation.FrameworkDescription} arch={RuntimeInformation.ProcessArchitecture}");
        WriteAssembly("production-library", ProductionPath);
        WriteAssembly("harness", typeof(ValidationArtifacts).Assembly.Location);
    }

    public static void VerifyGateway(string executable)
    {
        var gatewayDll = Path.ChangeExtension(executable, ".dll");
        var hash = Hash(gatewayDll);
        if (hash != Hash(ProductionPath))
            throw new InvalidOperationException(
                "gateway DLL differs from the production library under test; publish and build the same sources");
        Console.WriteLine($"validation gateway={Path.GetFullPath(executable)} dll_sha256={hash}");
    }

    private static void WriteAssembly(string role, string path)
    {
        using var stream = File.OpenRead(path);
        using var pe = new PEReader(stream);
        var metadata = pe.GetMetadataReader();
        var nativeAsync = metadata.MethodDefinitions.Count(handle =>
            (metadata.GetMethodDefinition(handle).ImplAttributes & MethodImplAttributes.Async) != 0);
        Console.WriteLine($"validation {role}={path} sha256={Hash(path)} runtime_async_methods={nativeAsync}");
    }

    private static string Hash(string path)
    {
        using var stream = File.OpenRead(path);
        return Convert.ToHexStringLower(SHA256.HashData(stream));
    }
}
