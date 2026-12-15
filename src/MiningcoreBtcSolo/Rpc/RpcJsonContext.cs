using System.Text.Json;
using System.Text.Json.Serialization;

namespace MiningcoreBtcSolo.Rpc;

[JsonSourceGenerationOptions(
    PropertyNameCaseInsensitive = true,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    GenerationMode = JsonSourceGenerationMode.Metadata)]
[JsonSerializable(typeof(RpcEnvelope<GbtResponse>))]
[JsonSerializable(typeof(RpcEnvelope<JsonElement>))]
[JsonSerializable(typeof(RpcEnvelope<string>))]
[JsonSerializable(typeof(RpcEnvelope<double>))]
internal partial class RpcJsonContext : JsonSerializerContext;
