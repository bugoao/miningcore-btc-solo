using System.Buffers;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using MiningcoreBtcSolo.Share;
using MiningcoreBtcSolo.Util;

namespace MiningcoreBtcSolo.Rpc;

public sealed class BitcoinRpcClient : IDisposable
{
    private readonly HttpClient _client;
    private readonly TimeSpan _requestTimeout;
    private readonly TimeSpan _longpollTimeout;
    private readonly TimeSpan _submitTimeout;
    private readonly string _url;
    private readonly AuthenticationHeaderValue? _auth;
    private readonly string? _cookieFile;
    private static long _id;

    /// <param name="requestTimeoutSecs">
    /// Timeout for ordinary RPC (incl. full GBT). Large mempools need more than 15s.
    /// </param>
    /// <param name="longpollTimeoutSecs">
    /// Timeout for longpoll GBT (bitcoind holds the request open ~1 min).
    /// </param>
    /// <param name="submitTimeoutSecs">Optional per-attempt submitblock limit. Defaults to the ordinary RPC limit.</param>
    public BitcoinRpcClient(
        string url,
        string user,
        string pass,
        int requestTimeoutSecs = 60,
        int longpollTimeoutSecs = 130,
        int? submitTimeoutSecs = null)
        : this(url, requestTimeoutSecs, longpollTimeoutSecs, submitTimeoutSecs)
    {
        _auth = new AuthenticationHeaderValue(
            "Basic",
            Convert.ToBase64String(Encoding.ASCII.GetBytes($"{user}:{pass}")));
    }

    public BitcoinRpcClient(string url, string cookieFile, int requestTimeoutSecs = 60,
        int longpollTimeoutSecs = 130, int? submitTimeoutSecs = null)
        : this(url, requestTimeoutSecs, longpollTimeoutSecs, submitTimeoutSecs)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cookieFile);
        _cookieFile = Path.GetFullPath(cookieFile);
    }

    private BitcoinRpcClient(string url, int requestTimeoutSecs, int longpollTimeoutSecs, int? submitTimeoutSecs)
    {
        _url = url.TrimEnd('/');
        _requestTimeout = TimeSpan.FromSeconds(Math.Clamp(requestTimeoutSecs, 15, 300));
        _longpollTimeout = TimeSpan.FromSeconds(Math.Clamp(longpollTimeoutSecs, 60, 300));
        _submitTimeout = submitTimeoutSecs is int seconds
            ? TimeSpan.FromSeconds(Math.Clamp(seconds, 1, 300)) : _requestTimeout;

        // Shared handler: recycle connections so half-closed keep-alives from bitcoind
        // (common under concurrent GBT / longpoll) do not surface as send failures.
        var handler = new SocketsHttpHandler
        {
            PooledConnectionLifetime = TimeSpan.FromMinutes(2),
            PooledConnectionIdleTimeout = TimeSpan.FromSeconds(30),
            MaxConnectionsPerServer = 8,
            AutomaticDecompression = DecompressionMethods.None,
            ConnectTimeout = TimeSpan.FromSeconds(10)
        };

        // ResponseHeadersRead ends HttpClient's own timeout at the headers.
        // SendAsync owns one deadline through the last byte of each response.
        _client = new HttpClient(handler) { Timeout = Timeout.InfiniteTimeSpan };
    }

    public Task<T> CallAsync<T>(string method, object? parameters = null, CancellationToken ct = default)
        => CallWithRetryAsync<T>(method, parameters, maxAttempts: 3, ct);

    public Task<T> CallLongpollAsync<T>(string method, object? parameters = null, CancellationToken ct = default)
        => CallInternalAsync<T>(_longpollTimeout, method, parameters, ct);

    public Task<string?> SubmitBlockAsync(string blockHex, CancellationToken ct = default) =>
        SubmitBlockCoreAsync(
            SubmitBlockRpcContent.Create(Interlocked.Increment(ref _id), blockHex), ct);

    public Task<string?> SubmitBlockAsync(BlockCandidate block, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(block);
        return SubmitBlockCoreAsync(
            SubmitBlockRpcContent.Create(Interlocked.Increment(ref _id), block.Bytes), ct);
    }

    private Task<string?> SubmitBlockCoreAsync(SubmitBlockRpcContent content, CancellationToken ct) =>
        SendAsync(_submitTimeout, "submitblock", content,
            (resp, _, token) => ReadSubmitResultAsync(resp, content.RequestId, token), ct);

    private static async Task<string?> ReadSubmitResultAsync(HttpResponseMessage resp, string requestId, CancellationToken ct)
    {
        resp.EnsureSuccessStatusCode();
        await using var stream = await resp.Content.ReadAsStreamAsync(ct);
        using var doc = await JsonDocument.ParseAsync(stream, new JsonDocumentOptions { AllowDuplicateProperties = false }, ct);
        if (doc.RootElement.ValueKind != JsonValueKind.Object ||
            !doc.RootElement.TryGetProperty("id", out var id) ||
            id.ValueKind != JsonValueKind.String || !id.ValueEquals(requestId))
            throw new InvalidOperationException("RPC submitblock response missing or mismatched request ID");
        if (doc.RootElement.TryGetProperty("error", out var err) && err.ValueKind != JsonValueKind.Null)
        {
            var msg = err.TryGetProperty("message", out var m) ? m.GetString() : err.ToString();
            throw new InvalidOperationException($"RPC submitblock error: {msg}");
        }

        if (!doc.RootElement.TryGetProperty("result", out var result))
            throw new InvalidOperationException("RPC submitblock response missing required 'result' property");
        if (result.ValueKind == JsonValueKind.Null)
            return null;
        if (result.ValueKind != JsonValueKind.String)
            throw new InvalidOperationException(
                $"RPC submitblock returned unexpected result type: {result.ValueKind}");
        var reason = result.GetString();
        if (string.IsNullOrWhiteSpace(reason))
            throw new InvalidOperationException("RPC submitblock returned a blank result");
        return reason;
    }

    private async Task<T> CallWithRetryAsync<T>(
        string method,
        object? parameters,
        int maxAttempts,
        CancellationToken ct)
    {
        Exception? last = null;
        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            try
            {
                return await CallInternalAsync<T>(_requestTimeout, method, parameters, ct);
            }
            catch (Exception ex) when (attempt < maxAttempts && IsTransient(ex) && !ct.IsCancellationRequested)
            {
                last = ex;
                var delayMs = 200 * attempt * attempt;
                SoloLog.Warn("RPC transient failure",
                    ("method", method),
                    ("attempt", $"{attempt}/{maxAttempts}"),
                    ("error", FormatException(ex)),
                    ("retry_ms", delayMs));
                await Task.Delay(delayMs, ct);
            }
        }

        throw last ?? new InvalidOperationException($"RPC {method} failed with no exception detail");
    }

    private Task<T> CallInternalAsync<T>(TimeSpan timeout, string method, object? parameters, CancellationToken ct)
    {
        var payload = BuildPayload(method, parameters);
        var content = new StringContent(payload, Encoding.UTF8, "application/json");
        return SendAsync(timeout, method, content, ReadResultAsync<T>, ct);
    }

    private static async Task<T> ReadResultAsync<T>(HttpResponseMessage resp, string method, CancellationToken ct)
    {
        // Stream deserialize: avoids holding a full GBT JSON string + object graph peak (B1).
        // bitcoind often returns HTTP 500 with a JSON-RPC error body — still parse first.
        await using var stream = await resp.Content.ReadAsStreamAsync(ct);
        RpcEnvelope<T>? envelope = null;
        Exception? parseEx = null;
        try
        {
            envelope = await JsonSerializer.DeserializeAsync<RpcEnvelope<T>>(stream, SerializerOptions, ct);
        }
        catch (JsonException ex)
        {
            parseEx = ex;
        }

        if (envelope?.Error != null)
            throw new InvalidOperationException($"RPC {method} error: {envelope.Error.Message} ({envelope.Error.Code})");

        if (!resp.IsSuccessStatusCode)
            throw new InvalidOperationException(
                $"RPC {method} HTTP {(int)resp.StatusCode}: {resp.ReasonPhrase ?? "error"}" +
                (parseEx != null ? $" (parse: {parseEx.Message})" : ""));

        if (envelope is null)
            throw new InvalidOperationException(
                $"Empty/invalid RPC response for {method}" +
                (parseEx != null ? $": {parseEx.Message}" : ""));
        if (envelope.Result is null && typeof(T) != typeof(JsonElement))
            throw new InvalidOperationException($"RPC {method} returned null result");
        return envelope.Result!;
    }

    private async Task<T> SendAsync<T>(
        TimeSpan timeout,
        string method,
        HttpContent content,
        Func<HttpResponseMessage, string, CancellationToken, Task<T>> readResult,
        CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, _url) { Content = content };
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(timeout);
        var token = deadline.Token;
        try
        {
            req.Headers.Authorization = _auth ?? await ReadCookieAsync(_cookieFile!, token);
            using var resp = await _client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, token);
            var result = await readResult(resp, method, token);
            token.ThrowIfCancellationRequested();
            return result;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw new OperationCanceledException(ct);
        }
        catch (OperationCanceledException ex) when (deadline.IsCancellationRequested || ex.InnerException is TimeoutException)
        {
            throw new TimeoutException(
                $"RPC {method} timed out (request limit {timeout.TotalSeconds:0}s)",
                ex);
        }
        catch (HttpRequestException ex)
        {
            throw new HttpRequestException(
                $"RPC {method} transport error: {FormatException(ex)}",
                ex,
                ex.StatusCode);
        }
    }

    private static async Task<AuthenticationHeaderValue> ReadCookieAsync(string path, CancellationToken ct)
    {
        // Core replaces the cookie on restart. Read from one handle per attempt
        // and allow replacement while requests using the previous file finish.
        await using var file = new FileStream(path, FileMode.Open, FileAccess.Read,
            FileShare.ReadWrite | FileShare.Delete, bufferSize: 1, useAsync: true);
        var size = file.Length;
        if (size is < 1 or > 1024)
            throw new InvalidDataException("Invalid Bitcoin Core RPC cookie length");
        var bytes = new byte[(int)size];
        await file.ReadExactlyAsync(bytes, ct);
        var cookie = bytes.AsSpan();
        if (cookie.EndsWith("\r\n"u8)) cookie = cookie[..^2];
        else if (cookie.EndsWith("\n"u8)) cookie = cookie[..^1];
        if (!cookie.StartsWith("__cookie__:"u8) || cookie.Length == "__cookie__:"u8.Length ||
            cookie.ContainsAnyExceptInRange((byte)'!', (byte)'~'))
            throw new InvalidDataException("Invalid Bitcoin Core RPC cookie format");
        return new AuthenticationHeaderValue("Basic", Convert.ToBase64String(cookie));
    }

    private static bool IsTransient(Exception ex)
    {
        for (var e = ex; e != null; e = e.InnerException!)
        {
            if (e is TimeoutException or IOException or SocketException or HttpRequestException)
                return true;
            if (e is TaskCanceledException)
                return true;
        }
        return false;
    }

    private static string FormatException(Exception ex)
    {
        var parts = new List<string>();
        for (var e = ex; e != null; e = e.InnerException!)
        {
            var msg = e.Message?.Trim();
            if (string.IsNullOrEmpty(msg))
                continue;
            if (parts.Count == 0 || !parts[^1].Contains(msg, StringComparison.Ordinal))
                parts.Add($"{e.GetType().Name}: {msg}");
        }
        return parts.Count == 0 ? ex.GetType().Name : string.Join(" | ", parts);
    }

    private static string BuildPayload(string method, object? parameters)
    {
        var id = Interlocked.Increment(ref _id);
        var obj = new Dictionary<string, object?>
        {
            ["jsonrpc"] = "1.0",
            ["id"] = id.ToString(),
            ["method"] = method,
            ["params"] = parameters ?? Array.Empty<object>()
        };
        return JsonSerializer.Serialize(obj, SerializerOptions);
    }

    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        // Known production response shapes use generated metadata. Keep the public
        // generic client compatible with additional result/request types.
        TypeInfoResolver = JsonTypeInfoResolver.Combine(
            RpcJsonContext.Default, new DefaultJsonTypeInfoResolver())
    };

    public void Dispose() => _client.Dispose();

}

internal sealed class RpcEnvelope<T>
{
    public T? Result { get; set; }
    public RpcError? Error { get; set; }
}

internal sealed class RpcError
{
    public int Code { get; set; }
    public string Message { get; set; } = "";
}

internal sealed class SubmitBlockRpcContent : HttpContent
{
    private const int StreamChunkSize = 128 * 1024;
    private static readonly byte[] Suffix = "\"]}"u8.ToArray();
    private readonly byte[] _prefix;
    private readonly string? _blockHex;
    private readonly ReadOnlyMemory<byte> _blockBytes;
    private readonly int _encodedLength;
    public string RequestId { get; }

    private SubmitBlockRpcContent(
        long id,
        string? blockHex,
        ReadOnlyMemory<byte> blockBytes,
        int encodedLength)
    {
        RequestId = id.ToString(System.Globalization.CultureInfo.InvariantCulture);
        _prefix = Encoding.UTF8.GetBytes(
            $"{{\"jsonrpc\":\"1.0\",\"id\":\"{RequestId}\",\"method\":\"submitblock\",\"params\":[\"");
        _blockHex = blockHex;
        _blockBytes = blockBytes;
        _encodedLength = encodedLength;
        Headers.ContentType = new MediaTypeHeaderValue("application/json")
        {
            CharSet = "utf-8"
        };
    }

    public static SubmitBlockRpcContent Create(long id, string blockHex)
    {
        if (string.IsNullOrEmpty(blockHex))
            throw new ArgumentException("block hex is required", nameof(blockHex));
        if ((blockHex.Length & 1) != 0)
            throw new ArgumentException("block hex must have even length", nameof(blockHex));
        foreach (var c in blockHex)
        {
            if (!((uint)(c - '0') <= 9 ||
                  (uint)(c - 'a') <= 5 ||
                  (uint)(c - 'A') <= 5))
                throw new ArgumentException("block hex contains a non-hex character", nameof(blockHex));
        }

        return new SubmitBlockRpcContent(id, blockHex, default, blockHex.Length);
    }

    public static SubmitBlockRpcContent Create(long id, ReadOnlyMemory<byte> blockBytes)
    {
        if (blockBytes.Length < 81)
            throw new ArgumentException("serialized block is too short", nameof(blockBytes));

        return new SubmitBlockRpcContent(
            id, null, blockBytes, checked(blockBytes.Length * 2));
    }

    protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
        SerializeToStreamAsync(stream, context, CancellationToken.None);

    protected override async Task SerializeToStreamAsync(
        Stream stream,
        TransportContext? context,
        CancellationToken cancellationToken)
    {
        await stream.WriteAsync(_prefix, cancellationToken).ConfigureAwait(false);
        var chunk = ArrayPool<byte>.Shared.Rent(Math.Min(StreamChunkSize, _encodedLength));
        try
        {
            if (_blockHex != null)
            {
                for (var offset = 0; offset < _blockHex.Length; offset += chunk.Length)
                {
                    var count = Math.Min(chunk.Length, _blockHex.Length - offset);
                    CopyAscii(_blockHex.AsSpan(offset, count), chunk);
                    await stream.WriteAsync(chunk.AsMemory(0, count), cancellationToken).ConfigureAwait(false);
                }
            }
            else
            {
                var inputChunkSize = Math.Max(1, chunk.Length / 2);
                for (var offset = 0; offset < _blockBytes.Length; offset += inputChunkSize)
                {
                    var count = Math.Min(inputChunkSize, _blockBytes.Length - offset);
                    EncodeHex(_blockBytes.Span.Slice(offset, count), chunk);
                    await stream.WriteAsync(
                        chunk.AsMemory(0, count * 2), cancellationToken).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(chunk);
        }
        await stream.WriteAsync(Suffix, cancellationToken).ConfigureAwait(false);
    }

    protected override void SerializeToStream(
        Stream stream,
        TransportContext? context,
        CancellationToken cancellationToken)
    {
        stream.Write(_prefix);
        var chunk = ArrayPool<byte>.Shared.Rent(Math.Min(StreamChunkSize, _encodedLength));
        try
        {
            if (_blockHex != null)
            {
                for (var offset = 0; offset < _blockHex.Length; offset += chunk.Length)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var count = Math.Min(chunk.Length, _blockHex.Length - offset);
                    CopyAscii(_blockHex.AsSpan(offset, count), chunk);
                    stream.Write(chunk, 0, count);
                }
            }
            else
            {
                var inputChunkSize = Math.Max(1, chunk.Length / 2);
                for (var offset = 0; offset < _blockBytes.Length; offset += inputChunkSize)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var count = Math.Min(inputChunkSize, _blockBytes.Length - offset);
                    EncodeHex(_blockBytes.Span.Slice(offset, count), chunk);
                    stream.Write(chunk, 0, count * 2);
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(chunk);
        }
        stream.Write(Suffix);
    }

    protected override bool TryComputeLength(out long length)
    {
        length = checked((long)_prefix.Length + _encodedLength + Suffix.Length);
        return true;
    }

    private static void CopyAscii(ReadOnlySpan<char> source, Span<byte> destination)
    {
        for (var i = 0; i < source.Length; i++)
            destination[i] = (byte)source[i];
    }

    private static void EncodeHex(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        ReadOnlySpan<byte> digits = "0123456789abcdef"u8;
        for (var i = 0; i < source.Length; i++)
        {
            var value = source[i];
            destination[i * 2] = digits[value >> 4];
            destination[i * 2 + 1] = digits[value & 0x0f];
        }
    }
}

[JsonConverter(typeof(GbtResponseJsonConverter))]
public sealed class GbtResponse
{
    [JsonPropertyName("version")] public uint Version { get; set; }
    [JsonPropertyName("previousblockhash")] public string PreviousBlockhash { get; set; } = "";
    [JsonPropertyName("coinbasevalue")] public long CoinbaseValue { get; set; }
    [JsonPropertyName("target")] public string Target { get; set; } = "";
    [JsonPropertyName("curtime")] public uint CurTime { get; set; }
    [JsonPropertyName("bits")] public string Bits { get; set; } = "";
    [JsonPropertyName("height")] public uint Height { get; set; }
    [JsonPropertyName("transactions")] public GbtTx[] Transactions { get; set; } = Array.Empty<GbtTx>();
    [JsonPropertyName("coinbaseaux")] public GbtCoinbaseAux? CoinbaseAux { get; set; }
    [JsonPropertyName("default_witness_commitment")] public string? DefaultWitnessCommitment { get; set; }
    [JsonPropertyName("longpollid")] public string? LongPollId { get; set; }
    [JsonPropertyName("mintime")] public uint? Mintime { get; set; }
    [JsonPropertyName("vbrequired")] public uint Vbrequired { get; set; }
    [JsonPropertyName("submitold")] public bool? SubmitOld { get; set; }
    [JsonIgnore] internal GbtPackedTransactions? PackedTransactions { get; set; }
    [JsonIgnore]
    public int TransactionCount =>
        PackedTransactions?.Transactions.Count ?? Transactions?.Length ?? 0;
}

public sealed class GbtTx
{
    [JsonPropertyName("data")]
    [JsonConverter(typeof(HexByteArrayJsonConverter))]
    public byte[] Data { get; set; } = Array.Empty<byte>();
    [JsonPropertyName("txid")] public string? TxId { get; set; }
    [JsonPropertyName("hash")] public string? Hash { get; set; }
}

public sealed class GbtCoinbaseAux
{
    [JsonPropertyName("flags")] public string? Flags { get; set; }
}
