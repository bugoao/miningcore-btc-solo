using System.Security.Cryptography;
using System.Text.Json;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Util;

namespace MiningcoreBtcSolo.Metrics;

/// <summary>Best-effort dashboard history. Never owns candidate data or controls submission.</summary>
internal sealed class BlockHistory : IAsyncDisposable
{
    internal sealed record Entry(uint Height, string Hash, string Result, long TimestampMs);
    internal sealed record Snapshot(long Submitted, long Accepted, Entry[] Entries);
    private sealed record HistoryFile(int Version, string Chain, Snapshot Data, string Checksum);

    private readonly MetricsStore _metrics;
    private readonly string _path;
    private readonly string _chain;
    private readonly CancellationTokenSource _stop = new();
    private Task _background = Task.CompletedTask;
    private long _writtenVersion;
    private long _retryAfterMs;
    private bool _canWrite = true;

    private BlockHistory(AppConfig cfg, MetricsStore metrics)
    {
        _metrics = metrics;
        var dir = string.IsNullOrWhiteSpace(cfg.Runtime.DataDir) ? "data" : cfg.Runtime.DataDir;
        _path = Path.Combine(Path.GetFullPath(dir), "block-history.json");
        _chain = ChainGuard.ExpectedBitcoindChain(cfg.NetworkName);
    }

    internal static async Task<BlockHistory> StartAsync(
        AppConfig cfg, MetricsStore metrics, BitcoinRpcClient rpc, CancellationToken ct)
    {
        var history = new BlockHistory(cfg, metrics);
        await history.LoadAsync(ct);
        // A slow header RPC cannot delay a snapshot or hold up submitblock.
        history._background = Task.WhenAll(
            Task.Run(history.PersistLoopAsync), Task.Run(() => history.MonitorAsync(rpc)));
        return history;
    }

    public async ValueTask DisposeAsync()
    {
        _stop.Cancel();
        try { await _background; }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested) { }
        finally
        {
            _stop.Dispose();
            await FlushAsync();
        }
    }

    private async Task LoadAsync(CancellationToken ct)
    {
        try
        {
            await using var file = File.OpenRead(_path);
            if (file.Length is <= 0 or > 64 * 1024)
                throw new InvalidDataException("unexpected block history length");
            var bytes = new byte[(int)file.Length];
            await file.ReadExactlyAsync(bytes, ct);
            var saved = JsonSerializer.Deserialize<HistoryFile>(bytes);
            if (saved is not { Version: 1, Data.Entries: { } entries } || saved.Chain != _chain ||
                entries.Length > MetricsStore.MaxBlockEvents || saved.Data.Submitted < entries.Length ||
                saved.Data.Accepted < 0 || saved.Data.Accepted > saved.Data.Submitted ||
                saved.Checksum != Checksum(saved.Data))
                throw new InvalidDataException("block history format, chain, counters or checksum mismatch");

            var hashes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var accepted = 0;
            foreach (var row in entries)
            {
                if (row == null || row.Hash is not { Length: 64 } || !BitcoinEncoding.IsExactHex(row.Hash) ||
                    !hashes.Add(row.Hash) || row.TimestampMs <= 0 ||
                    !(MetricsStore.IsAcceptedBlockResult(row.Result) ||
                      row.Result is "rejected" or "inconclusive" or "submit_failed"))
                    throw new InvalidDataException("invalid or repeated block history entry");
                if (MetricsStore.IsAcceptedBlockResult(row.Result))
                    accepted++;
            }
            if (accepted > saved.Data.Accepted || entries.Length - accepted > saved.Data.Submitted - saved.Data.Accepted)
                throw new InvalidDataException("inconsistent block history counters");

            // Chain membership is deliberately not restored. Core must verify it again.
            _metrics.RestoreHistory(saved.Data);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException) { }
        catch (Exception ex) when (ex is JsonException or InvalidDataException or IOException or UnauthorizedAccessException)
        {
            // Leave the original file intact for recovery, especially across a network change.
            _canWrite = false;
            SoloLog.Alert("block history unavailable; using memory only", ("path", _path), ("error", ex.Message));
        }
    }

    private string Checksum(Snapshot data) => Convert.ToHexStringLower(SHA256.HashData(
        JsonSerializer.SerializeToUtf8Bytes(new HistoryFile(1, _chain, data, ""))));

    private async Task PersistLoopAsync()
    {
        if (!_canWrite)
            return;
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        while (await timer.WaitForNextTickAsync(_stop.Token))
        {
            if (Environment.TickCount64 >= _retryAfterMs && _metrics.BlockVersion != _writtenVersion)
                await FlushAsync();
        }
    }

    private async Task FlushAsync()
    {
        if (!_canWrite || _metrics.CaptureHistory(_writtenVersion, out var version) is not { } data)
            return;
        try
        {
            var bytes = JsonSerializer.SerializeToUtf8Bytes(new HistoryFile(1, _chain, data, Checksum(data)));
            Directory.CreateDirectory(Path.GetDirectoryName(_path)!);
            var temp = _path + ".tmp";
            await using (var file = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                await file.WriteAsync(bytes);
                file.Flush(flushToDisk: true);
            }
            File.Move(temp, _path, overwrite: true);
            _writtenVersion = version;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _retryAfterMs = Environment.TickCount64 + 30_000;
            SoloLog.Warn("block history write failed", ("path", _path), ("error", ex.Message));
        }
    }

    private async Task MonitorAsync(BitcoinRpcClient rpc)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        long seenVersion = -1;
        long nextFullPass = 0;
        while (await timer.WaitForNextTickAsync(_stop.Token))
        {
            var full = Environment.TickCount64 >= nextFullPass;
            var version = _metrics.BlockVersion;
            if (!full && seenVersion == version)
                continue;
            seenVersion = version;
            if (full)
                nextFullPass = Environment.TickCount64 + 30_000;
            await RefreshAsync(_metrics, rpc, full, _stop.Token);
        }
    }

    internal static async Task RefreshAsync(
        MetricsStore metrics, BitcoinRpcClient rpc, bool full, CancellationToken ct)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(TimeSpan.FromSeconds(5));
        foreach (var block in metrics.GetBlocks())
        {
            if (!MetricsStore.IsAcceptedBlockResult(block.result) || (!full && block.confirmations != null))
                continue;
            int? count = null;
            if (!deadline.IsCancellationRequested)
            {
                try
                {
                    var header = await rpc.CallAsync<JsonElement>(
                        "getblockheader", new object[] { block.hash, true }, deadline.Token);
                    if (header.TryGetProperty("hash", out var hash) &&
                        string.Equals(hash.GetString(), block.hash, StringComparison.OrdinalIgnoreCase) &&
                        header.TryGetProperty("height", out var height) && height.TryGetUInt32(out var h) && h == block.height &&
                        header.TryGetProperty("confirmations", out var value) && value.TryGetInt32(out var n) && n is -1 or > 0)
                        count = n;
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    SoloLog.Debug("block history header lookup failed", ("hash", block.hash), ("error", ex.Message));
                }
            }
            ct.ThrowIfCancellationRequested();
            metrics.SetConfirmations(block.hash, count);
        }
    }
}
