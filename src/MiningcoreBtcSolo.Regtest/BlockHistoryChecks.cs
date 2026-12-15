using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;

namespace MiningcoreBtcSolo.Regtest;

internal static class BlockHistoryChecks
{
    public static async Task RunAsync()
    {
        var metrics = new MetricsStore();
        var hash = new string('a', 64);
        metrics.RecordBlock(101, hash, "submitted");
        metrics.RecordBlock(101, hash, "submit_failed");
        metrics.RecordBlock(101, hash.ToUpperInvariant(), "duplicate");
        if (metrics.BlocksAccepted != 1 || metrics.BlocksSubmitted != 1 || metrics.GetBlocks().Count != 1)
            throw new InvalidOperationException($"accepted replay double-counted: {metrics.BlocksAccepted}");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = timeout.Token;
        var path = Directory.CreateTempSubdirectory("mc-block-history-").FullName;
        var cfg = new AppConfig { NetworkName = "regtest" };
        cfg.Runtime.DataDir = path;
        var file = Path.Combine(path, "block-history.json");
        var portProbe = new TcpListener(IPAddress.Loopback, 0);
        portProbe.Start();
        var port = ((IPEndPoint)portProbe.LocalEndpoint).Port;
        portProbe.Stop();
        var url = $"http://127.0.0.1:{port}/";
        using var listener = new HttpListener();
        listener.Prefixes.Add(url);
        listener.Start();
        using var rpc = new BitcoinRpcClient(url, "user", "password");
        try
        {
            async Task CheckChainAsync(string responseHash, int count, string status, int? expected)
            {
                var probe = BlockHistory.RefreshAsync(metrics, rpc, true, ct);
                var context = await listener.GetContextAsync().WaitAsync(ct);
                using var request = await JsonDocument.ParseAsync(context.Request.InputStream, cancellationToken: ct);
                if (request.RootElement.GetProperty("method").GetString() != "getblockheader" ||
                    request.RootElement.GetProperty("params")[0].GetString() != hash)
                    throw new InvalidOperationException("unexpected block history RPC");
                var data = JsonSerializer.SerializeToUtf8Bytes(new
                {
                    result = new { hash = responseHash, height = 101, confirmations = count }
                });
                context.Response.ContentLength64 = data.Length;
                await context.Response.OutputStream.WriteAsync(data, ct);
                context.Response.Close();
                await probe;
                var row = metrics.GetBlocks().Single();
                if (row.chain_status != status || row.confirmations != expected || row.result != "submitted" ||
                    metrics.BlocksAccepted != 1)
                    throw new InvalidOperationException($"chain status changed submission semantics: {status}");
            }

            await CheckChainAsync(hash, 3, "active_chain", 3);
            await CheckChainAsync(hash, -1, "orphaned", -1);
            await CheckChainAsync(new string('b', 64), 4, "unknown", null);
            await CheckChainAsync(hash, 0, "unknown", null);

            metrics = new MetricsStore();
            await using (await BlockHistory.StartAsync(cfg, metrics, rpc, ct))
            {
                for (uint i = 1; i <= 40; i++)
                    metrics.RecordBlock(i, i.ToString("x64"), "rejected");
                Parallel.For(0, 100, _ => metrics.RecordBlock(101, hash, "submitted"));
            }
            metrics = new MetricsStore();
            await using (await BlockHistory.StartAsync(cfg, metrics, rpc, ct))
            {
                metrics.RecordBlock(101, hash, "duplicate");
                var blocks = metrics.GetBlocks();
                if (blocks.Count != 32 || blocks[0].hash != hash || blocks[^1].height != 10 ||
                    blocks[0].chain_status != "unknown" || metrics.BlocksAccepted != 1 || metrics.BlocksSubmitted != 41)
                    throw new InvalidOperationException("block history replay, ordering or bounded counter regression");
            }
            if (File.Exists(file + ".tmp"))
                throw new InvalidOperationException("history left a partially published snapshot");
            var original = await File.ReadAllTextAsync(file, ct);
            foreach (var invalid in new[] { original.Replace(hash, new string('b', 64)), "{", new string(' ', 65537) })
            {
                await File.WriteAllTextAsync(file, invalid, ct);
                metrics = new MetricsStore();
                await using (await BlockHistory.StartAsync(cfg, metrics, rpc, ct))
                {
                    if (metrics.BlocksSubmitted != 0 || metrics.GetBlocks().Count != 0)
                        throw new InvalidOperationException("invalid history was restored");
                    metrics.RecordBlock(102, hash, "rejected");
                }
                if (await File.ReadAllTextAsync(file, ct) != invalid)
                    throw new InvalidOperationException("invalid history evidence was overwritten");
            }
        }
        finally
        {
            Directory.Delete(path, recursive: true);
        }
        Console.WriteLine("PASS bounded block history, restart deduplication, corruption handling and reorg status");
    }
}
