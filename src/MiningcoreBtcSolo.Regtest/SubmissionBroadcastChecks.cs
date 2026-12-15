using System.Net;
using System.Net.Sockets;
using System.Reflection;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Share;
using MiningcoreBtcSolo.Stratum;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using MiningcoreBtcSolo.Util;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class SubmissionBroadcastChecks
{
    public static async Task RunAsync()
    {
        using var listener = new HttpListener();
        var url = $"http://127.0.0.1:{FreePort()}/";
        listener.Prefixes.Add(url);
        listener.Start();
        var root = Directory.CreateTempSubdirectory("solo-ack-broadcast-");
        var cfg = new AppConfig
        {
            NetworkName = "regtest",
            Bitcoind = new BitcoindConfig { RpcUrl = url, RpcUser = "test", RpcPassword = "test" },
            Coinbase = new CoinbaseConfig { Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString() },
            Stratum = new StratumConfig { ListenAddr = "127.0.0.1", ListenPort = FreePort() },
            Runtime = new RuntimeConfig { DataDir = root.FullName }
        };
        cfg.Validate();
        using var rpc = new BitcoinRpcClient(url, "test", "test");
        var metrics = new MetricsStore();
        var queue = new BlockSubmitQueue(cfg, rpc, metrics);
        var engine = new TemplateEngine(cfg, rpc, metrics, queue);
        var builder = new JobBuilder(cfg);
        var publish = typeof(TemplateEngine).GetMethod("PublishJob", BindingFlags.Instance | BindingFlags.NonPublic)!;
        JobTemplate Publish(uint height, char parent)
        {
            var job = builder.FromGbt(new GbtResponse
            {
                Height = height, PreviousBlockhash = new string(parent, 64), Version = 0x20000000,
                CoinbaseValue = 5_000_000_000, CurTime = (uint)DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                Bits = "207fffff", Target = Hex.Encode(Hex.ReverseCopy(BitcoinEncoding.CompactTargetToLe(0x207fffff)))
            }, TemplateSource.Longpoll);
            publish.Invoke(engine, [job, true, true]);
            return job;
        }

        var timeout = TimeSpan.FromSeconds(5);
        using var stop = new CancellationTokenSource();
        await queue.StartAsync(stop.Token);
        var initial = Publish(101, 'a');
        var server = new StratumServer(cfg, engine, metrics).RunAsync(stop.Token);
        using var miner = new StratumMinerClient();
        try
        {
            await miner.ConnectAsync(cfg.Stratum.ListenAddr, cfg.Stratum.ListenPort);
            var (en1, size) = await miner.SubscribeAsync("stalled-ack/1");
            await miner.AuthorizeAsync("test", "x");
            var work = await miner.WaitForJobAsync(timeout);
            var prefix = initial.Coinbase1.Concat(Hex.Decode(en1)).ToArray();
            var en2 = new byte[size];
            uint nonce = 0;
            while (!ShareValidator.Validate(initial, prefix, en2, initial.Ntime, nonce, initial.Version, initial.TargetLe).IsBlock)
                if (++nonce > 1024) throw new InvalidOperationException("no regtest block candidate");

            // Keep both ACK paths pending until we have observed the next clean job.
            Directory.Delete(queue.PendingDir);
            File.WriteAllText(queue.PendingDir, "storage offline");
            var submit = miner.SubmitAsync("test", work.JobId, Hex.Encode(en2), initial.NtimeHex, nonce.ToString("x8"));
            var pending = await listener.GetContextAsync().WaitAsync(timeout);
            await pending.Request.InputStream.CopyToAsync(Stream.Null);
            var next = Publish(102, 'b');
            try
            {
                await miner.WaitForJobAsync(job => job.CleanJobs && job.PrevHash == next.PrevhashNotifyHex, timeout);
            }
            catch (OperationCanceledException ex)
            {
                throw new InvalidOperationException("clean job blocked by pending candidate ACK", ex);
            }
            if (submit.IsCompleted)
                throw new InvalidOperationException("candidate acknowledged before storage or RPC success");
            stop.Cancel();
            await server.WaitAsync(timeout);
            if (metrics.BlocksPending != 1)
                throw new InvalidOperationException("stopping Stratum discarded the in-flight candidate");
            File.Delete(queue.PendingDir);
            await queue.StopAsync(TimeSpan.Zero).WaitAsync(timeout);
            if (Directory.GetFiles(queue.PendingDir, "*.json").Length != 1)
                throw new InvalidOperationException("candidate was not saved after Stratum stopped");
            Console.WriteLine("PASS clean job during blocked candidate ACK and queue ownership after Stratum stop");
        }
        finally
        {
            stop.Cancel();
            if (File.Exists(queue.PendingDir)) File.Delete(queue.PendingDir);
            await queue.StopAsync(TimeSpan.Zero).WaitAsync(timeout);
            await server.WaitAsync(timeout);
            root.Delete(recursive: true);
        }
    }

    private static int FreePort()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        return ((IPEndPoint)probe.LocalEndpoint).Port;
    }
}
