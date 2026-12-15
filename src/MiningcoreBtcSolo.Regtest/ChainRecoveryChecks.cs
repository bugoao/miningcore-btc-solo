using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using MiningcoreBtcSolo.Util;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class ChainRecoveryChecks
{
    public static async Task RunAsync()
    {
        CheckConfigBounds();
        await Task.WhenAll(CheckRollbackAsync(), CheckOutageAsync(), CheckFastTimeoutAsync(), CheckQuietLongpollAsync(),
            CheckLateTemplateAfterTipChangeAsync());
        Console.WriteLine("PASS verified rollback, old GBT rejection, outage recovery and P2P-fast timeout");
    }

    // Only called by core-restart, which requires a regtest node owned by this harness.
    public static async Task RunCoreAsync(BitcoinRpcClient rpc, string payout)
    {
        var info = await rpc.CallAsync<JsonElement>("getblockchaininfo");
        if (info.GetProperty("chain").GetString() != "regtest")
            throw new InvalidOperationException("rollback validation requires regtest");
        var before = info.GetProperty("bestblockhash").GetString()!;
        var originalHeight = info.GetProperty("blocks").GetUInt32();
        var root = Directory.CreateTempSubdirectory("solo-rollback-");
        try
        {
            var cfg = Config(root.FullName, payout);
            var engine = CreateEngine(cfg, rpc);
            var generated = await rpc.CallAsync<JsonElement>("generatetoaddress", new object[] { 1, payout });
            var hash = generated[0].GetString()!;
            await engine.RefreshDirectAsync(TemplateSource.Startup, CancellationToken.None);
            await AssertNotifyAsync(engine, originalHeight + 2, hash);
            try
            {
                await rpc.CallAsync<JsonElement>("invalidateblock", new[] { hash });
                await engine.RefreshDirectAsync(TemplateSource.ZmqHashblock, CancellationToken.None);
                await AssertNotifyAsync(engine, originalHeight + 1, before);
            }
            finally
            {
                await rpc.CallAsync<JsonElement>("reconsiderblock", new[] { hash });
            }
            await engine.RefreshDirectAsync(TemplateSource.ZmqHashblock, CancellationToken.None);
            await AssertNotifyAsync(engine, originalHeight + 2, hash);
            Console.WriteLine($"PASS real Core invalidateblock/reconsiderblock {originalHeight + 1} -> {originalHeight} -> {originalHeight + 1}");
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    private static async Task CheckRollbackAsync()
    {
        await using var node = new TestNode();
        var engine = node.Engine;
        await node.RefreshAsync();
        await AssertNotifyAsync(engine, 102, node.Parent);
        node.Height = 101;
        node.Parent = new string('b', 64);
        await node.RefreshAsync();
        await AssertNotifyAsync(engine, 101, node.Parent);
        node.Parent = new string('c', 64);
        await node.RefreshAsync();
        await AssertNotifyAsync(engine, 101, node.Parent);

        var current = engine.ActiveMiningJob;
        node.ReportedTip = current.PrevhashBe;
        node.Parent = new string('b', 64);
        try { await node.RefreshAsync(); }
        catch (InvalidOperationException ex) when (ex.Message.Contains("does not match Core tip")) { }
        if (!ReferenceEquals(engine.ActiveMiningJob, current))
            throw new InvalidOperationException("late same-height GBT replaced a newer confirmed tip");
    }

    private static async Task CheckLateTemplateAfterTipChangeAsync()
    {
        await using var node = new TestNode(grace: 6);
        var engine = node.Engine;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        try
        {
            await engine.StartAsync(cts.Token);
            await AssertNotifyAsync(engine, 102, node.Parent);
            var original = engine.ActiveMiningJob;
            var held = node.HoldNextTemplateAsync();
            var late = engine.RefreshDirectAsync(TemplateSource.ZmqHashblock, cts.Token);
            var releaseOld = await held.WaitAsync(cts.Token);

            node.Height = 101;
            node.Parent = new string('b', 64);
            var replacement = node.HoldNextTemplateAsync();
            while (node.Probes == 0 || node.Metrics.LastRefreshOk)
                await Task.Delay(10, cts.Token);
            var stopped = engine.MiningSuspended && !engine.TryUseActiveMiningJob(_ => { });
            releaseOld();
            try { await late; }
            catch (InvalidOperationException ex) when (ex.Message.Contains("does not match Core tip")) { }

            var releaseNew = await replacement.WaitAsync(cts.Token);
            if (node.Metrics.LastRefreshOk || !engine.MiningSuspended || engine.TryUseActiveMiningJob(_ => { }) ||
                engine.FindJob(original.JobKey).Status != JobLookupStatus.Expired)
                throw new InvalidOperationException("late GBT resumed stale work after a verified tip change");
            if (!stopped)
                throw new InvalidOperationException("tip mismatch left the old job available during the outage grace period");
            releaseNew();
            await AssertNotifyAsync(engine, 101, node.Parent);
            if (!node.Metrics.LastRefreshOk || engine.MiningSuspended)
                throw new InvalidOperationException("verified rollback did not restore readiness");
        }
        finally { cts.Cancel(); }
    }

    private static async Task CheckQuietLongpollAsync()
    {
        await using var node = new TestNode(grace: 2);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        try
        {
            await node.Engine.StartAsync(cts.Token);
            await AssertNotifyAsync(node.Engine, 102, node.Parent);
            var original = node.Engine.ActiveMiningJob;
            await Task.Delay(2400, cts.Token);
            if (node.Engine.MiningSuspended || node.Probes == 0 ||
                !ReferenceEquals(original, node.Engine.ActiveMiningJob))
                throw new InvalidOperationException("quiet longpoll caused a spurious work suspension or rebroadcast");

            node.Offline = true;
            while (!node.Engine.MiningSuspended)
                await Task.Delay(25, cts.Token);
            node.Offline = false;
            await AssertNotifyAsync(node.Engine, 102, node.Parent);
            if (node.Engine.MiningSuspended || ReferenceEquals(original, node.Engine.ActiveMiningJob))
                throw new InvalidOperationException("quiet longpoll did not recover from a stalled Core");
        }
        finally { cts.Cancel(); }
    }

    private static void CheckConfigBounds()
    {
        var payout = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString();
        var cfg = Config(Path.GetTempPath(), payout);
        foreach (var (grace, fast) in new[] { (0, 10), (3601, 10), (30, 0), (30, 301) })
        {
            cfg.Runtime.RpcOutageGraceSecs = grace;
            cfg.Runtime.P2pFastTimeoutSecs = fast;
            try { cfg.Validate(); }
            catch (InvalidOperationException ex) when (ex.Message.StartsWith("runtime.", StringComparison.Ordinal))
            {
                continue;
            }
            throw new InvalidOperationException($"invalid outage grace {grace} or fast timeout {fast} was accepted");
        }
        cfg.Runtime.RpcOutageGraceSecs = 3600;
        cfg.Runtime.P2pFastTimeoutSecs = 300;
        cfg.Validate();
    }

    private static async Task CheckOutageAsync()
    {
        await using var node = new TestNode(grace: 1);
        var engine = node.Engine;
        await node.RefreshAsync();
        await AssertNotifyAsync(engine, 102, node.Parent);
        var original = engine.ActiveMiningJob;
        node.Offline = true;
        try { await node.RefreshAsync(); }
        catch (InvalidOperationException ex) when (ex.Message.Contains("test outage")) { }
        if (!engine.TryUseActiveMiningJob(_ => { }))
            throw new InvalidOperationException("short outage prematurely suspended work");
        await Task.Delay(1200);
        if (engine.TryUseActiveMiningJob(_ => { }) || engine.TryUseAuthoritativeJob(_ => { }) ||
            engine.FindJob(original.JobKey).Status != JobLookupStatus.Expired ||
            engine.FindJob(original.JobId).Status != JobLookupStatus.Expired)
            throw new InvalidOperationException("offline gateway still offers expired work");
        node.Offline = false;
        node.ReportedTip = new string('d', 64);
        try { await node.RefreshAsync(); }
        catch (InvalidOperationException ex) when (ex.Message.Contains("does not match Core tip")) { }
        if (!engine.MiningSuspended || !ReferenceEquals(engine.ActiveMiningJob, original))
            throw new InvalidOperationException("stale same-parent GBT resumed work after an outage");
        node.ReportedTip = null;
        await node.RefreshAsync();
        await AssertNotifyAsync(engine, 102, node.Parent);
        if (engine.ActiveMiningJob.JobKey == original.JobKey || !engine.TryUseActiveMiningJob(_ => { }))
            throw new InvalidOperationException("same-template recovery failed to issue fresh work");
    }

    private static async Task CheckFastTimeoutAsync()
    {
        await using var node = new TestNode(fast: true);
        var engine = node.Engine;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        try
        {
            await engine.StartAsync(cts.Token);
            await AssertNotifyAsync(engine, 102, node.Parent);
            var fastHash = new string('1', 64);
            Task Announce() => engine.HandleP2pFastAnnouncementAsync(node.Parent, fastHash,
                node.Now, node.Height, 0x207fffff, 0x20000000, cts.Token);
            await Announce();
            await AssertNotifyAsync(engine, 103, fastHash);
            await node.RefreshAsync();
            if (engine.ActiveMiningJob.Source != TemplateSource.P2pFast)
                throw new InvalidOperationException("pre-fast GBT displaced a fresh fast job");
            await AssertNotifyAsync(engine, 102, node.Parent);
            await Announce();
            if (engine.ActiveMiningJob.Source == TemplateSource.P2pFast)
                throw new InvalidOperationException("replayed unconfirmed header restarted fast work");
        }
        finally { cts.Cancel(); }
    }

    private static async Task AssertNotifyAsync(TemplateEngine engine, uint height, string parent)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(4));
        JobNotify? result = null;
        try
        {
            await engine.DispatchNotificationsAsync(notify =>
            {
                result = notify;
                timeout.Cancel();
            }, timeout.Token);
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested) { }
        if (result is not { CleanJobs: true } update || update.Job.Height != height ||
            update.Job.PrevhashBe != parent || !ReferenceEquals(engine.ActiveMiningJob, update.Job) ||
            (update.Job.Source != TemplateSource.P2pFast && engine.AuthoritativeJob.PrevhashBe != parent))
            throw new InvalidOperationException($"missing clean job at height {height} for {parent}");
    }

    private static AppConfig Config(string dir, string payout, int grace = 30)
    {
        var cfg = new AppConfig
        {
            NetworkName = "regtest",
            Bitcoind = new BitcoindConfig { RpcUser = "test", RpcPassword = "test" },
            Coinbase = new CoinbaseConfig { Address = payout },
            Runtime = new RuntimeConfig { DataDir = dir, RpcOutageGraceSecs = grace, P2pFastTimeoutSecs = 1 }
        };
        cfg.Validate();
        return cfg;
    }

    private static TemplateEngine CreateEngine(AppConfig cfg, BitcoinRpcClient rpc, MetricsStore? metrics = null)
    {
        metrics ??= new MetricsStore();
        return new TemplateEngine(cfg, rpc, metrics, new BlockSubmitQueue(cfg, rpc, metrics));
    }

    private sealed class TestNode : IAsyncDisposable
    {
        private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("solo-test-node-");
        private readonly HttpListener _listener = new();
        private readonly BitcoinRpcClient _rpc;
        private readonly Task _server;
        private TaskCompletionSource<Action>? _heldTemplate;
        public readonly MetricsStore Metrics = new();
        public readonly TemplateEngine Engine;
        public readonly uint Now = (uint)DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        public volatile string Parent = new('a', 64);
        public volatile string? ReportedTip;
        public volatile uint Height = 102;
        public volatile bool Offline;
        public volatile int Probes;

        public TestNode(int grace = 30, bool fast = false)
        {
            var payout = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString();
            var cfg = Config(_root.FullName, payout, grace);
            if (fast) cfg.NetworkName = "mainnet"; // production fast policy with regtest PoW
            using var socket = new TcpListener(IPAddress.Loopback, 0);
            socket.Start();
            var url = $"http://127.0.0.1:{((IPEndPoint)socket.LocalEndpoint).Port}/";
            socket.Stop();
            _listener.Prefixes.Add(url);
            _listener.Start();
            _rpc = new BitcoinRpcClient(url, "test", "test");
            Engine = CreateEngine(cfg, _rpc, Metrics);
            _server = ServeAsync();
        }

        public Task<Action> HoldNextTemplateAsync()
        {
            var held = new TaskCompletionSource<Action>(TaskCreationOptions.RunContinuationsAsynchronously);
            Interlocked.Exchange(ref _heldTemplate, held);
            return held.Task;
        }

        public Task RefreshAsync() => Engine.RefreshDirectAsync(TemplateSource.ZmqHashblock, CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5));

        private async Task ServeAsync()
        {
            var target = Hex.Encode(Hex.ReverseCopy(BitcoinEncoding.CompactTargetToLe(0x207fffff)));
            while (_listener.IsListening)
            {
                var context = await _listener.GetContextAsync();
                using var request = await JsonDocument.ParseAsync(context.Request.InputStream);
                var method = request.RootElement.GetProperty("method").GetString();
                if (method == "getbestblockhash")
                    Probes++;
                if (method == "getblocktemplate" && request.RootElement.GetProperty("params")[0]
                        .TryGetProperty("longpollid", out _))
                    continue; // a quiet longpoll stays open until cancellation
                object result = method switch
                {
                    "getbestblockhash" => ReportedTip ?? Parent,
                    "getnetworkhashps" => 0,
                    "getblockchaininfo" => new { blocks = Height - 1, bestblockhash = ReportedTip ?? Parent },
                    "getblocktemplate" => new
                    {
                        version = 0x20000000, previousblockhash = Parent, coinbasevalue = 5000000000L,
                        target, curtime = Now, mintime = Now - 1, bits = "207fffff", height = Height,
                        transactions = Array.Empty<object>(), longpollid = Parent + "2"
                    },
                    _ => throw new InvalidOperationException($"unexpected RPC {method}")
                };
                var error = Offline ? new { code = -1, message = "test outage" } : null;
                var bytes = JsonSerializer.SerializeToUtf8Bytes(new { result = Offline ? null : result, error, id = 1 });
                if (method == "getblocktemplate" && Interlocked.Exchange(ref _heldTemplate, null) is { } held)
                {
                    held.SetResult(() => context.Response.Close(bytes, willBlock: true));
                    continue;
                }
                context.Response.ContentLength64 = bytes.Length;
                await context.Response.OutputStream.WriteAsync(bytes);
                context.Response.Close();
            }
        }

        public async ValueTask DisposeAsync()
        {
            _rpc.Dispose();
            _listener.Close();
            try { await _server; }
            catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException) { }
            _root.Delete(recursive: true);
        }
    }
}
