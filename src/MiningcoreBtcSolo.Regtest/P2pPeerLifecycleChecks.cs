using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Text.Json;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.P2p;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using MiningcoreBtcSolo.Util;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class P2pPeerLifecycleChecks
{
    public static async Task RunAsync()
    {
        await RunPromotionAndProbeChecksAsync();
        await RunExpiryChecksAsync();
        await RunSnapshotRecoveryChecksAsync();
        await RunDeferredPromotionCheckAsync();
        await RunPersistenceFailureChecksAsync();
        await RunShutdownRaceChecksAsync();
        Console.WriteLine("PASS fast-winner promotion/refill, five-sample probes, reconnects, fixed history/expiry, and one-minute retry pruning");
    }

    private static AppConfig CreateConfig(string root, string network = "mainnet") => new()
    {
        NetworkName = network,
        Runtime = new RuntimeConfig { DataDir = root },
        Api = new ApiConfig { P2pFastPeerUuid = Guid.NewGuid().ToString() },
        Coinbase = new CoinbaseConfig
        {
            Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Legacy, Network.Main).ToString()
        }
    };

    private static TemplateEngine CreateEngine(AppConfig cfg, BitcoinRpcClient rpc)
    {
        var metrics = new MetricsStore();
        return new TemplateEngine(cfg, rpc, metrics, new BlockSubmitQueue(cfg, rpc, metrics));
    }

    private static async Task WaitForAsync(Func<Task<bool>> condition, string failure)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < deadline)
        {
            if (await condition())
                return;
            await Task.Delay(25);
        }
        throw new InvalidOperationException(failure);
    }

    private static async Task RunPromotionAndProbeChecksAsync()
    {
        var root = Path.Combine(Path.GetTempPath(), "solo-p2p-lifecycle-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);
        await using var peer = new LoopbackPeer();
        var cfg = CreateConfig(root);
        var settings = new P2pFastAutoSettings(true, 1, 6, false, 12);
        await File.WriteAllTextAsync(Path.Combine(root, "p2p-fast-auto.json"),
            JsonSerializer.Serialize(new PersistedAutoPeerState(settings, [], []), AppConfig.JsonOptions()));
        using var rpc = new BitcoinRpcClient("http://127.0.0.1:1", "unused", "unused");
        var engine = CreateEngine(cfg, rpc);
        var discoveries = 0;
        var manager = new P2pFastPeerManager(cfg, engine, rpc, _ =>
        {
            var candidates = new List<AutoPeerCandidate>
            {
                new(peer.Endpoint, null, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 1)
            };
            if (Interlocked.Increment(ref discoveries) > 1)
                candidates.Add(new AutoPeerCandidate("127.0.0.1:1", null, 0, 2));
            return Task.FromResult(candidates);
        });
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var run = manager.RunAsync(cts.Token);
        try
        {
            await WaitForAsync(async () => (await manager.GetPeersAsync()).Any(p =>
                    p.Peer == peer.Endpoint && p.State == "connected" && p.PingSamples == 5) && peer.Connections == 6,
                "initial automatic peer did not handshake and complete exactly five TCP probes");
            var minimumMs = await manager.ProbePeerAsync(peer.Endpoint);
            await WaitForAsync(() => Task.FromResult(peer.Connections == 11),
                "manual TCP probe did not make exactly five attempts");
            var probed = (await manager.GetPeersAsync()).Single(p => p.Peer == peer.Endpoint);
            if (minimumMs < 0 || probed.PingSamples != 5 ||
                !probed.TcpPingMs.HasValue || Math.Abs(probed.TcpPingMs.Value - minimumMs) > 0.0051)
                throw new InvalidOperationException("manual probe result was not reflected in the peer snapshot");

            peer.DisconnectSessions();
            await WaitForAsync(async () => (await manager.GetPeersAsync()).Any(p =>
                    p.Peer == peer.Endpoint && p.State == "connected" && p.ConnectionCount == 2),
                "test automatic peer did not reconnect");
            await Task.Delay(150);
            if (peer.Connections != 12)
                throw new InvalidOperationException("TCP probes repeated on reconnect");
            var before = (await manager.GetPeersAsync()).Single(p => p.Peer == peer.Endpoint);

            // Exercise the real manager subscription without manufacturing a consensus header.
            var published = (Action<string>?)typeof(TemplateEngine)
                .GetField("P2pFastBlockPublished", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(engine);
            published!(peer.Endpoint);
            await WaitForAsync(async () => (await manager.GetPeersAsync()).Any(p =>
                    p.Peer == peer.Endpoint && p.IsManaged && !p.IsAuto && p.FastBlockCount == 1),
                "a fast-job winner was not automatically pinned");
            var pinned = (await manager.GetPeersAsync()).Single(p => p.Peer == peer.Endpoint);
            if (pinned.FirstConnectedMs != before.FirstConnectedMs || pinned.ConnectionCount != before.ConnectionCount ||
                pinned.PingSamples != 5 || pinned.LastFastBlockMs <= 0 || pinned.FixedSinceMs <= 0 || peer.Connections != 12)
                throw new InvalidOperationException("automatic promotion restarted the connection or lost runtime history");
            await WaitForAsync(async () => (await manager.GetPeersAsync()).Any(p => p.IsAuto && p.Peer == "127.0.0.1:1"),
                "automatic pool did not refill after promotion");
            if (!(await manager.ExportManagedPeersAsync()).Contains(peer.Endpoint))
                throw new InvalidOperationException("automatically pinned peer was not exported as fixed");

            await manager.UpdateAutoSettingsAsync(settings with { Enabled = false });
            if (!(await manager.GetPeersAsync()).Any(p => p.IsManaged && p.Peer == peer.Endpoint))
                throw new InvalidOperationException("disabling automatic discovery removed a promoted fixed peer");
            await Task.Delay(2);
            published(peer.Endpoint);
            var persistenceGate = (SemaphoreSlim)typeof(P2pFastPeerManager).GetField("_mutationGate",
                BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
            await WaitForAsync(async () =>
            {
                // Keep the test's Windows file handle from obstructing the atomic replacement it is observing.
                await persistenceGate.WaitAsync();
                try
                {
                    var persisted = JsonSerializer.Deserialize<PersistedAutoPeerState>(
                        await File.ReadAllTextAsync(Path.Combine(root, "p2p-fast-auto.json")), AppConfig.JsonOptions());
                    return persisted?.FixedPeerHistory?.Any(p => p.Peer == peer.Endpoint && p.FastBlockCount == 2 &&
                        p.LastFastBlockMs > pinned.LastFastBlockMs && p.FixedSinceMs == pinned.FixedSinceMs) == true;
                }
                finally { persistenceGate.Release(); }
            }, "a subsequent fixed-peer publication did not refresh and persist its activity timestamp");
            pinned = (await manager.GetPeersAsync()).Single(p => p.Peer == peer.Endpoint);
            cts.Cancel();
            await run;

            using var restartCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var restarted = new P2pFastPeerManager(cfg, CreateEngine(cfg, rpc), rpc,
                _ => Task.FromResult(new List<AutoPeerCandidate>()));
            var restart = restarted.RunAsync(restartCts.Token);
            try
            {
                var restored = (await restarted.GetPeersAsync()).Single(p => p.Peer == peer.Endpoint);
                if (!restored.IsManaged || restored.IsAuto || restored.FastBlockCount != 2 ||
                    restored.LastFastBlockMs != pinned.LastFastBlockMs || restored.FixedSinceMs != pinned.FixedSinceMs ||
                    (await restarted.GetAutoStatusAsync()).Settings.FixedInactiveHours != 12)
                    throw new InvalidOperationException("fixed-peer promotion/history/settings did not survive restart");
            }
            finally
            {
                restartCts.Cancel();
                await restart;
            }
        }
        finally
        {
            cts.Cancel();
            await run;
            Directory.Delete(root, recursive: true);
        }
    }

    private static async Task RunExpiryChecksAsync()
    {
        var root = Path.Combine(Path.GetTempPath(), "solo-p2p-expiry-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);
        var cfg = CreateConfig(root, "regtest");
        cfg.Bitcoind.P2pFastPeer = "127.0.0.1:5";
        var peers = new[] { "127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3", "127.0.0.1:4", "127.0.0.1:6" };
        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var hourMs = 3_600_000L;
        var settings = new P2pFastAutoSettings(false, 30, 24, false, 2);
        var state = new PersistedAutoPeerState(settings, [], [])
        {
            FixedPeerHistory =
            [
                new(peers[0], 0, 0, nowMs - 3 * hourMs),
                new(peers[1], 7, nowMs - 3 * hourMs, nowMs - 10 * hourMs),
                new(peers[2], 2, nowMs - 60_000, nowMs - 10 * hourMs),
                new(peers[3], 0, 0, nowMs)
            ]
        };
        var statePath = Path.Combine(root, "p2p-fast-auto.json");
        var peersPath = Path.Combine(root, "p2p-fast-peers.json");
        await File.WriteAllTextAsync(statePath, JsonSerializer.Serialize(state, AppConfig.JsonOptions()));
        await File.WriteAllTextAsync(peersPath, JsonSerializer.Serialize(peers));
        using var rpc = new BitcoinRpcClient("http://127.0.0.1:1", "unused", "unused");
        var manager = new P2pFastPeerManager(cfg, CreateEngine(cfg, rpc), rpc);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var run = manager.RunAsync(cts.Token);
        try
        {
            var initial = await manager.GetPeersAsync();
            var legacy = initial.Single(p => p.Peer == peers[4]);
            if (legacy.FixedSinceMs < nowMs)
                throw new InvalidOperationException("legacy fixed peer was not given a persistent initial inactivity timestamp");
            await manager.UpdateAutoSettingsAsync(settings);
            await WaitForAsync(async () => !(await manager.GetPeersAsync()).Any(p => p.Peer == peers[0] || p.Peer == peers[1]),
                "inactive fixed peers were not removed with discovery disabled");
            var kept = await manager.GetPeersAsync();
            if (!kept.Any(p => p.Peer == peers[2] && p.FastBlockCount == 2) ||
                !kept.Any(p => p.Peer == peers[4]) || !kept.Any(p => p.IsConfigured))
                throw new InvalidOperationException("fixed inactivity expiry removed a recent winner, new peer, or configured peer");

            // Age the monotonic retry clock instead of making the suite wait a minute.
            SetRetryAge(manager, peers[3], TimeSpan.FromSeconds(30));
            await manager.UpdateAutoSettingsAsync(settings);
            await Task.Delay(150);
            if (!(await manager.GetPeersAsync()).Any(p => p.Peer == peers[3]))
                throw new InvalidOperationException("retrying peer was removed before one minute");
            SetRetryAge(manager, peers[3], TimeSpan.FromSeconds(61));
            await manager.UpdateAutoSettingsAsync(settings);
            await WaitForAsync(async () => !(await manager.GetPeersAsync()).Any(p => p.Peer == peers[3]),
                "retrying peer was not pruned after one minute");
            var persisted = JsonSerializer.Deserialize<PersistedAutoPeerState>(await File.ReadAllTextAsync(statePath), AppConfig.JsonOptions())!;
            var storedPeers = JsonSerializer.Deserialize<string[]>(await File.ReadAllTextAsync(peersPath))!;
            foreach (var removed in new[] { peers[0], peers[1], peers[3] })
            {
                if (persisted.BlacklistedPeers?.Contains(removed) != true || storedPeers.Contains(removed) ||
                    persisted.FixedPeerHistory?.Any(p => p.Peer == removed) == true)
                    throw new InvalidOperationException("timed-out peer removal/blacklist/history was not persisted");
            }
        }
        finally
        {
            cts.Cancel();
            await run;
            Directory.Delete(root, recursive: true);
        }
    }

    private static void SetRetryAge(P2pFastPeerManager manager, string peer, TimeSpan age)
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
        var entries = typeof(P2pFastPeerManager).GetField("_managed", flags)!.GetValue(manager)!;
        var runtime = entries.GetType().GetProperty("Item")!.GetValue(entries, [peer])!;
        var gate = runtime.GetType().GetField("_gate", flags)!.GetValue(runtime)!;
        lock (gate)
            runtime.GetType().GetField("_retryStartedTimestamp", flags)!.SetValue(runtime,
                Stopwatch.GetTimestamp() - (long)(age.TotalSeconds * Stopwatch.Frequency));
    }

    private static void Publish(TemplateEngine engine, string peer) =>
        ((Action<string>?)typeof(TemplateEngine).GetField("P2pFastBlockPublished",
            BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(engine))!(peer);

    private static object GetRuntime(P2pFastPeerManager manager, string peer)
    {
        var entries = typeof(P2pFastPeerManager).GetField("_managed",
            BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
        return entries.GetType().GetProperty("Item")!.GetValue(entries, [peer])!;
    }

    private static async Task ExpectPersistenceFailureAsync(Func<Task> action)
    {
        try { await action(); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { return; }
        throw new InvalidOperationException("an injected peer-state write failure was ignored");
    }

    private static async Task RunSnapshotRecoveryChecksAsync()
    {
        var root = Path.Combine(Path.GetTempPath(), "solo-p2p-recovery-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);
        var cfg = CreateConfig(root, "regtest");
        using var rpc = new BitcoinRpcClient("http://127.0.0.1:1", "unused", "unused");
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var kept = "127.0.0.1:10";
        var expired = "127.0.0.1:11";
        var winner = "127.0.0.1:12";
        var statePath = Path.Combine(root, "p2p-fast-auto.json");
        var mirrorPath = Path.Combine(root, "p2p-fast-peers.json");
        try
        {
            foreach (var legacy in new[] { false, true })
            {
                var state = new PersistedAutoPeerState(new(false, 30, 24, false, 2), ["127.0.0.1:9"],
                    [new(winner, 3, now - 1000, now - 10_000)])
                {
                    FixedPeers = legacy ? null : [kept, expired],
                    FixedPeerHistory =
                    [
                        new("invalid-peer:70000", 1, now, now), null!,
                        new(kept, 9, now - 1000, now - 100 * 3_600_000L),
                        new(expired, 1, now - 3 * 3_600_000L, now - 10 * 3_600_000L)
                    ]
                };
                await File.WriteAllTextAsync(statePath, JsonSerializer.Serialize(state, AppConfig.JsonOptions()));
                // Simulate a crash after the state commit and before its export mirror update.
                await File.WriteAllTextAsync(mirrorPath, legacy ? "[]" : "[\"127.0.0.1:9\",\"127.0.0.1:13\"]");
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                var manager = new P2pFastPeerManager(cfg, CreateEngine(cfg, rpc), rpc);
                var run = manager.RunAsync(cts.Token);
                try
                {
                    var restored = await manager.GetPeersAsync();
                    if (restored.Count != 2 || restored.Any(p => !p.IsManaged) ||
                        !restored.Any(p => p.Peer == kept && p.FastBlockCount == 9 && p.FixedSinceMs == now - 100 * 3_600_000L) ||
                        !restored.Any(p => p.Peer == winner && p.FastBlockCount == 3))
                        throw new InvalidOperationException("atomic/legacy recovery lost a fixed peer, pending winner, or activity history");
                    var blacklist = await manager.GetAutoStatusAsync();
                    if (!blacklist.BlacklistedPeerSample.Contains(expired) || !blacklist.BlacklistedPeerSample.Contains("127.0.0.1:9"))
                        throw new InvalidOperationException("startup did not prune an offline-expired peer before reconnecting");
                    var mirrored = JsonSerializer.Deserialize<string[]>(await File.ReadAllTextAsync(mirrorPath))!;
                    if (mirrored.Length != 2 || !mirrored.Contains(kept) || !mirrored.Contains(winner))
                        throw new InvalidOperationException("startup did not repair a stale peer export mirror");
                }
                finally { cts.Cancel(); await run; }
            }
            Console.WriteLine("PASS atomic/legacy promotion recovery, malformed-history isolation, offline expiry, and discovery-independent winners");
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    private static async Task RunPersistenceFailureChecksAsync()
    {
        var root = Path.Combine(Path.GetTempPath(), "solo-p2p-write-failure-" + Guid.NewGuid().ToString("N"));
        var cfg = CreateConfig(root, "regtest");
        using var rpc = new BitcoinRpcClient("http://127.0.0.1:1", "unused", "unused");
        var engine = CreateEngine(cfg, rpc);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var manager = new P2pFastPeerManager(cfg, engine, rpc);
        var run = manager.RunAsync(cts.Token);
        var statePath = Path.Combine(root, "p2p-fast-auto.json");
        var mirrorPath = Path.Combine(root, "p2p-fast-peers.json");
        var peer = "127.0.0.1:1";
        try
        {
            await manager.GetPeersAsync();
            var settings = new P2pFastAutoSettings(false, 30, 24, false, 2);
            await manager.UpdateAutoSettingsAsync(settings);
            await manager.AddPeerAsync(peer);
            var originalState = await File.ReadAllTextAsync(statePath);
            Directory.CreateDirectory(statePath + ".tmp");
            try
            {
                await ExpectPersistenceFailureAsync(() => manager.RemovePeerAsync(peer));
                await ExpectPersistenceFailureAsync(() => manager.AddPeerAsync("127.0.0.1:2"));
                await ExpectPersistenceFailureAsync(() => manager.UpdateAutoSettingsAsync(settings with { FixedInactiveHours = 5 }));
                SetRetryAge(manager, peer, TimeSpan.FromSeconds(61));
                await ExpectPersistenceFailureAsync(async () => await (Task)typeof(P2pFastPeerManager)
                    .GetMethod("MaintainPeersAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(manager, [CancellationToken.None])!);
                SetRetryAge(manager, peer, TimeSpan.FromSeconds(30));
                var status = await manager.GetAutoStatusAsync();
                var runtime = GetRuntime(manager, peer);
                if ((bool)runtime.GetType().GetField("_removalPending", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(runtime)! ||
                    status.BlacklistedPeers != 0 || status.Settings.FixedInactiveHours != 2 ||
                    (await manager.ExportManagedPeersAsync()).Length != 1 || await File.ReadAllTextAsync(statePath) != originalState)
                    throw new InvalidOperationException("failed persistence left a deleted peer, pending removal, changed settings, or partial snapshot");
            }
            finally { Directory.Delete(statePath + ".tmp"); }

            // A newly recorded block must win over a stale inactivity observation.
            var entry = GetRuntime(manager, peer);
            entry.GetType().GetMethod("SetFixedSince")!.Invoke(entry, [DateTimeOffset.UtcNow.AddHours(-3).ToUnixTimeMilliseconds()]);
            Publish(engine, peer);
            if ((bool)entry.GetType().GetMethod("TryReserveTimeoutRemoval")!.Invoke(entry,
                    [DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 2, false])!)
                throw new InvalidOperationException("timeout pruning ignored a new fast-block record");
            var refreshed = (await manager.GetPeersAsync()).Single();
            if (refreshed.FastBlockCount != 1 || refreshed.LastFastBlockMs == 0)
                throw new InvalidOperationException("publication count and timestamp were not updated together");

            Directory.CreateDirectory(mirrorPath + ".tmp");
            await manager.AddPeerAsync("127.0.0.1:2");
            await manager.RemovePeerAsync(peer);
            cts.Cancel();
            await run;
            var staleMirror = JsonSerializer.Deserialize<string[]>(await File.ReadAllTextAsync(mirrorPath))!;
            if (!staleMirror.Contains(peer))
                throw new InvalidOperationException("mirror-write failure injection did not leave the expected stale file");
            using var restartCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var restarted = new P2pFastPeerManager(cfg, CreateEngine(cfg, rpc), rpc);
            var restart = restarted.RunAsync(restartCts.Token);
            try
            {
                var restored = await restarted.GetPeersAsync();
                if (restored.Count != 1 || restored[0].Peer != "127.0.0.1:2" ||
                    !(await restarted.GetAutoStatusAsync()).BlacklistedPeerSample.Contains(peer))
                    throw new InvalidOperationException("stale export mirror resurrected a removed peer or lost a committed addition");
            }
            finally { restartCts.Cancel(); await restart; }
            Console.WriteLine("PASS add/delete/timeout/settings write-failure rollback, fresh-record recheck, and stale-mirror restart");
        }
        finally { cts.Cancel(); await run; Directory.Delete(root, recursive: true); }
    }

    private static async Task RunDeferredPromotionCheckAsync()
    {
        var root = Path.Combine(Path.GetTempPath(), "solo-p2p-deferred-promotion-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(root);
        var cfg = CreateConfig(root, "regtest");
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var fixedPeers = Enumerable.Range(2, 128).Select(i => $"127.0.0.{i}:1").ToArray();
        var winner = "127.0.0.200:1";
        var state = new PersistedAutoPeerState(new(false, 30, 24), [], [new(winner, 5, now, now)])
        {
            FixedPeers = fixedPeers,
            FixedPeerHistory = fixedPeers.Select(peer => new PersistedFixedPeerRecord(peer, 0, 0, now)).ToArray()
        };
        await File.WriteAllTextAsync(Path.Combine(root, "p2p-fast-auto.json"), JsonSerializer.Serialize(state, AppConfig.JsonOptions()));
        using var rpc = new BitcoinRpcClient("http://127.0.0.1:1", "unused", "unused");
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var manager = new P2pFastPeerManager(cfg, CreateEngine(cfg, rpc), rpc);
        var run = manager.RunAsync(cts.Token);
        try
        {
            if ((await manager.GetPeersAsync()).Count != 128)
                throw new InvalidOperationException("a deferred winner exceeded the fixed-peer limit");
            await manager.RemovePeerAsync(fixedPeers[0]);
            await WaitForAsync(async () =>
            {
                var peers = await manager.GetPeersAsync();
                return peers.Count == 128 && peers.Any(p => p.Peer == winner && p.IsManaged && p.FastBlockCount == 5);
            }, "a saved winner was lost after a fixed-peer slot became available with discovery disabled");
            Console.WriteLine("PASS fixed-pool capacity and deferred winner promotion without discovery");
        }
        finally { cts.Cancel(); await run; Directory.Delete(root, recursive: true); }
    }

    private static async Task RunShutdownRaceChecksAsync()
    {
        var root = Path.Combine(Path.GetTempPath(), "solo-p2p-shutdown-race-" + Guid.NewGuid().ToString("N"));
        await using var peer = new LoopbackPeer();
        await using var finalPeer = new LoopbackPeer();
        var cfg = CreateConfig(root);
        using var rpc = new BitcoinRpcClient("http://127.0.0.1:1", "unused", "unused");
        var engine = CreateEngine(cfg, rpc);
        var manager = new P2pFastPeerManager(cfg, engine, rpc, _ => Task.FromResult(new List<AutoPeerCandidate>
        {
            new(peer.Endpoint, null, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 1),
            new(finalPeer.Endpoint, null, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), 1)
        }));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var run = manager.RunAsync(cts.Token);
        try
        {
            await WaitForAsync(async () => (await manager.GetPeersAsync()).Count(p => p.IsAuto && p.State == "connected") == 2,
                "shutdown test peer did not connect");
            var publishMany = Task.WhenAll(Enumerable.Range(0, 64).Select(_ => Task.Run(() => Publish(engine, peer.Endpoint))));
            var snapshots = Task.Run(async () =>
            {
                for (var i = 0; i < 64; i++)
                {
                    var snapshot = await manager.GetPeersAsync();
                    var entries = snapshot.Where(p => p.Peer == peer.Endpoint).ToArray();
                    if (entries.Length != 1 || (entries[0].FastBlockCount > 0 && entries[0].LastFastBlockMs == 0))
                        throw new InvalidOperationException("concurrent promotion exposed duplicate/missing peers or split activity fields");
                    await Task.Yield();
                }
            });
            await Task.WhenAll(publishMany, snapshots);
            await WaitForAsync(async () => (await manager.GetPeersAsync()).Any(p =>
                p.Peer == peer.Endpoint && p.IsManaged && p.FastBlockCount == 64), "concurrent fast-block records were lost during promotion");
            var gate = (SemaphoreSlim)typeof(P2pFastPeerManager).GetField("_mutationGate",
                BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
            Task disabled;
            Task enabled;
            await gate.WaitAsync();
            try
            {
                disabled = manager.UpdateAutoSettingsAsync(new(false, 30, 24));
                enabled = manager.UpdateAutoSettingsAsync(new(true, 30, 24));
            }
            finally { gate.Release(); }
            await Task.WhenAll(disabled, enabled);
            if (!(await manager.GetAutoStatusAsync()).Settings.Enabled)
                throw new InvalidOperationException("concurrent settings requests restored an older discovery flag");
            await WaitForAsync(async () => (await manager.GetPeersAsync()).Any(p =>
                p.Peer == finalPeer.Endpoint && p.IsAuto && p.State == "connected"), "newer enabled settings lost their automatic peer pool");
            Task queuedAdd;
            await gate.WaitAsync();
            try
            {
                Publish(engine, finalPeer.Endpoint);
                queuedAdd = manager.AddPeerAsync("127.0.0.1:2");
                cts.Cancel();
            }
            finally { gate.Release(); }
            try { await queuedAdd; throw new InvalidOperationException("queued modification survived manager shutdown"); }
            catch (InvalidOperationException ex) when (ex.Message.Contains("stopping", StringComparison.Ordinal)) { }
            await run.WaitAsync(TimeSpan.FromSeconds(10));
            var state = JsonSerializer.Deserialize<PersistedAutoPeerState>(
                await File.ReadAllTextAsync(Path.Combine(root, "p2p-fast-auto.json")), AppConfig.JsonOptions())!;
            if (state.FixedPeers?.Contains(finalPeer.Endpoint) != true || state.FixedPeers.Contains("127.0.0.1:2") ||
                state.FixedPeerHistory?.Single(p => p.Peer == finalPeer.Endpoint).FastBlockCount != 1 ||
                state.FixedPeerHistory?.Single(p => p.Peer == peer.Endpoint).FastBlockCount != 64 ||
                typeof(TemplateEngine).GetField("P2pFastBlockPublished", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(engine) != null)
                throw new InvalidOperationException("shutdown lost a queued winner, committed a late edit, or retained its publication subscription");
            using var restartCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var restarted = new P2pFastPeerManager(cfg, engine, rpc, _ => Task.FromResult(new List<AutoPeerCandidate>()));
            var restart = restarted.RunAsync(restartCts.Token);
            try
            {
                var restored = await restarted.GetPeersAsync();
                if (restored.Count != 2 || restored.Any(p => !p.IsManaged) ||
                    !restored.Any(p => p.Peer == finalPeer.Endpoint && p.FastBlockCount == 1) ||
                    !restored.Any(p => p.Peer == peer.Endpoint && p.FastBlockCount == 64))
                    throw new InvalidOperationException("a winner published at shutdown was not restored as fixed");
            }
            finally { restartCts.Cancel(); await restart; }
            Console.WriteLine("PASS concurrent publication/snapshot promotion, settings ordering, shutdown/queued-edit race, final promotion, and event unsubscription");
        }
        finally { cts.Cancel(); await run; Directory.Delete(root, recursive: true); }
    }

    private sealed class LoopbackPeer : IAsyncDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _cts = new();
        private readonly ConcurrentDictionary<TcpClient, byte> _sessions = new();
        private readonly List<Task> _handlers = [];
        private readonly Task _accept;
        private int _connections;

        public LoopbackPeer()
        {
            _listener.Start();
            Endpoint = $"127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";
            _accept = AcceptAsync();
        }

        public string Endpoint { get; }
        public int Connections => Volatile.Read(ref _connections);

        public void DisconnectSessions()
        {
            foreach (var client in _sessions.Keys)
                client.Dispose();
        }

        private async Task AcceptAsync()
        {
            while (!_cts.IsCancellationRequested)
            {
                var client = await _listener.AcceptTcpClientAsync(_cts.Token);
                Interlocked.Increment(ref _connections);
                _handlers.Add(ServeAsync(client));
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            using (client)
            {
                try
                {
                    var stream = client.GetStream();
                    if (await ReadCommandAsync(stream) != "version")
                        throw new InvalidDataException("lifecycle peer expected version");
                    await SendAsync(stream, "version", P2pFastPeer.BuildVersionPayload(
                        (IPEndPoint)client.Client.RemoteEndPoint!, 100));
                    if (await ReadCommandAsync(stream) != "verack")
                        throw new InvalidDataException("lifecycle peer expected verack");
                    await SendAsync(stream, "verack", []);
                    if (await ReadCommandAsync(stream) != "sendcmpct" || await ReadCommandAsync(stream) != "sendheaders")
                        throw new InvalidDataException("lifecycle peer did not negotiate fast announcements");
                    _sessions.TryAdd(client, 0);
                    while (!_cts.IsCancellationRequested)
                        await ReadCommandAsync(stream);
                }
                catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException or ObjectDisposedException) { }
                finally { _sessions.TryRemove(client, out _); }
            }
        }

        private async Task<string> ReadCommandAsync(NetworkStream stream)
        {
            var header = new byte[24];
            await stream.ReadExactlyAsync(header, _cts.Token);
            var length = BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan(16));
            if (length > 4096)
                throw new InvalidDataException("oversized lifecycle peer frame");
            await stream.ReadExactlyAsync(new byte[(int)length], _cts.Token);
            return Encoding.ASCII.GetString(header, 4, 12).TrimEnd('\0');
        }

        private async Task SendAsync(NetworkStream stream, string command, byte[] payload)
        {
            var frame = new byte[24 + payload.Length];
            BinaryPrimitives.WriteUInt32LittleEndian(frame, 0xd9b4bef9);
            Encoding.ASCII.GetBytes(command).CopyTo(frame, 4);
            BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(16), (uint)payload.Length);
            BitcoinEncoding.DoubleSha256(payload).AsSpan(0, 4).CopyTo(frame.AsSpan(20, 4));
            payload.CopyTo(frame, 24);
            await stream.WriteAsync(frame, _cts.Token);
        }

        public async ValueTask DisposeAsync()
        {
            _cts.Cancel();
            _listener.Stop();
            try { await _accept; }
            catch (OperationCanceledException) { }
            await Task.WhenAll(_handlers);
            _cts.Dispose();
        }
    }
}
