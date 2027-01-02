using System.Net;
using System.Net.Sockets;
using System.Reflection;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Stratum;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class StratumTimingChecks
{
    private static readonly MethodInfo Retarget = typeof(StratumServer).GetMethod(
        "RetargetLockedAsync", BindingFlags.Instance | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException("Stratum retarget entry point was not found");

    public static async Task RunAsync()
    {
        await test_vardiff_when_utc_moves_backward_lowers_after_elapsed_window();
        await test_vardiff_when_utc_moves_forward_keeps_unfinished_window();
        await test_vardiff_when_elapsed_reaches_boundary_lowers_once();
        await test_vardiff_when_utc_moves_backward_preserves_weighted_burst();
        await test_vardiff_when_window_resets_waits_for_new_elapsed_window();
        Console.WriteLine("PASS Stratum VarDiff monotonic timing checks (5 cases)");
    }

    private static Task test_vardiff_when_utc_moves_backward_lowers_after_elapsed_window() =>
        WithSessionAsync(async (server, session, clock) =>
        {
            clock.JumpUtc(TimeSpan.FromHours(-1));
            clock.Advance(TimeSpan.FromSeconds(30));
            await RetargetAsync(server, session);
            ExpectPending(session, 512, "UTC rollback postponed an elapsed zero-share window");
        });

    private static Task test_vardiff_when_utc_moves_forward_keeps_unfinished_window() =>
        WithSessionAsync(async (server, session, clock) =>
        {
            clock.JumpUtc(TimeSpan.FromHours(1));
            await RetargetAsync(server, session);
            ExpectNoPending(session, "UTC jump consumed a window without elapsed time");
        });

    private static Task test_vardiff_when_elapsed_reaches_boundary_lowers_once() =>
        WithSessionAsync(async (server, session, clock) =>
        {
            clock.Advance(TimeSpan.FromSeconds(30) - TimeSpan.FromTicks(1));
            await RetargetAsync(server, session);
            ExpectNoPending(session, "zero-share retarget fired before the elapsed boundary");
            clock.Advance(TimeSpan.FromTicks(1));
            await RetargetAsync(server, session);
            ExpectPending(session, 512, "zero-share retarget missed the elapsed boundary");

            clock.Advance(TimeSpan.FromSeconds(30));
            await RetargetAsync(server, session);
            ExpectPending(session, 512, "an unapplied pending decision compounded");
            if (session.Difficulty != 1024)
                throw new InvalidOperationException("retarget changed advertised difficulty before a public job");
        });

    private static Task test_vardiff_when_utc_moves_backward_preserves_weighted_burst() =>
        WithSessionAsync(async (server, session, clock) =>
        {
            session.ResetDifficulty(32, clock.GetUtcNow());
            for (var i = 0; i < 8; i++)
                session.RecordAcceptedShare(creditDifficulty: 1, actualDifficulty: 1);
            clock.JumpUtc(TimeSpan.FromHours(-1));
            clock.Advance(TimeSpan.FromSeconds(0.8));
            await RetargetAsync(server, session, allowBurst: true);
            ExpectPending(session, 50, "UTC rollback changed the old-assignment weighted burst estimate");
        });

    private static Task test_vardiff_when_window_resets_waits_for_new_elapsed_window() =>
        WithSessionAsync(async (server, session, clock) =>
        {
            // Six shares at five seconds per share leave difficulty unchanged but
            // still close the first window. The next silent window starts here.
            for (var i = 0; i < 6; i++)
                session.RecordAcceptedShare(creditDifficulty: 1024, actualDifficulty: 1024);
            clock.Advance(TimeSpan.FromSeconds(30));
            await RetargetAsync(server, session);
            ExpectNoPending(session, "stable accepted work changed difficulty");

            clock.JumpUtc(TimeSpan.FromHours(-1));
            clock.Advance(TimeSpan.FromSeconds(30) - TimeSpan.FromTicks(1));
            await RetargetAsync(server, session);
            ExpectNoPending(session, "the new window retained the previous elapsed start");
            clock.Advance(TimeSpan.FromTicks(1));
            await RetargetAsync(server, session);
            ExpectPending(session, 512, "a reset window did not expire after thirty elapsed seconds");
        });

    private static async Task RetargetAsync(
        StratumServer server, ClientSession session, bool allowBurst = false)
    {
        await session.VarDiffLock.WaitAsync();
        try
        {
            await (Task)Retarget.Invoke(server, [session, allowBurst])!;
        }
        finally
        {
            session.VarDiffLock.Release();
        }
    }

    private static void ExpectPending(ClientSession session, double expected, string failure)
    {
        if (session.PendingDifficulty is not { } actual || Math.Abs(actual - expected) > 1e-9)
            throw new InvalidOperationException(
                $"{failure}: expected pending {expected}, actual {session.PendingDifficulty?.ToString() ?? "none"}");
    }

    private static void ExpectNoPending(ClientSession session, string failure)
    {
        if (session.PendingDifficulty.HasValue)
            throw new InvalidOperationException($"{failure}: pending {session.PendingDifficulty}");
    }

    private static async Task WithSessionAsync(
        Func<StratumServer, ClientSession, ManualTimeProvider, Task> check)
    {
        var root = Directory.CreateTempSubdirectory("solo-vardiff-clock-");
        try
        {
            var cfg = new AppConfig
            {
                NetworkName = "regtest",
                Bitcoind = new BitcoindConfig
                {
                    RpcUrl = "http://127.0.0.1:1",
                    RpcUser = "unused",
                    RpcPassword = "unused"
                },
                Coinbase = new CoinbaseConfig
                {
                    Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString()
                },
                Difficulty = new DifficultyConfig { Min = 1, Max = 1_000_000, Default = 1024 },
                Runtime = new RuntimeConfig { DataDir = root.FullName }
            };
            cfg.Validate();
            var clock = new ManualTimeProvider();
            var metrics = new MetricsStore();
            using var rpc = new BitcoinRpcClient(cfg.Bitcoind.RpcUrl, "unused", "unused");
            var queue = new BlockSubmitQueue(cfg, rpc, metrics);
            var engine = new TemplateEngine(cfg, rpc, metrics, queue);
            var server = new StratumServer(cfg, engine, metrics, clock);

            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            using var miner = new TcpClient();
            var connect = miner.ConnectAsync(IPAddress.Loopback, ((IPEndPoint)listener.LocalEndpoint).Port);
            using var accepted = await listener.AcceptTcpClientAsync();
            await connect;
            using var session = new ClientSession(accepted, cfg, metrics, clock);
            session.ResetDifficulty(1024, clock.GetUtcNow());
            try
            {
                await check(server, session, clock);
            }
            finally
            {
                await session.StopWriterAsync();
                await queue.StopAsync(TimeSpan.Zero);
            }
        }
        finally
        {
            root.Delete(recursive: true);
        }
    }

    private sealed class ManualTimeProvider : TimeProvider
    {
        private DateTimeOffset _utcNow = new(2027, 1, 2, 0, 0, 0, TimeSpan.Zero);
        private long _timestamp;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override DateTimeOffset GetUtcNow() => _utcNow;
        public override long GetTimestamp() => _timestamp;

        public void Advance(TimeSpan elapsed)
        {
            _timestamp = checked(_timestamp + elapsed.Ticks);
            _utcNow += elapsed;
        }

        public void JumpUtc(TimeSpan delta) => _utcNow += delta;
    }
}
