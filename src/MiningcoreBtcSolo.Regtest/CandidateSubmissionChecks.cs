using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text.Json;
using System.Threading.Channels;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Share;
using MiningcoreBtcSolo.Stratum;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using MiningcoreBtcSolo.Util;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class CandidateSubmissionChecks
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);
    private static readonly MethodInfo PublishJob = typeof(TemplateEngine).GetMethod(
        "PublishJob", BindingFlags.Instance | BindingFlags.NonPublic)!;
    private static readonly FieldInfo TipMismatch = typeof(TemplateEngine).GetField(
        "_chainTipMismatch", BindingFlags.Instance | BindingFlags.NonPublic)!;

    public static async Task RunAsync()
    {
        var checks = new (string Name, Func<Task> Check)[]
        {
            ("retired GBT rejects ordinary shares but submits its block", test_retired_work_after_share_grace_submits_only_network_candidates),
            ("suspended GBT submits its already-issued block", test_known_work_when_tip_mismatches_submits_only_network_candidates),
            ("retained candidate survives non-clean assignment holes", test_old_candidate_when_nonclean_jobs_exceed_assignment_capacity_stays_submittable)
        };
        var failures = new List<string>();
        foreach (var (name, check) in checks)
        {
            try
            {
                await check();
                Console.WriteLine($"PASS candidate submission: {name}");
            }
            catch (Exception ex)
            {
                failures.Add(name);
                Console.WriteLine($"FAIL candidate submission: {name}: {ex.Message}");
            }
        }
        if (failures.Count > 0)
            throw new InvalidOperationException($"Candidate submission checks failed ({failures.Count}/{checks.Length}): {string.Join(", ", failures)}");
    }

    private static async Task test_retired_work_after_share_grace_submits_only_network_candidates()
    {
        await using var fixture = new Fixture();
        using var miner = new StratumMinerClient();
        var issued = await fixture.ConnectMinerAsync(miner);
        var ordinary = FindShare(fixture.Initial, issued.Prefix, issued.Extranonce2, block: false);
        if (!await SubmitAsync(miner, issued.Work, fixture.Initial, issued.Extranonce2, ordinary.Nonce))
            throw new InvalidOperationException("current ordinary share was not accepted before retirement");

        var replacement = fixture.Publish(clean: true);
        await miner.WaitForJobAsync(job => job.JobId == replacement.JobId, Timeout);
        fixture.Engine.MarkCleanBroadcastComplete(replacement.Epoch);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(fixture.Config.Stratum.LateShareGraceMs + 1));
        fixture.Engine.ReclaimRetiredJobs();

        await AssertStaleAsync(miner, issued.Work, fixture.Initial, issued.Extranonce2, ordinary.Nonce);
        await AssertCandidateSavedAsync(fixture, miner, issued);
    }

    private static async Task test_known_work_when_tip_mismatches_submits_only_network_candidates()
    {
        await using var fixture = new Fixture();
        using var miner = new StratumMinerClient();
        var issued = await fixture.ConnectMinerAsync(miner);
        TipMismatch.SetValue(fixture.Engine, 1);
        if (fixture.Engine.TryUseActiveMiningJob(_ => { }))
            throw new InvalidOperationException("suspended engine exposed new mining work");
        var ordinary = FindShare(fixture.Initial, issued.Prefix, issued.Extranonce2, block: false);
        await AssertStaleAsync(miner, issued.Work, fixture.Initial, issued.Extranonce2, ordinary.Nonce);
        await AssertCandidateSavedAsync(fixture, miner, issued);
    }

    private static async Task test_old_candidate_when_nonclean_jobs_exceed_assignment_capacity_stays_submittable()
    {
        await using var fixture = new Fixture();
        using var miner = new StratumMinerClient();
        var issued = await fixture.ConnectMinerAsync(miner);
        var replacement = fixture.Publish(clean: true);
        await miner.WaitForJobAsync(job => job.JobId == replacement.JobId, Timeout);
        fixture.Engine.MarkCleanBroadcastComplete(replacement.Epoch);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(fixture.Config.Stratum.LateShareGraceMs + 1));
        fixture.Engine.ReclaimRetiredJobs();

        // Observe every notification so latest-wins coalescing cannot hide assignment growth.
        // The old retired candidate pins the minimum epoch while newer obsolete jobs form holes.
        for (var i = 0; i < WorkAssignmentTracker.Capacity + 16; i++)
        {
            var job = fixture.Publish(clean: false);
            try
            {
                await miner.WaitForJobAsync(work => work.JobId == job.JobId, Timeout);
            }
            catch (Exception ex) when (ex is OperationCanceledException or TimeoutException)
            {
                throw new InvalidOperationException($"miner lost its work stream after non-clean revision {i + 1}", ex);
            }
        }

        await AssertCandidateSavedAsync(fixture, miner, issued);
    }

    private static async Task AssertCandidateSavedAsync(Fixture fixture, StratumMinerClient miner, IssuedWork issued)
    {
        var found = FindShare(fixture.Initial, issued.Prefix, issued.Extranonce2, block: true);
        if (!await SubmitAsync(miner, issued.Work, fixture.Initial, issued.Extranonce2, found.Nonce))
            throw new InvalidOperationException("retained network candidate was rejected");
        var submitted = await fixture.Submissions.Reader.ReadAsync().AsTask().WaitAsync(Timeout);
        if (!string.Equals(submitted, found.Result.BlockHex, StringComparison.Ordinal))
            throw new InvalidOperationException("submit queue sent bytes from a replacement job instead of the issued candidate");
        var path = Path.Combine(fixture.Queue.PendingDir, found.Result.Hash.ToHex() + ".json");
        if (!File.Exists(path))
            throw new InvalidOperationException("candidate was acknowledged without its pending recovery file");
        using var saved = JsonDocument.Parse(await File.ReadAllTextAsync(path));
        if (!string.Equals(saved.RootElement.GetProperty("hash").GetString(), found.Result.Hash.ToHex(), StringComparison.Ordinal))
            throw new InvalidOperationException("saved pending file identifies another candidate");
    }

    private static Task<bool> SubmitAsync(
        StratumMinerClient miner, StratumJob work, JobTemplate job, byte[] extranonce2, uint nonce) =>
        miner.SubmitAsync("candidate-test", work.JobId, Hex.Encode(extranonce2), job.NtimeHex, nonce.ToString("x8"))
            .WaitAsync(Timeout);

    private static async Task AssertStaleAsync(
        StratumMinerClient miner, StratumJob work, JobTemplate job, byte[] extranonce2, uint nonce)
    {
        var error = await miner.SubmitExpectErrorAsync(
            "candidate-test", work.JobId, Hex.Encode(extranonce2), job.NtimeHex, nonce.ToString("x8"))
            .WaitAsync(Timeout);
        if (!error.Contains("Stale job", StringComparison.Ordinal))
            throw new InvalidOperationException($"ordinary share did not receive the stale-job response: {error}");
    }

    private static (uint Nonce, ShareResult Result) FindShare(
        JobTemplate job, byte[] prefix, byte[] extranonce2, bool block)
    {
        var shareTarget = BitcoinEncoding.DiffToShareTargetLe(1e-12);
        for (uint nonce = 0; nonce < 4096; nonce++)
        {
            var result = ShareValidator.Validate(
                job, prefix, extranonce2, job.Ntime, nonce, job.Version, shareTarget);
            if (result.Accepted && result.IsBlock == block)
                return (nonce, result);
        }
        throw new InvalidOperationException($"could not construct a regtest {(block ? "block" : "ordinary share")}");
    }

    private sealed record IssuedWork(StratumJob Work, byte[] Prefix, byte[] Extranonce2);

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("solo-candidate-submit-");
        private readonly HttpListener _listener = new();
        private readonly CancellationTokenSource _stop = new();
        private readonly BitcoinRpcClient _rpc;
        private readonly JobBuilder _builder;
        private readonly Task _rpcServer;
        private readonly Task _stratum;
        private uint _nextTime = (uint)DateTimeOffset.UtcNow.ToUnixTimeSeconds();

        public Fixture()
        {
            var url = $"http://127.0.0.1:{FreePort()}/";
            _listener.Prefixes.Add(url);
            _listener.Start();
            Config = new AppConfig
            {
                NetworkName = "regtest",
                Bitcoind = new BitcoindConfig { RpcUrl = url, RpcUser = "fixture", RpcPassword = "fixture" },
                Coinbase = new CoinbaseConfig
                {
                    Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString()
                },
                Difficulty = new DifficultyConfig { Min = 1e-12, Default = 1e-12, Max = 1e-9 },
                Stratum = new StratumConfig { ListenPort = FreePort(), LateShareGraceMs = 50 },
                Runtime = new RuntimeConfig { DataDir = _root.FullName, BlockCandidateRetentionSecs = 60 }
            };
            Config.Validate();
            _rpc = new BitcoinRpcClient(url, "fixture", "fixture");
            var metrics = new MetricsStore();
            Queue = new BlockSubmitQueue(Config, _rpc, metrics);
            Engine = new TemplateEngine(Config, _rpc, metrics, Queue, Clock);
            _builder = new JobBuilder(Config);
            Queue.StartAsync(_stop.Token).GetAwaiter().GetResult();
            _rpcServer = ServeRpcAsync();
            Initial = Publish(clean: false);
            _stratum = new StratumServer(Config, Engine, metrics, Clock).RunAsync(_stop.Token);
        }

        public AppConfig Config { get; }
        public ManualClock Clock { get; } = new();
        public TemplateEngine Engine { get; }
        public BlockSubmitQueue Queue { get; }
        public JobTemplate Initial { get; }
        public Channel<string> Submissions { get; } = Channel.CreateUnbounded<string>();

        public JobTemplate Publish(bool clean)
        {
            var job = _builder.FromGbt(new GbtResponse
            {
                Height = 101, PreviousBlockhash = new string((char)97, 64), Version = 0x20000000,
                // Distinct scalar identities model actual non-identical GBT revisions.
                CoinbaseValue = 5_000_000_000, CurTime = ++_nextTime,
                Bits = "207fffff", Target = Hex.Encode(Hex.ReverseCopy(BitcoinEncoding.CompactTargetToLe(0x207fffff)))
            }, TemplateSource.Longpoll);
            PublishJob.Invoke(Engine, [job, clean, true]);
            return job;
        }

        public async Task<IssuedWork> ConnectMinerAsync(StratumMinerClient miner)
        {
            await miner.ConnectAsync(Config.Stratum.ListenAddr, Config.Stratum.ListenPort).WaitAsync(Timeout);
            var (en1, size) = await miner.SubscribeAsync("candidate-retention/1").WaitAsync(Timeout);
            await miner.AuthorizeAsync("candidate-test", "x").WaitAsync(Timeout);
            var work = await miner.WaitForJobAsync(job => job.JobId == Initial.JobId, Timeout);
            return new IssuedWork(work, Initial.Coinbase1.Concat(Hex.Decode(en1)).ToArray(), new byte[size]);
        }

        private async Task ServeRpcAsync()
        {
            while (_listener.IsListening)
            {
                var context = await _listener.GetContextAsync();
                using var request = await JsonDocument.ParseAsync(context.Request.InputStream, cancellationToken: _stop.Token);
                if (request.RootElement.GetProperty("method").GetString() != "submitblock")
                    throw new InvalidOperationException("candidate fixture received an unexpected RPC method");
                var block = request.RootElement.GetProperty("params")[0].GetString()!;
                var response = JsonSerializer.SerializeToUtf8Bytes(new
                {
                    result = "prev-blk-not-found", error = (object?)null, id = request.RootElement.GetProperty("id")
                });
                context.Response.ContentType = "application/json";
                context.Response.ContentLength64 = response.Length;
                await context.Response.OutputStream.WriteAsync(response, _stop.Token);
                context.Response.Close();
                Submissions.Writer.TryWrite(block);
            }
        }

        public async ValueTask DisposeAsync()
        {
            _stop.Cancel();
            try
            {
                await _stratum.WaitAsync(Timeout);
                await Queue.StopAsync(TimeSpan.Zero).WaitAsync(Timeout);
                await Engine.StopAsync().WaitAsync(Timeout);
            }
            finally
            {
                _listener.Close();
                try { await _rpcServer.WaitAsync(Timeout); }
                catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException or OperationCanceledException) { }
                _rpc.Dispose();
                _stop.Dispose();
                _root.Delete(recursive: true);
            }
        }
    }

    private sealed class ManualClock : TimeProvider
    {
        private readonly DateTimeOffset _origin = DateTimeOffset.UtcNow;
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override DateTimeOffset GetUtcNow() => _origin.AddTicks(Interlocked.Read(ref _ticks));
        public override long GetTimestamp() => Interlocked.Read(ref _ticks);
        public void Advance(TimeSpan elapsed) => Interlocked.Add(ref _ticks, elapsed.Ticks);
    }

    private static int FreePort()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        return ((IPEndPoint)probe.LocalEndpoint).Port;
    }
}
