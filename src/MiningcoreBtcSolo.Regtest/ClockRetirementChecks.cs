using System.Collections.Concurrent;
using System.Diagnostics;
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

internal static class ClockRetirementChecks
{
    private static readonly MethodInfo Publish = Method(typeof(TemplateEngine), "PublishJob");
    private static readonly MethodInfo TrackBroadcast = Method(typeof(StratumServer), "TrackCleanBroadcast");
    private static readonly MethodInfo RetirementLoop = Method(typeof(StratumServer), "JobRetirementLoop");
    private static readonly FieldInfo Clients = Field(typeof(StratumServer), "_clients");
    private static readonly FieldInfo LastPrunedEpoch = Field(typeof(StratumServer), "_lastPrunedMinimumEpoch");

    public static async Task RunAsync()
    {
        var cases = new (string Name, Func<Fixture, Task> Check)[]
        {
            ("normal grace survives UTC forward jump", test_normal_grace_when_utc_jumps_forward_keeps_work),
            ("normal grace expires after UTC rollback", test_normal_grace_when_utc_rolls_back_expires_at_boundary),
            ("hard age survives UTC forward jump", test_hard_age_when_utc_jumps_forward_keeps_work),
            ("hard age expires after UTC rollback", test_hard_age_when_utc_rolls_back_expires_at_boundary),
            ("fast share grace never resurrects", test_fast_share_grace_when_utc_rolls_back_stays_block_only),
            ("fast candidate survives UTC forward jump", test_fast_candidate_when_utc_jumps_forward_stays_block_only),
            ("same-parent fast grace starts at delivery", test_fast_same_parent_when_delivery_is_delayed_starts_grace_at_delivery),
            ("tombstone survives UTC forward jump", test_tombstone_when_utc_jumps_forward_keeps_expired_status),
            ("tombstone expires after UTC rollback", test_tombstone_when_utc_rolls_back_expires_at_boundary),
            ("explicit UTC overload advances requested time", test_explicit_utc_reclaim_when_given_future_time_preserves_contract),
            ("saved UTC completion stays at the same instant", test_explicit_utc_completion_when_reused_after_clock_jump_keeps_exact_grace),
            ("saved UTC reclaim remains a no-op", test_explicit_utc_reclaim_when_reused_after_clock_rollback_keeps_tombstone),
            ("UTC jump before publication preserves explicit reclaim", test_explicit_utc_reclaim_when_clock_jumps_before_publication_keeps_new_work),
            ("explicit future reclaim keeps its mapped tombstone deadline", test_explicit_future_reclaim_when_internal_time_advances_keeps_mapped_tombstone),
            ("explicit past completion expires on internal elapsed time", test_explicit_past_completion_when_internal_reclaim_runs_uses_event_age),
            ("later clean does not reset earlier grace", test_clean_epochs_when_completed_out_of_order_keep_first_completion),
            ("empty clean broadcast completes before grace", test_clean_broadcast_when_no_recipients_starts_elapsed_grace),
            ("clean timeout survives UTC forward jump", f => test_clean_timeout_when_utc_jumps_obeys_elapsed_boundary(f, rollback: false)),
            ("clean timeout expires after UTC rollback", f => test_clean_timeout_when_utc_jumps_obeys_elapsed_boundary(f, rollback: true))
        };
        var failures = new List<string>();
        foreach (var (name, check) in cases)
        {
            await using var fixture = new Fixture();
            try
            {
                await check(fixture);
                Console.WriteLine($"PASS clock retirement: {name}");
            }
            catch (Exception ex)
            {
                failures.Add(name);
                Console.WriteLine($"FAIL clock retirement: {name}: {ex.Message}");
            }
        }
        if (failures.Count > 0)
            throw new InvalidOperationException($"Clock retirement checks failed ({failures.Count}/{cases.Length}): {string.Join(", ", failures)}");
        Console.WriteLine($"PASS monotonic clean broadcast and retirement checks ({cases.Length} cases)");
    }

    private static Task test_normal_grace_when_utc_jumps_forward_keeps_work(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        f.Complete(current);
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "UTC jump consumed an unfinished late-share grace");
        f.Clock.Advance(f.Grace);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "late-share grace missed its exact elapsed boundary");
        f.Expect(current, JobLookupStatus.Available, "retirement reclaimed active work");
        return Task.CompletedTask;
    }

    private static Task test_normal_grace_when_utc_rolls_back_expires_at_boundary(Fixture f)
    {
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "late-share grace ended before its elapsed boundary");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "UTC rollback postponed an elapsed late-share grace");
        return Task.CompletedTask;
    }

    private static Task test_hard_age_when_utc_jumps_forward_keeps_work(Fixture f)
    {
        var old = f.AddJob();
        f.AddJob(clean: true);
        f.Clock.JumpUtc(TimeSpan.FromDays(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "UTC jump consumed the undelivered-job hard age");
        return Task.CompletedTask;
    }

    private static Task test_hard_age_when_utc_rolls_back_expires_at_boundary(Fixture f)
    {
        var old = f.AddJob();
        f.AddJob(clean: true);
        f.Clock.JumpUtc(TimeSpan.FromDays(-1));
        f.Clock.Advance(f.MaxAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "UTC rollback postponed the undelivered-job hard age");
        return Task.CompletedTask;
    }

    private static Task test_fast_share_grace_when_utc_rolls_back_stays_block_only(Fixture f)
    {
        var fast = f.AddJob(source: TemplateSource.P2pFast, authoritative: false);
        f.AddJob(clean: true, parent: 'b');
        f.Clock.Advance(f.Grace);
        f.Expect(fast, JobLookupStatus.BlockOnly, "fast work did not enter block-only grace");
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Expect(fast, JobLookupStatus.BlockOnly, "UTC rollback resurrected fast share eligibility");
        return Task.CompletedTask;
    }

    private static Task test_fast_candidate_when_utc_jumps_forward_stays_block_only(Fixture f)
    {
        var fast = f.AddJob(source: TemplateSource.P2pFast, authoritative: false);
        f.AddJob(clean: true, parent: 'b');
        f.Clock.Advance(f.Grace);
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Expect(fast, JobLookupStatus.BlockOnly, "UTC jump prematurely expired a retained fast block candidate");
        f.Clock.Advance(f.MaxAge - f.Grace);
        f.Expect(fast, JobLookupStatus.Expired, "fast candidate survived its exact elapsed hard age");
        return Task.CompletedTask;
    }

    private static Task test_fast_same_parent_when_delivery_is_delayed_starts_grace_at_delivery(Fixture f)
    {
        var fast = f.AddJob(source: TemplateSource.P2pFast, authoritative: false);
        var full = f.AddJob(clean: true);
        f.Clock.Advance(f.Grace + TimeSpan.FromSeconds(1));
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Expect(fast, JobLookupStatus.RetiredWithinGrace, "same-parent fast grace began before clean delivery");
        f.Complete(full);
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Expect(fast, JobLookupStatus.RetiredWithinGrace, "same-parent fast grace ended early");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Expect(fast, JobLookupStatus.BlockOnly, "same-parent fast grace did not end after delivery plus grace");
        return Task.CompletedTask;
    }

    private static Task test_tombstone_when_utc_jumps_forward_keeps_expired_status(Fixture f)
    {
        f.Config.Stratum.LateShareGraceMs = 0;
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Expect(old, JobLookupStatus.Expired, "UTC jump prematurely erased an expired-job tombstone");
        return Task.CompletedTask;
    }

    private static Task test_tombstone_when_utc_rolls_back_expires_at_boundary(Fixture f)
    {
        f.Config.Stratum.LateShareGraceMs = 0;
        var old = f.AddJob();
        f.Complete(f.AddJob(clean: true));
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(f.MaxAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Unknown, "UTC rollback postponed expired-job tombstone removal");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_reclaim_when_given_future_time_preserves_contract(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var future = f.Clock.GetUtcNow() + f.MaxAge + TimeSpan.FromSeconds(1);
        f.Engine.ReclaimRetiredJobs(future);
        f.Expect(old, JobLookupStatus.Expired, "explicit future reclaim stopped advancing the requested time");
        f.Engine.ReclaimRetiredJobs(future + f.MaxAge);
        f.Expect(old, JobLookupStatus.Unknown, "explicit future reclaim did not remove its elapsed tombstone");
        f.Expect(current, JobLookupStatus.Available, "explicit future reclaim removed active work");
        return Task.CompletedTask;
    }

    private static Task test_clean_epochs_when_completed_out_of_order_keep_first_completion(Fixture f)
    {
        var first = f.AddJob();
        var second = f.AddJob(clean: true);
        var third = f.AddJob(clean: true);
        f.Complete(second);
        f.Clock.Advance(TimeSpan.FromSeconds(1));
        f.Complete(third);
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(TimeSpan.FromSeconds(1));
        f.Reclaim();
        f.Expect(first, JobLookupStatus.Expired, "a later clean epoch reset earlier completed grace");
        f.Expect(second, JobLookupStatus.RetiredWithinGrace, "later completed clean grace ended early");
        f.Clock.Advance(TimeSpan.FromSeconds(1));
        f.Reclaim();
        f.Expect(second, JobLookupStatus.Expired, "coalesced clean grace did not expire");
        f.Expect(third, JobLookupStatus.Available, "older clean completion reclaimed current work");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_completion_when_reused_after_clock_jump_keeps_exact_grace(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var completedAt = f.Clock.GetUtcNow();
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        f.Engine.ReclaimRetiredJobs(completedAt + f.Grace - TimeSpan.FromTicks(1));
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "saved UTC completion ended grace before its explicit boundary");
        f.Engine.ReclaimRetiredJobs(completedAt + f.Grace);
        // Reclaiming at an explicit instant already an hour in the past also
        // creates a tombstone whose requested expiry is in the past, as before.
        f.Expect(old, JobLookupStatus.Unknown, "saved UTC completion moved when the wall clock jumped");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_reclaim_when_reused_after_clock_rollback_keeps_tombstone(Fixture f)
    {
        f.Config.Stratum.LateShareGraceMs = 0;
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var completedAt = f.Clock.GetUtcNow();
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        var publications = f.Engine.JobLookupSnapshotPublicationCount;
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Engine.ReclaimRetiredJobs(completedAt);
        f.Expect(old, JobLookupStatus.Expired, "saved UTC reclaim erased a still-live tombstone after clock rollback");
        if (f.Engine.JobLookupSnapshotPublicationCount != publications)
            throw new InvalidOperationException("repeated explicit UTC reclaim republished an unchanged lookup");
        f.Engine.ReclaimRetiredJobs(completedAt + f.MaxAge);
        f.Expect(old, JobLookupStatus.Unknown, "saved UTC reclaim missed its explicit tombstone expiry");
        return Task.CompletedTask;
    }

    private static Task test_explicit_utc_reclaim_when_clock_jumps_before_publication_keeps_new_work(Fixture f)
    {
        f.Clock.JumpUtc(TimeSpan.FromHours(1));
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        f.Engine.ReclaimRetiredJobs(f.Clock.GetUtcNow());
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "explicit current UTC reclaimed newly published work after a clock jump");
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, f.Clock.GetUtcNow());
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "explicit completion used the engine's obsolete UTC origin");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "internal reclaim missed grace started by an explicit completion");
        return Task.CompletedTask;
    }

    private static Task test_explicit_future_reclaim_when_internal_time_advances_keeps_mapped_tombstone(Fixture f)
    {
        var old = f.AddJob();
        f.AddJob(clean: true);
        var future = f.Clock.GetUtcNow() + f.MaxAge + TimeSpan.FromSeconds(1);
        f.Engine.ReclaimRetiredJobs(future);
        f.Clock.Advance(f.MaxAge);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "internal reclaim reinterpreted an explicit future tombstone");
        f.Clock.Advance(f.MaxAge + TimeSpan.FromSeconds(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Unknown, "mapped explicit future tombstone exceeded its elapsed deadline");
        return Task.CompletedTask;
    }

    private static Task test_explicit_past_completion_when_internal_reclaim_runs_uses_event_age(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var completedAt = f.Clock.GetUtcNow();
        f.Clock.Advance(f.Grace);
        f.Engine.MarkCleanBroadcastComplete(current.Epoch, completedAt);
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "internal reclaim ignored an explicitly dated completion's elapsed age");
        return Task.CompletedTask;
    }

    private static async Task test_clean_timeout_when_utc_jumps_obeys_elapsed_boundary(Fixture f, bool rollback)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var miner = new TcpClient();
        var connect = miner.ConnectAsync(IPAddress.Loopback, ((IPEndPoint)listener.LocalEndpoint).Port);
        using var accepted = await listener.AcceptTcpClientAsync();
        await connect;
        using var session = new ClientSession(accepted, f.Config, f.Metrics, f.Clock);
        var server = new StratumServer(f.Config, f.Engine, f.Metrics, f.Clock);
        var clients = (ConcurrentDictionary<Guid, ClientSession>)Clients.GetValue(server)!;
        clients[session.Id] = session;
        TrackBroadcast.Invoke(server, [123L, new[] { session }]);
        f.Clock.JumpUtc(TimeSpan.FromHours(rollback ? -1 : 1));
        var timeout = TimeSpan.FromMilliseconds(f.Config.Stratum.CleanBroadcastTimeoutMs);
        f.Clock.Advance(rollback ? timeout : timeout - TimeSpan.FromTicks(1));
        using var stop = new CancellationTokenSource();
        var loop = (Task)RetirementLoop.Invoke(server, [stop.Token])!;
        try
        {
            await WaitUntilAsync(() => (long)LastPrunedEpoch.GetValue(server)! != long.MinValue);
            var expected = rollback ? 1L : 0L;
            if (Interlocked.Read(ref f.Metrics.CleanBroadcastClientTimeouts) != expected)
                throw new InvalidOperationException(rollback
                    ? "UTC rollback postponed the elapsed clean broadcast timeout"
                    : "UTC jump disconnected a miner before the clean broadcast elapsed deadline");
            if (!rollback)
            {
                f.Clock.Advance(TimeSpan.FromTicks(1));
                await WaitUntilAsync(() => Interlocked.Read(ref f.Metrics.CleanBroadcastClientTimeouts) == 1);
            }
        }
        finally
        {
            stop.Cancel();
            await loop.WaitAsync(TimeSpan.FromSeconds(5));
            await session.StopWriterAsync();
        }
    }

    private static Task test_clean_broadcast_when_no_recipients_starts_elapsed_grace(Fixture f)
    {
        var old = f.AddJob();
        var current = f.AddJob(clean: true);
        var server = new StratumServer(f.Config, f.Engine, f.Metrics, f.Clock);
        TrackBroadcast.Invoke(server, [current.Epoch, Array.Empty<ClientSession>()]);
        f.Clock.JumpUtc(TimeSpan.FromHours(-1));
        f.Clock.Advance(f.Grace - TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.RetiredWithinGrace, "zero-recipient clean broadcast skipped late-share grace");
        f.Clock.Advance(TimeSpan.FromTicks(1));
        f.Reclaim();
        f.Expect(old, JobLookupStatus.Expired, "zero-recipient clean broadcast did not complete its barrier");
        if (f.Metrics.CleanBroadcasts != 1 || f.Metrics.CleanBroadcastClientTimeouts != 0)
            throw new InvalidOperationException("zero-recipient clean broadcast changed timeout metrics");
        return Task.CompletedTask;
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var wait = Stopwatch.StartNew();
        while (!condition())
        {
            if (wait.Elapsed > TimeSpan.FromSeconds(5))
                throw new TimeoutException("clock retirement observation did not arrive");
            await Task.Delay(5);
        }
    }

    private static MethodInfo Method(Type type, string name) =>
        type.GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException($"{type.Name}.{name} was not found");

    private static FieldInfo Field(Type type, string name) =>
        type.GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)
        ?? throw new InvalidOperationException($"{type.Name}.{name} was not found");

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("solo-retirement-clock-");
        private readonly BitcoinRpcClient _rpc;
        private readonly BlockSubmitQueue _queue;
        private ulong _jobKey;

        public Fixture()
        {
            Config = new AppConfig
            {
                NetworkName = "regtest",
                Bitcoind = new BitcoindConfig { RpcUrl = "http://127.0.0.1:1", RpcUser = "unused", RpcPassword = "unused" },
                Coinbase = new CoinbaseConfig
                {
                    Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString()
                },
                Runtime = new RuntimeConfig { DataDir = _root.FullName }
            };
            Config.Validate();
            _rpc = new BitcoinRpcClient(Config.Bitcoind.RpcUrl, "unused", "unused");
            _queue = new BlockSubmitQueue(Config, _rpc, Metrics);
            Engine = new TemplateEngine(Config, _rpc, Metrics, _queue, Clock);
        }

        public AppConfig Config { get; }
        public ManualClock Clock { get; } = new();
        public MetricsStore Metrics { get; } = new();
        public TemplateEngine Engine { get; }
        public TimeSpan Grace => TimeSpan.FromMilliseconds(Config.Stratum.LateShareGraceMs);
        public TimeSpan MaxAge => TimeSpan.FromSeconds(Config.Runtime.RetiredJobMaxAgeSecs);

        public JobTemplate AddJob(bool clean = false, TemplateSource source = TemplateSource.Longpoll,
            bool authoritative = true, char parent = 'a')
        {
            var key = ++_jobKey;
            var job = new JobTemplate
            {
                Ready = true,
                JobId = key.ToString("x"),
                JobKey = key,
                Source = source,
                Height = 101,
                PrevhashBe = new string(parent, 64)
            };
            Publish.Invoke(Engine, [job, clean, authoritative]);
            return job;
        }

        public void Complete(JobTemplate job) => Engine.MarkCleanBroadcastComplete(job.Epoch);
        public void Reclaim() => Engine.ReclaimRetiredJobs();

        public void Expect(JobTemplate job, JobLookupStatus expected, string failure)
        {
            var text = Engine.FindJob(job.JobId).Status;
            var numeric = Engine.FindJob(job.JobKey).Status;
            if (text != expected || numeric != expected)
                throw new InvalidOperationException($"{failure}: expected {expected}, string={text}, numeric={numeric}");
        }

        public async ValueTask DisposeAsync()
        {
            await _queue.StopAsync(TimeSpan.Zero);
            await Engine.StopAsync();
            _rpc.Dispose();
            _root.Delete(recursive: true);
        }
    }

    private sealed class ManualClock : TimeProvider
    {
        private readonly DateTimeOffset _origin = DateTimeOffset.UtcNow;
        private long _utcTicks;
        private long _elapsedTicks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override DateTimeOffset GetUtcNow() => _origin.AddTicks(Interlocked.Read(ref _utcTicks));
        public override long GetTimestamp() => Interlocked.Read(ref _elapsedTicks);

        public void JumpUtc(TimeSpan delta) => Interlocked.Add(ref _utcTicks, delta.Ticks);

        public void Advance(TimeSpan elapsed)
        {
            Interlocked.Add(ref _elapsedTicks, elapsed.Ticks);
            Interlocked.Add(ref _utcTicks, elapsed.Ticks);
        }
    }
}
