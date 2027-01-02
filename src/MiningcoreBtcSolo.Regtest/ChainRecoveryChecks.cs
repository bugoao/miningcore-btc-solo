using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Stratum;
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
        await Task.WhenAll(CheckRollbackAsync(), CheckOutageAsync(), CheckFastJobPersistsUntilCoreUpdateAsync(), CheckQuietLongpollAsync(),
            CheckLateTemplateAfterTipChangeAsync(), CheckFastSharesWaitForGbtAsync(),
            test_tip_probe_when_longpoll_is_held_restores_current_work(),
            test_tip_probe_when_gbt_is_stale_expires_lease_then_recovers(),
            CheckRpcExpiryDisconnectsMinersAsync(), CheckDelayedLongpollAfterTipChangeAsync(),
            CheckRpcExpiryDuringHeldLongpollDisconnectsMinersAsync(), CheckFastSharesAfterSameParentGbtAsync(),
            CheckFastJobDoesNotExpireBeforeAuthorityAsync(), CheckFastCandidateRetriesAfterRpcRecoveryAsync(),
            CheckCoreInvalidFastParentRollsBackAsync(),
            CheckTemplateRaceAsync(TemplateSource.Longpoll),
            CheckTemplateRaceAsync(TemplateSource.ZmqHashblock));
        Console.WriteLine("PASS verified rollback, old GBT rejection, event-driven recovery and P2P-fast share availability");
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

            var recovery = engine.RefreshDirectAsync(TemplateSource.ZmqHashblock, cts.Token);
            var releaseNew = await replacement.WaitAsync(cts.Token);
            if (node.Metrics.LastRefreshOk || !engine.MiningSuspended || engine.TryUseActiveMiningJob(_ => { }) ||
                engine.TryUseAuthoritativeJob(_ => { }) ||
                engine.FindJob(original.JobKey).Status != JobLookupStatus.BlockOnly ||
                engine.FindJob(original.JobId).Status != JobLookupStatus.BlockOnly)
                throw new InvalidOperationException("late GBT resumed stale work after a verified tip change");
            if (!stopped)
                throw new InvalidOperationException("tip mismatch left the old job available during the outage grace period");
            releaseNew();
            await recovery;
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
            await node.RefreshAsync();
            await AssertNotifyAsync(node.Engine, 102, node.Parent);
            if (node.Engine.MiningSuspended || ReferenceEquals(original, node.Engine.ActiveMiningJob))
                throw new InvalidOperationException("quiet longpoll did not recover from a stalled Core");
        }
        finally { cts.Cancel(); }
    }

    private static async Task test_tip_probe_when_longpoll_is_held_restores_current_work()
    {
        await using var node = new TestNode(grace: 1);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        Action? release = null;
        try
        {
            await node.Engine.StartAsync(cts.Token);
            await AssertNotifyAsync(node.Engine, node.Height, node.Parent);
            var original = node.Engine.ActiveMiningJob;
            var requested = node.HoldNextTemplateAsync();
            node.Height++;
            node.Parent = new string('b', 64);

            // A quiet longpoll never returns in this fixture. The three-second
            // deadline also excludes the independent six-second startup catch-up.
            try { release = await requested.WaitAsync(TimeSpan.FromSeconds(3), cts.Token); }
            catch (TimeoutException ex)
            {
                throw new InvalidOperationException("tip mismatch did not request a direct GBT before startup catch-up", ex);
            }
            if (!node.Engine.MiningSuspended || node.Metrics.LastRefreshOk ||
                node.Engine.TryUseActiveMiningJob(_ => { }) || node.Engine.TryUseAuthoritativeJob(_ => { }) ||
                node.Engine.FindJob(original.JobKey).Status != JobLookupStatus.BlockOnly ||
                node.Engine.FindJob(original.JobId).Status != JobLookupStatus.BlockOnly)
                throw new InvalidOperationException("tip mismatch did not suspend ordinary work while retaining block candidates");

            release();
            release = null;
            await AssertNotifyAsync(node.Engine, node.Height, node.Parent);
            if (node.Engine.MiningSuspended || !node.Metrics.LastRefreshOk || node.DirectGbtRequests != 2)
                throw new InvalidOperationException("tip probe did not restore current work with one direct refresh");
            Console.WriteLine("PASS held longpoll tip mismatch triggers one direct GBT and restores clean current work");
        }
        finally
        {
            try { release?.Invoke(); }
            finally { cts.Cancel(); }
        }
    }

    private static async Task test_tip_probe_when_gbt_is_stale_expires_lease_then_recovers()
    {
        await using var node = new TestNode(grace: 1);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        try
        {
            await node.Engine.StartAsync(cts.Token);
            await AssertNotifyAsync(node.Engine, node.Height, node.Parent);
            var original = node.Engine.ActiveMiningJob;
            var currentParent = new string('b', 64);
            node.ReportedTip = currentParent;

            // The tip probe remains healthy, but GBT still returns the previous
            // parent. Repeated mismatches must not renew that old work indefinitely.
            await Task.Delay(1800, cts.Token);
            while (node.Probes < 3)
                await Task.Delay(10, cts.Token);
            if (!node.Engine.RpcWorkExpired || !node.Engine.MiningSuspended || node.Metrics.LastRefreshOk ||
                !ReferenceEquals(original, node.Engine.ActiveMiningJob) ||
                node.Engine.TryUseActiveMiningJob(_ => { }) || node.Engine.TryUseAuthoritativeJob(_ => { }) ||
                node.Engine.FindJob(original.JobKey).Status != JobLookupStatus.BlockOnly ||
                node.Engine.FindJob(original.JobId).Status != JobLookupStatus.BlockOnly)
                throw new InvalidOperationException("healthy mismatching tip probes renewed stale work or discarded retained candidates");

            node.Parent = currentParent;
            await AssertNotifyAsync(node.Engine, node.Height, node.Parent);
            if (node.Engine.MiningSuspended || !node.Metrics.LastRefreshOk || node.DirectGbtRequests < 2)
                throw new InvalidOperationException("tip probe did not automatically recover after GBT caught up");
            Console.WriteLine("PASS mismatching healthy tip cannot renew stale GBT lease and recovers automatically when GBT catches up");
        }
        finally { cts.Cancel(); }
    }

    private static void CheckConfigBounds()
    {
        var payout = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString();
        var cfg = Config(Path.GetTempPath(), payout);
        foreach (var grace in new[] { 0, 121 })
        {
            cfg.Runtime.RpcOutageGraceSecs = grace;
            try { cfg.Validate(); }
            catch (InvalidOperationException ex) when (ex.Message.StartsWith("runtime.rpc_outage_grace_secs", StringComparison.Ordinal))
            {
                continue;
            }
            throw new InvalidOperationException($"invalid outage grace {grace} was accepted");
        }
        cfg.Runtime.RpcOutageGraceSecs = 1;
        cfg.Validate();
        cfg.Runtime.RpcOutageGraceSecs = 120;
        cfg.Validate();
        foreach (var retention in new[] { 0, 301 })
        {
            cfg.Runtime.BlockCandidateRetentionSecs = retention;
            try { cfg.Validate(); }
            catch (InvalidOperationException ex) when (ex.Message.StartsWith("runtime.block_candidate_retention_secs", StringComparison.Ordinal))
            {
                continue;
            }
            throw new InvalidOperationException($"invalid block candidate retention {retention} was accepted");
        }
        cfg.Runtime.BlockCandidateRetentionSecs = 1;
        cfg.Validate();
        cfg.Runtime.BlockCandidateRetentionSecs = 300;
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
            engine.FindJob(original.JobKey).Status != JobLookupStatus.BlockOnly ||
            engine.FindJob(original.JobId).Status != JobLookupStatus.BlockOnly)
            throw new InvalidOperationException("offline gateway advertises ordinary work or discarded retained block candidates");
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

    private static async Task CheckRpcExpiryDisconnectsMinersAsync()
    {
        await using var node = new TestNode(grace: 2);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        using var portReservation = new TcpListener(IPAddress.Loopback, 0);
        portReservation.Start();
        var port = ((IPEndPoint)portReservation.LocalEndpoint).Port;
        portReservation.Stop();

        await node.RefreshAsync();
        var server = node.RunStratumAsync(port, cts.Token);
        try
        {
            using var miner = new StratumMinerClient();
            await miner.ConnectAsync("127.0.0.1", port);
            await miner.SubscribeAsync("rpc-expiry/1.0");
            await miner.AuthorizeAsync("rpc-expiry", "x");
            var original = await miner.WaitForJobAsync(TimeSpan.FromSeconds(2));

            node.Offline = true;
            try { await node.RefreshAsync(); }
            catch (InvalidOperationException ex) when (ex.Message.Contains("test outage")) { }
            node.Offline = false;
            await node.RefreshAsync();
            var withinGrace = await miner.WaitForJobAsync(TimeSpan.FromSeconds(2));
            if (!withinGrace.CleanJobs || withinGrace.JobId == original.JobId || withinGrace.PrevHash != original.PrevHash)
                throw new InvalidOperationException("same-tip RPC recovery during grace did not send a fresh clean job on the existing connection");

            node.Offline = true;
            try { await node.RefreshAsync(); }
            catch (InvalidOperationException ex) when (ex.Message.Contains("test outage")) { }
            var disconnected = miner.WaitForDisconnectAsync(cts.Token);
            if (node.Engine.MiningSuspended || disconnected.IsCompleted)
                throw new InvalidOperationException("miner disconnected during RPC grace");

            try { await disconnected.WaitAsync(TimeSpan.FromSeconds(4)); }
            catch (TimeoutException ex)
            {
                throw new InvalidOperationException("miner stayed connected after RPC grace expired", ex);
            }
            if (!node.Engine.MiningSuspended)
                throw new InvalidOperationException("miner disconnected before RPC grace expired");

            using var retry = new TcpClient();
            await retry.ConnectAsync(IPAddress.Loopback, port, cts.Token);
            var read = await retry.GetStream().ReadAsync(new byte[1], cts.Token).AsTask()
                .WaitAsync(TimeSpan.FromSeconds(1));
            if (read != 0)
                throw new InvalidOperationException("expired gateway admitted a new Stratum session");

            node.Offline = false;
            await node.RefreshAsync();
            using var recovered = new StratumMinerClient();
            await recovered.ConnectAsync("127.0.0.1", port);
            await recovered.SubscribeAsync("rpc-recovered/1.0");
            await recovered.AuthorizeAsync("rpc-recovered", "x");
            var fresh = await recovered.WaitForJobAsync(TimeSpan.FromSeconds(2));
            if (!fresh.CleanJobs || fresh.JobId == withinGrace.JobId)
                throw new InvalidOperationException("miner did not receive new clean work after RPC recovery");
            Console.WriteLine("PASS Stratum clean recovery within RPC grace, disconnect at expiry, and reauthorize after verified GBT");
        }
        finally
        {
            cts.Cancel();
            await server;
        }
    }

    private static async Task CheckFastJobPersistsUntilCoreUpdateAsync()
    {
        await using var node = new TestNode(fast: true);
        var engine = node.Engine;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        try
        {
            await engine.StartAsync(cts.Token);
            await AssertNotifyAsync(engine, 102, node.Parent);
            var fastHash = new string('1', 64);
            var originalParent = node.Parent;
            Task Announce() => engine.HandleP2pFastAnnouncementAsync(originalParent, fastHash,
                node.Now, node.Height, 0x207fffff, 0x20000000, cts.Token);
            await Announce();
            await AssertNotifyAsync(engine, 103, fastHash);
            await node.RefreshAsync();
            if (engine.ActiveMiningJob.Source != TemplateSource.P2pFast)
                throw new InvalidOperationException("pre-fast GBT displaced a fresh fast job");

            var fastJob = engine.ActiveMiningJob;
            await Task.Delay(2200, cts.Token);
            if (!ReferenceEquals(engine.ActiveMiningJob, fastJob) || engine.MiningSuspended ||
                engine.FindJob(fastJob.JobKey).Status != JobLookupStatus.Available)
                throw new InvalidOperationException("healthy RPC expired fast work before an authoritative GBT arrived");

            node.Height++;
            node.Parent = fastHash;
            await node.RefreshAsync();
            var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(3);
            while (engine.AuthoritativeJob.PrevhashBe != node.Parent && DateTimeOffset.UtcNow < deadline)
                await Task.Delay(25, cts.Token);
            if (engine.AuthoritativeJob.PrevhashBe != node.Parent ||
                engine.ActiveMiningJob.Source == TemplateSource.P2pFast ||
                engine.FindJob(fastJob.JobKey).Status != JobLookupStatus.Available)
                throw new InvalidOperationException("same-parent authoritative GBT did not keep the old fast job available");
            await Announce();
            if (engine.ActiveMiningJob.Source == TemplateSource.P2pFast)
                throw new InvalidOperationException("Core-confirmed header was republished as speculative work");
        }
        finally { cts.Cancel(); }
    }

    private static async Task CheckFastSharesWaitForGbtAsync()
    {
        await using var node = new TestNode(grace: 2, fast: true);
        var engine = node.Engine;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        try
        {
            await engine.StartAsync(cts.Token);
            await AssertNotifyAsync(engine, 102, node.Parent);
            var fastHash = new string('1', 64);
            await engine.HandleP2pFastAnnouncementAsync(node.Parent, fastHash, node.Now, node.Height,
                0x207fffff, 0x20000000, cts.Token);
            await AssertNotifyAsync(engine, 103, fastHash);
            var fastJob = engine.ActiveMiningJob;

            // Core knows the parent before the longpoll or ZMQ template reaches the gateway.
            node.ReportedTip = fastHash;
            await Task.Delay(2500, cts.Token);
            if (node.DirectGbtRequests != 1)
                throw new InvalidOperationException("tip monitor requested a GBT while fast work awaited a template event");
            if (node.Probes == 0 || engine.FindJob(fastJob.JobKey).Status != JobLookupStatus.Available)
                throw new InvalidOperationException("fast shares expired despite a matching Core tip");

            node.Height++;
            node.Parent = fastHash;
            await node.RefreshAsync();
            if (engine.AuthoritativeJob.PrevhashBe != fastHash ||
                engine.FindJob(fastJob.JobKey).Status != JobLookupStatus.Available)
                throw new InvalidOperationException("same-tip GBT confirmation did not keep the fast job available");
        }
        finally { cts.Cancel(); }
    }

    private static async Task CheckDelayedLongpollAfterTipChangeAsync()
    {
        await using var node = new TestNode(grace: 4);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var held = node.HoldNextLongpollAsync();
        try
        {
            await node.Engine.StartAsync(cts.Token);
            var releaseOld = await held.WaitAsync(cts.Token);
            var staleParent = node.Parent;
            node.Height++;
            node.Parent = new string('b', 64);
            var currentLongpoll = node.HoldNextLongpollAsync();
            releaseOld();
            var releaseCurrent = await currentLongpoll.WaitAsync(cts.Token);
            releaseCurrent();

            var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5);
            while (node.Engine.AuthoritativeJob.PrevhashBe != node.Parent && DateTimeOffset.UtcNow < deadline)
                await Task.Delay(25, cts.Token);
            if (node.Engine.AuthoritativeJob.PrevhashBe != node.Parent ||
                node.Engine.ActiveMiningJob.PrevhashBe == staleParent || !node.Metrics.LastRefreshOk)
                throw new InvalidOperationException("delayed longpoll published a template whose parent left the Core tip");
            Console.WriteLine("PASS delayed Longpoll GBT is discarded after Core tip changes and current work recovers");
        }
        finally { cts.Cancel(); }
    }

    private static async Task CheckRpcExpiryDuringHeldLongpollDisconnectsMinersAsync()
    {
        await using var node = new TestNode(grace: 2);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var held = node.HoldNextLongpollAsync();
        using var portReservation = new TcpListener(IPAddress.Loopback, 0);
        portReservation.Start();
        var port = ((IPEndPoint)portReservation.LocalEndpoint).Port;
        portReservation.Stop();

        await node.Engine.StartAsync(cts.Token);
        var server = node.RunStratumAsync(port, cts.Token);
        try
        {
            using var miner = new StratumMinerClient();
            await miner.ConnectAsync("127.0.0.1", port);
            await miner.SubscribeAsync("held-longpoll/1.0");
            await miner.AuthorizeAsync("held-longpoll", "x");
            _ = await miner.WaitForJobAsync(TimeSpan.FromSeconds(2));
            _ = await held.WaitAsync(cts.Token);

            node.Offline = true;
            var disconnected = miner.WaitForDisconnectAsync(cts.Token);
            await disconnected.WaitAsync(TimeSpan.FromSeconds(5));
            if (!node.Engine.RpcWorkExpired)
                throw new InvalidOperationException("miner disconnected before RPC grace expired during held Longpoll");

            node.Offline = false;
            // An in-flight failed tip probe may invalidate the first recovery response.
            while (node.Engine.MiningSuspended)
            {
                await node.RefreshAsync().WaitAsync(cts.Token);
                if (node.Engine.MiningSuspended)
                    await Task.Delay(25, cts.Token);
            }
            using var recovered = new StratumMinerClient();
            await recovered.ConnectAsync("127.0.0.1", port);
            await recovered.SubscribeAsync("held-longpoll-recovered/1.0");
            await recovered.AuthorizeAsync("held-longpoll-recovered", "x");
            var fresh = await recovered.WaitForJobAsync(TimeSpan.FromSeconds(2));
            if (!fresh.CleanJobs)
                throw new InvalidOperationException("recovered miner did not receive clean work after GBT recovery");
            Console.WriteLine("PASS RPC health probes expire a held-Longpoll lease, disconnect miners, and permit fresh authorization after recovery");
        }
        finally
        {
            cts.Cancel();
            await server;
        }
    }

    private static async Task CheckFastSharesAfterSameParentGbtAsync()
    {
        await using var node = new TestNode(grace: 5, fast: true, configure: cfg =>
        {
            cfg.Stratum.LateShareGraceMs = 0;
            cfg.Runtime.RetiredJobMaxAgeSecs = 1;
            cfg.Difficulty.Min = cfg.Difficulty.Default = cfg.Difficulty.Max = 3e-10;
        });
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var portReservation = new TcpListener(IPAddress.Loopback, 0);
        portReservation.Start();
        var port = ((IPEndPoint)portReservation.LocalEndpoint).Port;
        portReservation.Stop();

        var server = node.RunStratumAsync(port, cts.Token);
        try
        {
            await node.Engine.StartAsync(cts.Token);
            using var miner = new StratumMinerClient();
            await miner.ConnectAsync("127.0.0.1", port);
            var (extranonce1, extranonce2Size) = await miner.SubscribeAsync("fast-candidate/1.0");
            await miner.AuthorizeAsync("fast-candidate", "x");
            var difficulty = await miner.WaitForDifficultyAsync(TimeSpan.FromSeconds(2));
            _ = await miner.WaitForJobAsync(TimeSpan.FromSeconds(2));
            var fastHash = new string('1', 64);
            await node.Engine.HandleP2pFastAnnouncementAsync(node.Parent, fastHash, node.Now, node.Height,
                0x207fffff, 0x20000000, cts.Token);
            var fast = await miner.WaitForJobAsync(job =>
                StratumMinerClient.PreviousHash(job) == fastHash, TimeSpan.FromSeconds(2));
            var shareTarget = BitcoinEncoding.DiffToShareTargetLe(difficulty);
            var share = MineFastJobSolution(fast, extranonce1, extranonce2Size, shareTarget);
            var solution = MineFastJobSolution(fast, extranonce1, extranonce2Size);

            await Task.Delay(2200, cts.Token);
            if (node.Engine.ActiveMiningJob.Source != TemplateSource.P2pFast ||
                node.Engine.FindJob(node.Engine.ActiveMiningJob.JobKey).Status != JobLookupStatus.Available)
                throw new InvalidOperationException("healthy RPC expired fast work before Core published its authoritative template");
            node.FailTipProbes = true;
            while (node.Metrics.LastRefreshOk)
                await Task.Delay(10, cts.Token);
            node.FailTipProbes = false;
            await node.Engine.RefreshDirectAsync(TemplateSource.LongpollFallback, cts.Token);
            if (node.Engine.ActiveMiningJob.Source != TemplateSource.P2pFast)
                throw new InvalidOperationException("old fallback GBT replaced the fast job after a probe failure");

            node.Height++;
            node.Parent = fastHash;
            await node.RefreshAsync();
            var full = await miner.WaitForJobAsync(job => job.JobId != fast.JobId &&
                StratumMinerClient.PreviousHash(job) == fastHash, TimeSpan.FromSeconds(2));
            if (full.CleanJobs)
                throw new InvalidOperationException("same-parent GBT unexpectedly sent clean work");

            if (!await miner.SubmitAsync("fast-candidate", fast.JobId, share.Extranonce2, share.Ntime, share.Nonce))
                throw new InvalidOperationException("ordinary fast-job share was rejected after same-parent GBT");

            // Same-parent authoritative work preserves fast-job shares and candidates.
            await Task.Delay(1200, cts.Token);
            if (!await miner.SubmitAsync("fast-candidate", fast.JobId, solution.Extranonce2,
                    solution.Ntime, solution.Nonce))
                throw new InvalidOperationException("network-difficulty fast-job candidate was rejected after same-parent GBT");
            var pending = Path.Combine(node.SubmitQueue.PendingDir, $"{solution.Hash}.json");
            var deadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(3);
            while (!File.Exists(pending) && DateTimeOffset.UtcNow < deadline)
                await Task.Delay(20, cts.Token);
            if (!File.Exists(pending))
                throw new InvalidOperationException("fast-job block candidate was acknowledged without durable recovery state");
            Console.WriteLine("PASS same-parent GBT preserves fast-job shares and durable block candidates");
        }
        finally
        {
            cts.Cancel();
            await server;
        }
    }

    private static async Task CheckFastJobDoesNotExpireBeforeAuthorityAsync()
    {
        await using var node = new TestNode(grace: 1, fast: true, configure: cfg =>
        {
            cfg.Difficulty.Min = cfg.Difficulty.Default = cfg.Difficulty.Max = 3e-10;
            cfg.Stratum.LateShareGraceMs = 0;
        });
        var engine = node.Engine;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        using var portReservation = new TcpListener(IPAddress.Loopback, 0);
        portReservation.Start();
        var port = ((IPEndPoint)portReservation.LocalEndpoint).Port;
        portReservation.Stop();
        var server = node.RunStratumAsync(port, cts.Token);
        try
        {
            await node.Engine.StartAsync(cts.Token);
            using var miner = new StratumMinerClient();
            await miner.ConnectAsync("127.0.0.1", port);
            var (extranonce1, extranonce2Size) = await miner.SubscribeAsync("fast-grace/1.0");
            await miner.AuthorizeAsync("fast-grace", "x");
            var difficulty = await miner.WaitForDifficultyAsync(TimeSpan.FromSeconds(2));
            _ = await miner.WaitForJobAsync(TimeSpan.FromSeconds(2));
            var fastHash = new string('1', 64);
            await node.Engine.HandleP2pFastAnnouncementAsync(node.Parent, fastHash, node.Now, node.Height,
                0x207fffff, 0x20000000, cts.Token);
            var fast = await miner.WaitForJobAsync(job =>
                StratumMinerClient.PreviousHash(job) == fastHash, TimeSpan.FromSeconds(2));
            var fastJob = engine.ActiveMiningJob;
            var share = MineFastJobSolution(fast, extranonce1, extranonce2Size,
                BitcoinEncoding.DiffToShareTargetLe(difficulty));

            await Task.Delay(1200, cts.Token);
            if (engine.MiningSuspended || engine.FindJob(fastJob.JobKey).Status != JobLookupStatus.Available)
                throw new InvalidOperationException("healthy RPC expired fast work before Core published its authoritative template");
            if (!await miner.SubmitAsync("fast-grace", fast.JobId, share.Extranonce2, share.Ntime, share.Nonce))
                throw new InvalidOperationException("ordinary fast share was rejected after the former confirmation deadline");

            node.Offline = true;
            try { await node.RefreshAsync(); }
            catch (InvalidOperationException ex) when (ex.Message.Contains("test outage")) { }
            var disconnected = miner.WaitForDisconnectAsync(cts.Token);
            await disconnected.WaitAsync(TimeSpan.FromSeconds(3));
            if (!engine.RpcWorkExpired)
                throw new InvalidOperationException("miner disconnected before the RPC outage grace expired");

            node.Offline = false;
            // A failed in-flight tip probe can invalidate the first recovery GBT.
            // Reconnect only after a current generation has actually restored work.
            while (engine.MiningSuspended)
            {
                await node.RefreshAsync().WaitAsync(cts.Token);
                if (engine.MiningSuspended)
                    await Task.Delay(25, cts.Token);
            }
            using var recovered = new StratumMinerClient();
            await recovered.ConnectAsync("127.0.0.1", port);
            await recovered.SubscribeAsync("fast-grace-recovered/1.0");
            await recovered.AuthorizeAsync("fast-grace-recovered", "x");
            var fresh = await recovered.WaitForJobAsync(TimeSpan.FromSeconds(2));
            if (!fresh.CleanJobs || StratumMinerClient.PreviousHash(fresh) != node.Parent ||
                engine.ActiveMiningJob.Source == TemplateSource.P2pFast ||
                engine.FindJob(fastJob.JobKey).Status != JobLookupStatus.BlockOnly)
                throw new InvalidOperationException("RPC recovery did not cleanly replace fast work for fresh authorization");
        }
        finally
        {
            cts.Cancel();
            await server;
        }
    }

    private static async Task CheckFastCandidateRetriesAfterRpcRecoveryAsync()
    {
        await using var node = new TestNode(grace: 5, fast: true, configure: cfg =>
        {
            cfg.Difficulty.Min = cfg.Difficulty.Default = cfg.Difficulty.Max = 3e-10;
        });
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var portReservation = new TcpListener(IPAddress.Loopback, 0);
        portReservation.Start();
        var port = ((IPEndPoint)portReservation.LocalEndpoint).Port;
        portReservation.Stop();
        var server = node.RunStratumAsync(port, cts.Token);
        try
        {
            await node.Engine.StartAsync(cts.Token);
            using var miner = new StratumMinerClient();
            await miner.ConnectAsync("127.0.0.1", port);
            var (extranonce1, extranonce2Size) = await miner.SubscribeAsync("fast-pending/1.0");
            await miner.AuthorizeAsync("fast-pending", "x");
            _ = await miner.WaitForDifficultyAsync(TimeSpan.FromSeconds(2));
            _ = await miner.WaitForJobAsync(TimeSpan.FromSeconds(2));
            var fastHash = new string('2', 64);
            await node.Engine.HandleP2pFastAnnouncementAsync(node.Parent, fastHash, node.Now, node.Height,
                0x207fffff, 0x20000000, cts.Token);
            var fast = await miner.WaitForJobAsync(job =>
                StratumMinerClient.PreviousHash(job) == fastHash, TimeSpan.FromSeconds(2));
            var solution = MineFastJobSolution(fast, extranonce1, extranonce2Size);
            var pending = Path.Combine(node.SubmitQueue.PendingDir, $"{solution.Hash}.json");

            node.Offline = true;
            try { await node.RefreshAsync(); }
            catch (InvalidOperationException ex) when (ex.Message.Contains("test outage")) { }
            if (!await miner.SubmitAsync("fast-pending", fast.JobId, solution.Extranonce2,
                    solution.Ntime, solution.Nonce))
                throw new InvalidOperationException("fast block candidate was rejected before durable queue acknowledgement");
            var pendingDeadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(3);
            while (!File.Exists(pending) && DateTimeOffset.UtcNow < pendingDeadline)
                await Task.Delay(20, cts.Token);
            if (!File.Exists(pending))
                throw new InvalidOperationException("fast block candidate was not persisted during the RPC outage");

            node.Offline = false;
            await node.RefreshAsync();
            if (node.Engine.MiningSuspended || node.Engine.FindJob(fast.JobId).Status != JobLookupStatus.Available ||
                node.Engine.ActiveMiningJob.Source != TemplateSource.P2pFast)
                throw new InvalidOperationException("RPC recovery within grace discarded the fast job while Core still had the old tip");

            node.Height++;
            node.Parent = fastHash;
            node.AcceptSubmissions = true;
            await node.RefreshAsync();
            var acceptedDeadline = DateTimeOffset.UtcNow + TimeSpan.FromSeconds(5);
            while (File.Exists(pending) && DateTimeOffset.UtcNow < acceptedDeadline)
                await Task.Delay(25, cts.Token);
            if (File.Exists(pending) || node.Metrics.BlocksAccepted != 1)
                throw new InvalidOperationException("durable fast candidate was not retried after Core synchronized its parent");
            Console.WriteLine("PASS fast block candidate persisted across RPC failure and submitted after Core synchronized its parent");
        }
        finally
        {
            cts.Cancel();
            await server;
        }
    }
    private static async Task CheckCoreInvalidFastParentRollsBackAsync()
    {
        await using var node = new TestNode(fast: true);
        await node.RefreshAsync();
        await AssertNotifyAsync(node.Engine, node.Height, node.Parent);
        var fastHash = new string('3', 64);
        await node.Engine.HandleP2pFastAnnouncementAsync(node.Parent, fastHash, node.Now, node.Height,
            0x207fffff, 0x20000000, CancellationToken.None);
        await AssertNotifyAsync(node.Engine, node.Height + 1, fastHash);

        node.InvalidTip = fastHash;
        await node.RefreshAsync();
        await AssertNotifyAsync(node.Engine, node.Height, node.Parent);
        if (node.Engine.MiningSuspended || node.Engine.ActiveMiningJob.Source == TemplateSource.P2pFast)
            throw new InvalidOperationException("Core rejection of the speculative fast parent did not restore authoritative work");
    }

    private static async Task CheckTemplateRaceAsync(TemplateSource winner)
    {
        await using var node = new TestNode();
        var engine = node.Engine;
        await node.RefreshAsync();
        await AssertNotifyAsync(engine, 102, node.Parent);
        node.Height++;
        node.Parent = new string('b', 64);
        await engine.RefreshDirectAsync(winner, CancellationToken.None);
        await AssertNotifyAsync(engine, 103, node.Parent);
        var published = engine.ActiveMiningJob;
        var loser = winner == TemplateSource.Longpoll ? TemplateSource.ZmqHashblock : TemplateSource.Longpoll;
        await engine.RefreshDirectAsync(loser, CancellationToken.None);
        if (!ReferenceEquals(published, engine.ActiveMiningJob) || published.Source != winner)
            throw new InvalidOperationException("losing template source replaced the first clean job");
        Console.WriteLine($"PASS without P2P, {winner} wins the clean job");
    }

    private static (string Extranonce2, string Ntime, string Nonce, string Hash) MineFastJobSolution(
        StratumJob job, string extranonce1, int extranonce2Size, byte[]? shareTarget = null)
    {
        var extranonce2 = new string('0', extranonce2Size * 2 - 1) + "1";
        var en1Bytes = Hex.Decode(extranonce1);
        var en2Bytes = Hex.Decode(extranonce2);
        var cb1 = Hex.Decode(job.Coinbase1);
        var cb2 = Hex.Decode(job.Coinbase2);
        var coinbase = new byte[cb1.Length + en1Bytes.Length + en2Bytes.Length + cb2.Length];
        var offset = 0;
        Buffer.BlockCopy(cb1, 0, coinbase, offset, cb1.Length); offset += cb1.Length;
        Buffer.BlockCopy(en1Bytes, 0, coinbase, offset, en1Bytes.Length); offset += en1Bytes.Length;
        Buffer.BlockCopy(en2Bytes, 0, coinbase, offset, en2Bytes.Length); offset += en2Bytes.Length;
        Buffer.BlockCopy(cb2, 0, coinbase, offset, cb2.Length);
        var merkle = BitcoinEncoding.DoubleSha256(coinbase);
        foreach (var branch in job.MerkleBranch)
            merkle = BitcoinEncoding.MerkleStep(merkle, Hex.Decode(branch));

        var prevNotify = Hex.Decode(job.PrevHash);
        var prevBe = new byte[32];
        for (var i = 0; i < 8; i++)
            Buffer.BlockCopy(prevNotify, i * 4, prevBe, (7 - i) * 4, 4);
        var prevLe = Hex.ReverseCopy(prevBe);
        var version = Convert.ToUInt32(job.Version, 16);
        var nbits = Convert.ToUInt32(job.NBits, 16);
        var ntime = Convert.ToUInt32(job.NTime, 16);
        var networkTarget = BitcoinEncoding.CompactTargetToLe(nbits);
        for (uint nonce = 0; nonce < 1_000_000; nonce++)
        {
            var header = BitcoinEncoding.BuildHeader(version, prevLe, merkle, ntime, nbits, nonce);
            var hash = BitcoinEncoding.DoubleSha256(header);
            var isBlock = BitcoinEncoding.LeqLe256(hash, networkTarget);
            if (shareTarget == null ? isBlock : !isBlock && BitcoinEncoding.LeqLe256(hash, shareTarget))
                return (extranonce2, Hex.U32BeHex(ntime), Hex.U32BeHex(nonce), Hex.Encode(Hex.ReverseCopy(hash)));
        }
        throw new InvalidOperationException("failed to construct a valid fast-job solution");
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
            Runtime = new RuntimeConfig { DataDir = dir, RpcOutageGraceSecs = grace }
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
        private readonly AppConfig _cfg;
        private readonly BitcoinRpcClient _rpc;
        private readonly Task _server;
        private TaskCompletionSource<Action>? _heldTemplate;
        private TaskCompletionSource<Action>? _heldLongpoll;
        public readonly MetricsStore Metrics = new();
        public readonly TemplateEngine Engine;
        public readonly BlockSubmitQueue SubmitQueue;
        public readonly uint Now = (uint)DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        public volatile string Parent = new('a', 64);
        public volatile string? ReportedTip;
        public volatile uint Height = 102;
        public volatile bool Offline;
        public volatile bool AcceptSubmissions;
        public volatile bool FailTipProbes;
        public volatile string? InvalidTip;
        public volatile int Probes;
        public volatile int DirectGbtRequests;

        public TestNode(int grace = 30, bool fast = false, Action<AppConfig>? configure = null)
        {
            var payout = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString();
            _cfg = Config(_root.FullName, payout, grace);
            if (configure != null)
            {
                configure(_cfg);
                _cfg.Validate();
            }
            if (fast) _cfg.NetworkName = "mainnet"; // production fast policy with regtest PoW
            using var socket = new TcpListener(IPAddress.Loopback, 0);
            socket.Start();
            var url = $"http://127.0.0.1:{((IPEndPoint)socket.LocalEndpoint).Port}/";
            socket.Stop();
            _listener.Prefixes.Add(url);
            _listener.Start();
            _rpc = new BitcoinRpcClient(url, "test", "test");
            SubmitQueue = new BlockSubmitQueue(_cfg, _rpc, Metrics);
            SubmitQueue.StartAsync(CancellationToken.None).GetAwaiter().GetResult();
            Engine = new TemplateEngine(_cfg, _rpc, Metrics, SubmitQueue);
            _server = ServeAsync();
        }

        public Task RunStratumAsync(int port, CancellationToken ct)
        {
            _cfg.Stratum.ListenPort = port;
            _cfg.Stratum.IdleTimeoutSecs = 0;
            return new StratumServer(_cfg, Engine, Metrics).RunAsync(ct);
        }

        public Task<Action> HoldNextTemplateAsync()
        {
            var held = new TaskCompletionSource<Action>(TaskCreationOptions.RunContinuationsAsynchronously);
            Interlocked.Exchange(ref _heldTemplate, held);
            return held.Task;
        }

        public Task<Action> HoldNextLongpollAsync()
        {
            var held = new TaskCompletionSource<Action>(TaskCreationOptions.RunContinuationsAsynchronously);
            Interlocked.Exchange(ref _heldLongpoll, held);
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
                var longpoll = method == "getblocktemplate" && request.RootElement.GetProperty("params")[0]
                    .TryGetProperty("longpollid", out _);
                var heldLongpoll = longpoll ? Interlocked.Exchange(ref _heldLongpoll, null) : null;
                if (longpoll && heldLongpoll == null)
                    continue; // a quiet longpoll stays open until cancellation
                if (method == "getblocktemplate" && !longpoll)
                    DirectGbtRequests++;
                object? result = method switch
                {
                    "getbestblockhash" => ReportedTip ?? Parent,
                    "getnetworkhashps" => 0,
                    "getchaintips" => InvalidTip is { } invalid ? new[] { new { hash = invalid, status = "invalid" } } : [],
                    "submitblock" => SubmitBlockResult(request.RootElement),
                    "getblockchaininfo" => new { blocks = Height - 1, bestblockhash = ReportedTip ?? Parent },
                    "getblocktemplate" => new
                    {
                        version = 0x20000000, previousblockhash = Parent, coinbasevalue = 5000000000L,
                        target, curtime = Now, mintime = Now - 1, bits = "207fffff", height = Height,
                        transactions = Array.Empty<object>(), longpollid = Parent + "2"
                    },
                    _ => throw new InvalidOperationException($"unexpected RPC {method}")
                };
                var error = Offline || (method == "getbestblockhash" && FailTipProbes)
                    ? new { code = -1, message = "test outage" } : null;
                var bytes = JsonSerializer.SerializeToUtf8Bytes(new
                {
                    result = error == null ? result : null, error, id = request.RootElement.GetProperty("id")
                });
                if (heldLongpoll != null)
                {
                    heldLongpoll.SetResult(() => context.Response.Close(bytes, willBlock: true));
                    continue;
                }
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

        private object? SubmitBlockResult(JsonElement request)
        {
            if (!AcceptSubmissions)
                return "prev-blk-not-found";

            var block = request.GetProperty("params")[0].GetString();
            if (block == null)
                return "prev-blk-not-found";
            var bytes = Hex.Decode(block);
            var parent = Hex.Encode(Hex.ReverseCopy(bytes.AsSpan(4, 32)));
            return string.Equals(Parent, parent, StringComparison.OrdinalIgnoreCase)
                ? null
                : "prev-blk-not-found";
        }

        public async ValueTask DisposeAsync()
        {
            await Engine.StopAsync();
            await SubmitQueue.StopAsync(TimeSpan.FromSeconds(2));
            _rpc.Dispose();
            _listener.Close();
            try { await _server; }
            catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException) { }
            _root.Delete(recursive: true);
        }
    }
}
