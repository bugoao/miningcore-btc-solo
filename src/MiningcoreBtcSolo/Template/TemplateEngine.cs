using System.Text.Json;
using System.Threading.Channels;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Share;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Util;
using NetMQ;
using NetMQ.Sockets;

namespace MiningcoreBtcSolo.Template;

/// <summary>
/// Solo template policy:
/// - P2P headers/cmpctblock → empty clean job only (no GBT on success path).
/// - ZMQ/direct GBT may overlap longpoll; their short apply phases remain serialized.
/// - Identical template key → skip, no stratum job notify.
/// - No rebroadcast / same-tip fee timer.
/// </summary>
public sealed class TemplateEngine
{
    public event Action<string>? P2pFastBlockPublished;

    private readonly AppConfig _cfg;
    private readonly TimeProvider _timeProvider;
    private readonly long _retirementTimestampOrigin;
    private readonly BitcoinRpcClient _rpc;
    private readonly JobBuilder _builder;
    private readonly MetricsStore _metrics;
    private readonly BlockSubmitQueue _submitQueue;
    private readonly SemaphoreSlim _refreshSem = new(1, 1);
    private readonly SemaphoreSlim _gbtBuildSem = new(1, 1);
    private readonly object _directRefreshLock = new();
    private bool _directRefreshRunning;
    private bool _directRefreshPending;
    private TemplateSource _directCurrentSource;
    private TemplateSource _directPendingSource;
    private TaskCompletionSource? _directCurrentCompletion;
    private TaskCompletionSource? _directPendingCompletion;
    private readonly CancellationTokenSource _lifetimeCts = new();
    private readonly CancellationToken _lifetimeToken;
    private CancellationTokenRegistration _lifetimeRegistration;
    private Task? _startupTask;
    private Task[] _backgroundTasks = [];
    private Task _backgroundCompletion = Task.CompletedTask;
    private Task _directWorkersCompletion = Task.CompletedTask;
    private Task? _stopTask;
    private bool _stopping;
    // Protects latest-state notification coalescing. It is never held while fan-out
    // or socket I/O runs, so P2P-fast/ZMQ/longpoll publication cannot be stalled by a miner.
    private readonly object _publicationLock = new();
    private readonly object _jobLock = new();
    private readonly List<JobRegistration> _jobs = new();
    private readonly Dictionary<ulong, JobRegistration> _jobsByKey = new();
    private readonly Dictionary<string, JobRetentionTime> _expiredJobIds = new(StringComparer.Ordinal);
    private readonly Dictionary<ulong, JobRetentionTime> _expiredJobKeys = new();
    private long _retainedTransactionBytes;
    private JobLookupSnapshot _jobLookupSnapshot = JobLookupSnapshot.Empty;
    private long _jobLookupSnapshotPublicationCount;
    // Active work may briefly be a P2P empty-fast job. Keep only dashboard and
    // identity metadata for the latest full GBT so reclaimed transaction sets
    // are not retained outside the configured job-memory budget.
    private JobTemplate _active = JobTemplate.Empty();
    private AuthoritativeJobSnapshot _authoritative = AuthoritativeJobSnapshot.Empty;
    private ChainTip? _tip;
    private string? _longpollId;
    private string? _lastTemplateKey;
    private long _lastZmqMs;
    private string? _lastAppliedGbtLongpollId;
    private GbtScalarIdentity? _lastAppliedGbtScalarIdentity;
    private long _appliedGbtGeneration;
    private long _rpcDeadlineMs = long.MaxValue;
    private bool _fastParentConfirmed;
    private int _chainTipMismatch;
    private string? _expiredFastAnchor;
    private long _jobEpoch;
    private readonly object _networkHashrateLock = new();
    private Task? _networkHashrateTask;
    private long _nextNetworkHashrateRefreshMs;
    // Latest-state notification: at most one JobTemplate (which may retain a full
    // block transaction set) waits for broadcast. Superseding updates merge the
    // clean flag so a required old-job invalidation can never be lost.
    private readonly Channel<bool> _notifySignal = Channel.CreateBounded<bool>(
        new BoundedChannelOptions(1)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.DropWrite,
            AllowSynchronousContinuations = false
        });
    private JobNotify? _pendingNotify;

    public TemplateEngine(AppConfig cfg, BitcoinRpcClient rpc, MetricsStore metrics, BlockSubmitQueue submitQueue)
        : this(cfg, rpc, metrics, submitQueue, TimeProvider.System)
    {
    }

    internal TemplateEngine(AppConfig cfg, BitcoinRpcClient rpc, MetricsStore metrics, BlockSubmitQueue submitQueue, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
        _retirementTimestampOrigin = timeProvider.GetTimestamp();
        _lifetimeToken = _lifetimeCts.Token;
        _cfg = cfg;
        _rpc = rpc;
        _metrics = metrics;
        _submitQueue = submitQueue;
        _builder = new JobBuilder(cfg);
        _submitQueue.SetOnAccepted(ct => RefreshDirectAsync(TemplateSource.PostSubmit, ct));
    }

    public async Task DispatchNotificationsAsync(Action<JobNotify> dispatch, CancellationToken ct)
    {
        while (await _notifySignal.Reader.WaitToReadAsync(ct))
        {
            while (_notifySignal.Reader.TryRead(out _)) { }
            JobNotify? pending;
            lock (_publicationLock)
            {
                pending = _pendingNotify;
                _pendingNotify = null;
            }

            if (pending.HasValue && !MiningSuspended)
                dispatch(pending.Value);
        }
    }

    public AuthoritativeJobSnapshot AuthoritativeJob
    {
        get { lock (_jobLock) return _authoritative; }
    }

    public JobTemplate ActiveMiningJob
    {
        get { lock (_jobLock) return _active; }
    }

    // A held longpoll is normal. Only a verified tip or an applied template renews
    // the lease. In-flight RPCs, failures and P2P announcements cannot extend it.
    public bool MiningSuspended => RpcWorkExpired || Volatile.Read(ref _chainTipMismatch) != 0;

    internal bool RpcWorkExpired => Environment.TickCount64 >= Volatile.Read(ref _rpcDeadlineMs);

    public bool TryUseActiveMiningJob(Action<JobTemplate> action)
    {
        lock (_jobLock)
        {
            if (MiningSuspended || !_active.Ready || !_jobs.Any(x => ReferenceEquals(x.Job, _active)))
                return false;

            action(_active);
            return true;
        }
    }

    public bool TryUseAuthoritativeJob(Action<JobTemplate> action)
    {
        lock (_jobLock)
        {
            if (MiningSuspended || !_authoritative.Ready ||
                _active.Epoch != _authoritative.Epoch ||
                !_jobs.Any(x => ReferenceEquals(x.Job, _active)))
                return false;

            action(_active);
            return true;
        }
    }

    public JobLookupResult FindJob(string jobId)
    {
        if (MiningSuspended)
            return new JobLookupResult(JobLookupStatus.Expired, null);
        lock (_jobLock)
        {
            var now = RetirementNowTicks;
            JobRegistration? registration = null;
            for (var i = 0; i < _jobs.Count; i++)
            {
                var candidate = _jobs[i];
                if (!string.Equals(candidate.Job.JobId, jobId, StringComparison.Ordinal))
                    continue;
                registration = candidate;
                break;
            }
            if (registration != null)
            {
                return LookupRetainedJob(registration.Job, registration.RetiredByEpoch.HasValue,
                    registration.FastBlockCandidateDeadline?.Timestamp, registration.FastShareGraceDeadline?.Timestamp, now);
            }

            if (_expiredJobIds.TryGetValue(jobId, out var tombstoneUntil))
            {
                if (tombstoneUntil.Timestamp > now)
                    return new JobLookupResult(JobLookupStatus.Expired, null);
                _expiredJobIds.Remove(jobId);
            }

            return new JobLookupResult(JobLookupStatus.Unknown, null);
        }
    }

    public JobLookupResult FindJob(ulong jobKey)
    {
        if (MiningSuspended)
            return new JobLookupResult(JobLookupStatus.Expired, null);
        if (jobKey == 0)
            return new JobLookupResult(JobLookupStatus.Unknown, null);

        var snapshot = Volatile.Read(ref _jobLookupSnapshot);
        foreach (var entry in snapshot.Jobs)
        {
            if (entry.JobKey == jobKey)
                return LookupRetainedJob(entry.Job, entry.Retired, entry.BlockCandidateDeadline,
                    entry.ShareGraceDeadline, entry.BlockCandidateDeadline.HasValue ? RetirementNowTicks : default);
        }

        var now = RetirementNowTicks;
        foreach (var tombstone in snapshot.Expired)
        {
            if (tombstone.JobKey == jobKey && tombstone.ExpiresAt > now)
                return new JobLookupResult(JobLookupStatus.Expired, null);
        }

        return new JobLookupResult(JobLookupStatus.Unknown, null);
    }

    private static JobLookupResult LookupRetainedJob(JobTemplate job, bool retired,
        long? blockCandidateUntil, long? shareGraceUntil, long now)
    {
        if (blockCandidateUntil.HasValue)
        {
            if (now >= blockCandidateUntil.Value)
                return new JobLookupResult(JobLookupStatus.Expired, null);
            if (shareGraceUntil.HasValue && now >= shareGraceUntil.Value)
                return new JobLookupResult(JobLookupStatus.BlockOnly, job);
        }
        return new JobLookupResult(retired ? JobLookupStatus.RetiredWithinGrace : JobLookupStatus.Available, job);
    }

    /// <summary>
    /// Marks every job retired by this or an earlier clean epoch as delivered to the
    /// live-client snapshot. Actual reclamation remains delayed for in-flight shares.
    /// A later epoch safely satisfies an earlier barrier after latest-wins coalescing.
    /// </summary>
    public void MarkCleanBroadcastComplete(long epoch, DateTimeOffset completedAt) =>
        MarkCleanBroadcastCompleteAt(epoch, RetentionTimeAt(completedAt), useUtc: true);

    internal void MarkCleanBroadcastComplete(long epoch) =>
        MarkCleanBroadcastCompleteAt(epoch, RetentionNow);

    private void MarkCleanBroadcastCompleteAt(long epoch, JobRetentionTime completedAt, bool useUtc = false)
    {
        lock (_jobLock)
        {
            var lookupChanged = false;
            foreach (var entry in _jobs)
            {
                if (entry.RetiredByEpoch.HasValue && entry.RetiredByEpoch.Value <= epoch &&
                    !entry.BroadcastCompletedTimestamp.HasValue)
                {
                    entry.BroadcastCompletedTimestamp = completedAt;
                    if (entry.FastBlockCandidateDeadline.HasValue && !entry.FastShareGraceDeadline.HasValue)
                    {
                        entry.FastShareGraceDeadline = completedAt.Add(TimeSpan.FromMilliseconds(_cfg.Stratum.LateShareGraceMs));
                        lookupChanged = true;
                    }
                }
            }
            if (ReclaimJobsLocked(completedAt, useUtc) || lookupChanged)
                PublishJobLookupSnapshotLocked();
        }
    }

    public void ReclaimRetiredJobs(DateTimeOffset now) =>
        ReclaimRetiredJobsAt(RetentionTimeAt(now), useUtc: true);

    internal void ReclaimRetiredJobs() => ReclaimRetiredJobsAt(RetentionNow);

    private void ReclaimRetiredJobsAt(JobRetentionTime now, bool useUtc = false)
    {
        lock (_jobLock)
        {
            if (ReclaimJobsLocked(now, useUtc))
                PublishJobLookupSnapshotLocked();
        }
    }

    // Production decisions use elapsed TimeSpan ticks from this engine's origin.
    private long RetirementNowTicks => _timeProvider.GetElapsedTime(_retirementTimestampOrigin).Ticks;
    private JobRetentionTime RetentionNow => new(RetirementNowTicks, _timeProvider.GetUtcNow());

    // Translate an explicitly dated completion only when the event is first
    // stored. Repeated calls compare its saved UTC shadow, never remap the event.
    private JobRetentionTime RetentionTimeAt(DateTimeOffset utc)
    {
        var now = RetentionNow;
        return new JobRetentionTime(now.Timestamp + (utc - now.Utc).Ticks, utc);
    }

    internal long JobLookupSnapshotPublicationCount =>
        Interlocked.Read(ref _jobLookupSnapshotPublicationCount);

    public long MinimumRetainedEpoch
    {
        get
        {
            lock (_jobLock)
                return _jobs.Count == 0 ? Volatile.Read(ref _jobEpoch) : _jobs.Min(x => x.Job.Epoch);
        }
    }

    internal bool TryEnterPublicationForTest() => _refreshSem.Wait(0);

    internal void ExitPublicationForTest() => _refreshSem.Release();

    public Task StartAsync(CancellationToken ct)
    {
        if (ct.IsCancellationRequested)
            return Task.FromCanceled(ct);
        lock (_directRefreshLock)
        {
            if (_lifetimeToken.IsCancellationRequested)
                return Task.FromCanceled(_lifetimeToken);
            if (_startupTask != null)
                return ct.CanBeCanceled ? _startupTask.WaitAsync(ct) : _startupTask;

            _lifetimeRegistration = ct.Register(
                static state => ((CancellationTokenSource)state!).Cancel(), _lifetimeCts);
            return _startupTask = StartCoreAsync();
        }
    }

    private async Task StartCoreAsync()
    {
        await RefreshDirectAsync(TemplateSource.Startup, _lifetimeToken).ConfigureAwait(false);
        lock (_directRefreshLock)
        {
            _lifetimeToken.ThrowIfCancellationRequested();
            var longpoll = Task.Run(() => LongpollLoop(_lifetimeToken), _lifetimeToken);
            var tipMonitor = Task.Run(() => MonitorCoreTipAsync(_lifetimeToken), _lifetimeToken);
            var catchup = Task.Run(() => StartupCatchupAsync(_lifetimeToken), _lifetimeToken);
            if (_cfg.Bitcoind.ZmqBlockUrls.Count > 0)
            {
                var zmq = Task.Run(() => ZmqLoop(_lifetimeToken), _lifetimeToken);
                _backgroundTasks = [longpoll, tipMonitor, catchup, zmq];
                _backgroundCompletion = WatchBackgroundAsync([longpoll, tipMonitor, zmq]);
            }
            else
            {
                _backgroundTasks = [longpoll, tipMonitor, catchup];
                _backgroundCompletion = WatchBackgroundAsync([longpoll, tipMonitor]);
            }
        }
    }

    // Only permanent loops participate in service supervision. Startup catch-up
    // normally completes after one refresh, but shutdown still joins it.
    internal Task Completion
    {
        get { lock (_directRefreshLock) return _backgroundCompletion; }
    }

    private async Task WatchBackgroundAsync(Task[] tasks)
    {
        var completed = await Task.WhenAny(tasks).ConfigureAwait(false);
        if (_lifetimeToken.IsCancellationRequested)
            return;
        await completed.ConfigureAwait(false);
        throw new InvalidOperationException("A template background service stopped unexpectedly");
    }

    internal Task StopAsync()
    {
        lock (_directRefreshLock)
            return _stopTask ??= StopCoreAsync();
    }

    private async Task StopCoreAsync()
    {
        // Close refresh admission before cancellation or taking worker snapshots.
        // StartAsync and direct-worker registration use this same lock.
        _stopping = true;
        _lifetimeCts.Cancel();
        var startup = _startupTask ?? Task.CompletedTask;
        var directWorkers = _directWorkersCompletion;
        try
        {
            await Task.WhenAll(JoinBackgroundAfterStartupAsync(startup), directWorkers).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_lifetimeToken.IsCancellationRequested)
        {
            // Cancellation is the normal completion of owned background work.
        }
        finally
        {
            try
            {
                // All template producers have stopped, so no later publication can
                // replace the dashboard RPC task after this final snapshot.
                Task? networkHashrate;
                lock (_networkHashrateLock)
                    networkHashrate = _networkHashrateTask;
                if (networkHashrate != null)
                    await networkHashrate.ConfigureAwait(false);
            }
            finally
            {
                _lifetimeRegistration.Dispose();
                _lifetimeCts.Dispose();
            }
        }
    }

    private async Task JoinBackgroundAfterStartupAsync(Task startup)
    {
        try
        {
            await startup.ConfigureAwait(false);
        }
        finally
        {
            Task[] tasks;
            lock (_directRefreshLock)
                tasks = [.. _backgroundTasks, _backgroundCompletion];
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Completes once the candidate is accepted by Core or durably recoverable.
    /// </summary>
    public Task SubmitBlockAsync(string blockHex, string blockHashHex, uint height)
        => _submitQueue.EnqueueFoundBlockAsync(blockHex, blockHashHex, height);

    public Task SubmitBlockAsync(BlockCandidate block, string blockHashHex, uint height)
        => _submitQueue.EnqueueFoundBlockAsync(block, blockHashHex, height);

    /// <summary>
    /// Solo: early empty clean job from P2P headers/cmpctblock only.
    /// Does not pull full GBT — ZMQ / longpoll win the full-template race.
    /// </summary>
    public Task HandleP2pFastAnnouncementAsync(
        string prevhashHex,
        string blockHashHex,
        uint blockTime,
        uint blockHeight,
        uint blockNbits,
        uint blockVersion,
        CancellationToken ct,
        string? peer = null)
        => TryPublishEmptyFastAsync(
            prevhashHex, blockHashHex, blockTime, blockHeight, blockNbits, blockVersion, ct, peer);

    private async Task TryPublishEmptyFastAsync(
        string prevhashHex,
        string blockHashHex,
        uint blockTime,
        uint blockHeight,
        uint blockNbits,
        uint blockVersion,
        CancellationToken ct,
        string? peer)
    {
        const TemplateSource source = TemplateSource.P2pFast;

        // Never discard a valid fast-path candidate merely because a full template is
        // in its short synchronous apply phase. Direct/longpoll RPC I/O does not hold
        // this semaphore; after the current apply completes we re-read and revalidate
        // the tip, then either publish the fast child or reject it as superseded.
        await _refreshSem.WaitAsync(ct);

        try
        {
            ChainTip? tip;
            JobTemplate current;
            lock (_jobLock)
            {
                tip = _tip;
                current = _active;
            }
            if (MiningSuspended || current.Source == TemplateSource.P2pFast ||
                _expiredFastAnchor == _authoritative.PrevhashBe)
                return;
            if (tip == null)
            {
                SoloLog.Debug("skip_job", ("reason", "no_tip"), ("source", SoloLog.SourceName(source)));
                return;
            }

            // Once a header has won publication, later peers can skip its validation
            // without changing the tip or generating another miner notification.
            if (current.Ready &&
                string.Equals(current.PrevhashBe, blockHashHex, StringComparison.OrdinalIgnoreCase))
            {
                SoloLog.Debug("skip_job",
                    ("reason", "already_on_tip"),
                    ("source", SoloLog.SourceName(source)),
                    ("height", current.Height),
                    ("hash", blockHashHex));
                return;
            }

            var rejection = ValidateP2pFastParentHeader(
                _cfg.NetworkName,
                tip,
                prevhashHex,
                blockHashHex,
                blockTime,
                blockHeight,
                blockNbits,
                blockVersion,
                DateTimeOffset.UtcNow.ToUnixTimeSeconds());
            if (rejection != null)
            {
                SoloLog.Debug("skip_job",
                    ("reason", rejection),
                    ("source", SoloLog.SourceName(source)),
                    ("height", blockHeight),
                    ("hash", blockHashHex));
                return;
            }

            var nextHeight = blockHeight + 1;
            if (!ShouldPublishFastEmpty(nextHeight))
            {
                SoloLog.Debug("skip_job",
                    ("reason", "empty_fast_guards"),
                    ("source", SoloLog.SourceName(source)),
                    ("height", nextHeight),
                    ("hash", blockHashHex));
                return;
            }

            // Replacing one member of an 11-block median window with a timestamp
            // above its old median cannot move the new median above max(old MTP,
            // parent time). This conservative upper bound may skip valid fast work,
            // but it cannot produce a child whose nTime is too old.
            var conservativeMtpUpperBound = ConservativeMtpUpperBound(
                tip.MedianTimePast, blockTime);
            var job = _builder.BuildEmptyFast(
                tip, blockHashHex, nextHeight, conservativeMtpUpperBound, source);
            if (string.Equals(_lastTemplateKey, job.TemplateKey, StringComparison.Ordinal))
            {
                SoloLog.Debug("skip_job",
                    ("reason", "identical_template"),
                    ("source", SoloLog.SourceName(source)),
                    ("height", job.Height));
                return;
            }

            PublishFastJob(job);
            lock (_jobLock)
            {
                _tip = new ChainTip
                {
                    HashHex = blockHashHex.ToLowerInvariant(),
                    Height = blockHeight,
                    MedianTimePast = conservativeMtpUpperBound,
                    Nbits = tip.Nbits,
                    Version = tip.Version,
                    Vbrequired = tip.Vbrequired,
                    TargetLe = tip.TargetLe.ToArray(),
                    NetworkDifficulty = tip.NetworkDifficulty
                };
            }
            SoloLog.Info(SoloLog.FormatTemplateEvent(
                "new block", source, job.JobId, job.Height, 0, job.CoinbaseValue, job.Nbits,
                cleanJobs: true, peer: peer, hash: blockHashHex));
            if (!string.IsNullOrWhiteSpace(peer))
                P2pFastBlockPublished?.Invoke(peer);
            // Solo: do not schedule GBT here — ZMQ / longpoll own full-template refresh.
        }
        finally
        {
            _refreshSem.Release();
        }
    }

    private bool ShouldPublishFastEmpty(uint nextHeight)
    {
        uint vbrequired;
        lock (_jobLock)
            vbrequired = _active.Ready ? _active.Vbrequired : 0;
        return AllowsP2pFastEmpty(_cfg.NetworkName, nextHeight, vbrequired);
    }

    internal static bool AllowsP2pFastEmpty(
        string networkName,
        uint nextHeight,
        uint vbrequired) =>
        (networkName.Equals("mainnet", StringComparison.OrdinalIgnoreCase) ||
         networkName.Equals("bitcoin", StringComparison.OrdinalIgnoreCase)) &&
        nextHeight % 2016 != 0 &&
        vbrequired == 0;

    private async Task LongpollLoop(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var appliedGeneration = GetAppliedGbtGeneration();
            try
            {
                var param = BuildGbtParams(_longpollId);
                var gbt = await _rpc.CallLongpollAsync<GbtResponse>("getblocktemplate", param, ct);

                await ApplyGbtAsync(gbt, TemplateSource.Longpoll, appliedGeneration, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                FailRefresh(appliedGeneration);
                SoloLog.Warn("longpoll error; falling back to direct GBT", ("error", ex.Message));
                try
                {
                    await RefreshDirectAsync(TemplateSource.LongpollFallback, ct);
                }
                catch (Exception ex2)
                {
                    SoloLog.Warn("direct GBT fallback failed", ("error", ex2.Message));
                    await Task.Delay(3000, ct);
                }
            }
        }
    }

    private async Task StartupCatchupAsync(CancellationToken ct)
    {
        try
        {
            // Core may serve a cached template for roughly five seconds after a
            // mempool update. One bounded catch-up prevents an empty startup job
            // from remaining authoritative until the longpoll mempool timeout.
            await Task.Delay(TimeSpan.FromSeconds(6), ct).ConfigureAwait(false);
            await RefreshDirectAsync(TemplateSource.Startup, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex)
        {
            SoloLog.Warn("startup template catch-up failed", ("error", ex.Message));
        }
    }

    private async Task MonitorCoreTipAsync(CancellationToken ct)
    {
        var intervalMs = Math.Min(10_000, _cfg.Runtime.RpcOutageGraceSecs * 1000 / 3);
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(intervalMs));
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                var generation = GetAppliedGbtGeneration();
                var requestTemplate = false;
                try
                {
                    // A held longpoll can outlast the RPC grace period. A matching
                    // parent renews that lease while template events drive GBT refresh.
                    using var probe = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    probe.CancelAfter(intervalMs);
                    var tip = await _rpc.CallAsync<string>("getbestblockhash", Array.Empty<object>(), probe.Token)
                        .ConfigureAwait(false);
                    if (!IsHash256Hex(tip))
                        throw new InvalidOperationException("invalid Core tip hash");

                    // Do not invalidate a generation between its final check and publication.
                    await _refreshSem.WaitAsync(ct).ConfigureAwait(false);
                    try
                    {
                        lock (_jobLock)
                        {
                            if (_appliedGbtGeneration == generation)
                            {
                                var matchesActive = string.Equals(tip, _active.PrevhashBe, StringComparison.OrdinalIgnoreCase);
                                if (_active.Source == TemplateSource.P2pFast && matchesActive)
                                    _fastParentConfirmed = true;
                                var matches = matchesActive || (_active.Source == TemplateSource.P2pFast &&
                                    !_fastParentConfirmed && string.Equals(tip, _authoritative.PrevhashBe, StringComparison.OrdinalIgnoreCase));
                                var expired = RpcWorkExpired;
                                if (!expired)
                                    RenewRpcDeadline();
                                requestTemplate = expired;
                                if (matches)
                                {
                                    if (!_metrics.LastRefreshOk)
                                        requestTemplate = true;
                                }
                                else
                                {
                                    requestTemplate |= _active.Source == TemplateSource.P2pFast;
                                    Volatile.Write(ref _chainTipMismatch, 1);
                                    if (_metrics.LastRefreshOk)
                                    {
                                        _metrics.LastRefreshOk = false;
                                        _appliedGbtGeneration++;
                                    }
                                }
                            }
                        }
                    }
                    finally { _refreshSem.Release(); }

                    if (requestTemplate)
                        await RefreshAfterTipProbeAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
                catch (Exception ex)
                {
                    FailRefresh(generation);
                    SoloLog.Warn("Core tip check failed", ("error", ex.Message));
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
    }

    private async Task RefreshAfterTipProbeAsync(CancellationToken ct)
    {
        try
        {
            await RefreshDirectAsync(TemplateSource.LongpollFallback, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            SoloLog.Warn("template refresh after Core tip probe failed", ("error", ex.Message));
        }
    }

    private void ZmqLoop(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var sub = new SubscriberSocket();
                sub.Options.Linger = TimeSpan.Zero;
                foreach (var url in _cfg.Bitcoind.ZmqBlockUrls.Where(u => !string.IsNullOrWhiteSpace(u)))
                {
                    sub.Connect(url);
                    SoloLog.Info("ZMQ connected", ("endpoint", url));
                }
                sub.Subscribe("hashblock");
                sub.Subscribe("rawblock");

                while (!ct.IsCancellationRequested)
                {
                    if (!sub.TryReceiveFrameString(TimeSpan.FromSeconds(1), out var topic))
                        continue;

                    // Multipart: [topic][body][sequence...]
                    byte[]? body = null;
                    if (sub.HasIn)
                        sub.TryReceiveFrameBytes(out body);
                    while (sub.HasIn)
                        sub.TryReceiveFrameBytes(out _);

                    var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                    if (now - Interlocked.Read(ref _lastZmqMs) < 10)
                        continue;
                    Interlocked.Exchange(ref _lastZmqMs, now);

                    // Solo: ZMQ only schedules full GBT (race with longpoll). Empty clean is P2P-only.
                    var source = topic == "rawblock" ? TemplateSource.ZmqRawblock : TemplateSource.ZmqHashblock;
                    string? hashHex = null;
                    if (topic == "hashblock" && body is { Length: 32 })
                        hashHex = Hex.Encode(body); // Core publishes hashblock in display order.

                    SoloLog.Info("ZMQ block notification received",
                        ("source", SoloLog.SourceName(source)),
                        ("hash", hashHex ?? ""),
                        ("action", "scheduling template refresh"));
                    _ = RefreshFromZmqAsync(source, ct);
                }
            }
            catch (Exception ex)
            {
                SoloLog.Warn("ZMQ loop error; reconnecting", ("error", ex.Message));
                Thread.Sleep(2000);
            }
        }
    }

    public Task RefreshDirectAsync(TemplateSource source, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        Task completion;
        CancellationToken workerToken = CancellationToken.None;
        var startWorker = false;
        TaskCompletionSource? workerCompletion = null;
        lock (_directRefreshLock)
        {
            _lifetimeToken.ThrowIfCancellationRequested();
            if (_stopping)
                throw new OperationCanceledException(_lifetimeToken);
            if (!_directRefreshRunning)
            {
                _directRefreshRunning = true;
                _directCurrentSource = source;
                _directCurrentCompletion = NewDirectRefreshCompletion();
                workerToken = _lifetimeToken;
                workerCompletion = NewDirectRefreshCompletion();
                // A new worker may start after the old worker releases admission
                // but before it finishes completing its callers. Keep both joinable.
                _directWorkersCompletion = _directWorkersCompletion.IsCompleted
                    ? workerCompletion.Task
                    : Task.WhenAll(_directWorkersCompletion, workerCompletion.Task);
                startWorker = true;
                completion = _directCurrentCompletion.Task;
            }
            else
            {
                _directPendingSource = source;
                if (!_directRefreshPending)
                {
                    _directRefreshPending = true;
                    _directPendingCompletion = NewDirectRefreshCompletion();
                }
                completion = _directPendingCompletion!.Task;
            }
        }

        if (startWorker)
            _ = RunDirectRefreshLoopAsync(workerToken, workerCompletion!);
        return ct.CanBeCanceled ? completion.WaitAsync(ct) : completion;
    }

    private async Task RunDirectRefreshLoopAsync(CancellationToken ct, TaskCompletionSource workerCompletion)
    {
        try
        {
            while (true)
            {
                TemplateSource source;
                lock (_directRefreshLock)
                    source = _directCurrentSource;

                Exception? error = null;
                try
                {
                    await RefreshDirectOnceAsync(source, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    StopDirectRefresh(canceled: true, null, ct);
                    return;
                }
                catch (Exception ex)
                {
                    error = ex;
                }

                TaskCompletionSource completed;
                var runTrailing = false;
                lock (_directRefreshLock)
                {
                    completed = _directCurrentCompletion!;
                    if (_directRefreshPending)
                    {
                        _directCurrentSource = _directPendingSource;
                        _directCurrentCompletion = _directPendingCompletion;
                        _directRefreshPending = false;
                        _directPendingCompletion = null;
                        runTrailing = true;
                    }
                    else
                    {
                        _directRefreshRunning = false;
                        _directCurrentCompletion = null;
                    }
                }

                CompleteDirectRefresh(completed, error);
                if (!runTrailing)
                    return;
            }
        }
        catch (Exception ex)
        {
            StopDirectRefresh(canceled: false, ex, ct);
        }
        finally
        {
            workerCompletion.TrySetResult();
        }
    }

    private async Task RefreshDirectOnceAsync(TemplateSource source, CancellationToken ct)
    {
        var appliedGeneration = GetAppliedGbtGeneration();
        try
        {
            // RPC I/O is deliberately outside the publication semaphore.
            var gbt = await _rpc.CallAsync<GbtResponse>(
                "getblocktemplate", BuildGbtParams(null), ct).ConfigureAwait(false);
            await ApplyGbtAsync(gbt, source, appliedGeneration, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch
        {
            FailRefresh(appliedGeneration);
            throw;
        }
    }

    private static TaskCompletionSource NewDirectRefreshCompletion() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static void CompleteDirectRefresh(
        TaskCompletionSource completion,
        Exception? error)
    {
        if (error != null)
            completion.TrySetException(error);
        else
            completion.TrySetResult();
    }

    private void StopDirectRefresh(
        bool canceled,
        Exception? error,
        CancellationToken cancellationToken)
    {
        TaskCompletionSource? current;
        TaskCompletionSource? pending;
        lock (_directRefreshLock)
        {
            _directRefreshRunning = false;
            _directRefreshPending = false;
            current = _directCurrentCompletion;
            pending = _directPendingCompletion;
            _directCurrentCompletion = null;
            _directPendingCompletion = null;
        }

        if (canceled)
        {
            current?.TrySetCanceled(cancellationToken);
            pending?.TrySetCanceled(cancellationToken);
        }
        else if (error != null)
        {
            current?.TrySetException(error);
            pending?.TrySetException(error);
        }
        else
        {
            current?.TrySetResult();
            pending?.TrySetResult();
        }
    }

    private async Task RefreshFromZmqAsync(TemplateSource source, CancellationToken ct)
    {
        try
        {
            await RefreshDirectAsync(source, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // normal shutdown
        }
        catch (Exception ex)
        {
            SoloLog.Warn("ZMQ template refresh failed",
                ("source", SoloLog.SourceName(source)),
                ("error", ex.Message));
        }
    }

    private async Task ApplyGbtAsync(
        GbtResponse gbt,
        TemplateSource source,
        long requestGeneration,
        CancellationToken ct)
    {
        await _gbtBuildSem.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            var gbtPrev = gbt.PreviousBlockhash ?? "";
            var gbtHeight = gbt.Height;
            var txCount = gbt.TransactionCount;

            // A lower tip may be a real rollback, a stale response or a still-unconfirmed
            // P2P parent. Verify ambiguous changes against one Core chain snapshot.
            bool verifyTip;
            bool recovering;
            long observedEpoch, observedGeneration;
            lock (_jobLock)
            {
                observedEpoch = _active.Epoch;
                observedGeneration = _appliedGbtGeneration;
                if (_authoritative.Ready && !_metrics.LastRefreshOk &&
                    requestGeneration != observedGeneration)
                {
                    SoloLog.Debug("skip_job", ("reason", "pre-outage_gbt_response"),
                        ("source", SoloLog.SourceName(source)));
                    return;
                }

                var fast = _active.Source == TemplateSource.P2pFast;
                recovering = _authoritative.Ready && (MiningSuspended || !_metrics.LastRefreshOk);
                var sameAuthority = _authoritative.Height == gbtHeight &&
                    string.Equals(_authoritative.PrevhashBe, gbtPrev, StringComparison.OrdinalIgnoreCase);
                if (source != TemplateSource.Longpoll && !recovering && !fast && IsExactAppliedGbtResponse(
                        gbt, _lastAppliedGbtLongpollId, _lastAppliedGbtScalarIdentity))
                {
                    MarkRefreshOk();
                    SoloLog.Debug("skip_job",
                        ("reason", "identical_gbt_revision"),
                        ("source", SoloLog.SourceName(source)),
                        ("height", gbtHeight),
                        ("txs", txCount));
                    return;
                }

                if (IsSupersededGbtResponse(gbt, _authoritative, _lastAppliedGbtLongpollId))
                {
                    if (recovering)
                        throw new InvalidOperationException("older GBT revision cannot resume mining after an outage");
                    var responseRevision = ParseGbtLongpollRevision(gbt.LongPollId);
                    var appliedRevision = ParseGbtLongpollRevision(_lastAppliedGbtLongpollId);
                    SoloLog.Info("skip_job",
                        ("reason", "older_same_tip_gbt_revision"),
                        ("source", SoloLog.SourceName(source)),
                        ("gbt_height", gbtHeight),
                        ("prevhash", gbtPrev),
                        ("response_revision", responseRevision?.TransactionsUpdated),
                        ("applied_revision", appliedRevision?.TransactionsUpdated));
                    return;
                }

                var tipRelation = ClassifyGbtTip(_active, gbtPrev, gbtHeight);
                verifyTip = fast || source == TemplateSource.Longpoll || recovering ||
                    tipRelation is GbtTipRelation.Behind or GbtTipRelation.Reorg ||
                    (_authoritative.Ready && !sameAuthority && requestGeneration != _appliedGbtGeneration);
            }
            if (verifyTip)
                await VerifyGbtTipAsync(gbtHeight, gbtPrev, ct).ConfigureAwait(false);

            bool canCheckInvalidParent;
            string fastParent;
            lock (_jobLock)
            {
                fastParent = _active.PrevhashBe;
                canCheckInvalidParent = _active.Epoch == observedEpoch && IsWaitingOnFastParent(gbtHeight, gbtPrev);
            }
            var fastParentInvalid = canCheckInvalidParent &&
                await IsCoreInvalidTipAsync(fastParent, ct).ConfigureAwait(false);
            if (fastParentInvalid)
                await VerifyGbtTipAsync(gbtHeight, gbtPrev, ct).ConfigureAwait(false);

            await _refreshSem.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                lock (_jobLock)
                {
                    if (_appliedGbtGeneration != observedGeneration)
                        return;
                    if (IsWaitingOnFastParent(gbtHeight, gbtPrev) && !RpcWorkExpired &&
                        !(fastParentInvalid && _active.Epoch == observedEpoch))
                    {
                        ObserveLaggingCore(gbt.LongPollId, source);
                        return;
                    }
                }
            }
            finally { _refreshSem.Release(); }

            // A revision miss hashes txids once. A matching key skips full job construction.
            var keyParts = _builder.ComputeTemplateKeyParts(gbt);

            lock (_jobLock)
            {
                // Another RPC may have failed while the tip was being verified.
                // Keep that generation invalidated until a fresh request succeeds.
                if (_appliedGbtGeneration != observedGeneration)
                    return;
                if (!recovering && !MiningSuspended &&
                    string.Equals(_lastTemplateKey, keyParts.Key, StringComparison.Ordinal))
                {
                    if (!string.IsNullOrEmpty(gbt.LongPollId))
                        _longpollId = gbt.LongPollId;
                    RecordAppliedGbtRevision(gbt);
                    MarkRefreshOk();
                    SoloLog.Debug("skip_job",
                        ("reason", "identical_template"),
                        ("source", SoloLog.SourceName(source)),
                        ("height", gbtHeight),
                        ("txs", txCount));
                    return;
                }
            }

            var job = _builder.FromGbt(gbt, source, keyParts.Key, keyParts.TxHashesLe);

            // Expensive construction stays outside the P2P publication semaphore.
            await _refreshSem.WaitAsync(ct).ConfigureAwait(false);
            var suspended = recovering || MiningSuspended;
            if (suspended && !verifyTip)
            {
                // This event can recover expired work even if the deadline passed
                // while the GBT was being built or waiting to publish.
                _refreshSem.Release();
                await VerifyGbtTipAsync(gbtHeight, gbtPrev, ct).ConfigureAwait(false);
                await _refreshSem.WaitAsync(ct).ConfigureAwait(false);
            }
            try
            {
                bool clean;
                lock (_jobLock)
                {
                    if (_appliedGbtGeneration != observedGeneration)
                        return;
                    // P2P may have advanced while this candidate was being built.
                    if (_active.Epoch != observedEpoch && _active.Source == TemplateSource.P2pFast &&
                        ClassifyGbtTip(_active, gbtPrev, gbtHeight) == GbtTipRelation.Behind && !RpcWorkExpired)
                    {
                        if (verifyTip && IsWaitingOnFastParent(gbtHeight, gbtPrev))
                            ObserveLaggingCore(gbt.LongPollId, source);
                        return;
                    }

                    if (!suspended && string.Equals(_lastTemplateKey, job.TemplateKey, StringComparison.Ordinal))
                    {
                        if (!string.IsNullOrEmpty(gbt.LongPollId))
                            _longpollId = gbt.LongPollId;
                        RecordAppliedGbtRevision(gbt);
                        MarkRefreshOk();
                        SoloLog.Debug("skip_job",
                            ("reason", "identical_template"),
                            ("source", SoloLog.SourceName(source)),
                            ("height", job.Height),
                            ("txs", job.TransactionCount));
                        return;
                    }

                    _longpollId = gbt.LongPollId;
                    var confirmsFast = _active.Source == TemplateSource.P2pFast &&
                        ClassifyGbtTip(_active, gbtPrev, gbtHeight) == GbtTipRelation.SameTip;
                    clean = (recovering && RpcWorkExpired) ||
                        (!confirmsFast && suspended) || ShouldCleanGbtUpdate(_active, job);
                }

                // Publish first so miners see the job ASAP; network hashrate is dashboard-only.
                PublishAuthoritativeJob(job, clean);
                // Wake a candidate deferred on a P2P-announced parent as soon as Core catches up.
                _submitQueue.NotifyChainStateChanged();
                lock (_jobLock)
                {
                    RecordAppliedGbtRevision(gbt);
                    _tip = new ChainTip
                    {
                        HashHex = job.PrevhashBe,
                        Height = job.Height > 0 ? job.Height - 1 : 0,
                        MedianTimePast = job.Mintime > 0 ? job.Mintime - 1 : job.Ntime,
                        Nbits = job.Nbits,
                        Version = job.Version,
                        Vbrequired = job.Vbrequired,
                        TargetLe = job.TargetLe.ToArray(),
                        NetworkDifficulty = job.NetworkDifficulty
                    };
                }

                var eventName = clean ? "new block" : "template update";
                SoloLog.Info(SoloLog.FormatTemplateEvent(
                    eventName, source, job.JobId, job.Height, job.TransactionCount,
                    job.CoinbaseValue, job.Nbits, clean));

                // At most one dashboard-only RPC every 30 seconds, off notify latency.
                ScheduleNetworkHashrateRefresh();
            }
            finally
            {
                _refreshSem.Release();
            }
        }
        finally
        {
            _gbtBuildSem.Release();
        }
    }

    private async Task VerifyGbtTipAsync(uint height, string prevhash, CancellationToken ct)
    {
        using var check = CancellationTokenSource.CreateLinkedTokenSource(ct);
        check.CancelAfter(TimeSpan.FromSeconds(5));
        var info = await _rpc.CallAsync<JsonElement>("getblockchaininfo", Array.Empty<object>(), check.Token)
            .ConfigureAwait(false);
        if (height == 0 || info.GetProperty("blocks").GetUInt32() != height - 1 ||
            !string.Equals(info.GetProperty("bestblockhash").GetString(), prevhash, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException($"superseded GBT does not match Core tip at height {height}");
    }

    // The verified anchor can still be Core's tip while its block body arrives.
    private bool IsWaitingOnFastParent(uint height, string parent) =>
        _active.Source == TemplateSource.P2pFast && !_fastParentConfirmed &&
        height == _authoritative.Height &&
        string.Equals(parent, _authoritative.PrevhashBe, StringComparison.OrdinalIgnoreCase);

    private void ObserveLaggingCore(string? longpollId, TemplateSource source)
    {
        if (!string.IsNullOrEmpty(longpollId))
            _longpollId = longpollId;
        MarkRefreshOk();
        SoloLog.Debug("skip_job", ("reason", "awaiting_fast_parent"), ("source", SoloLog.SourceName(source)));
    }

    private async Task<bool> IsCoreInvalidTipAsync(string fastParent, CancellationToken ct)
    {
        using var check = CancellationTokenSource.CreateLinkedTokenSource(ct);
        check.CancelAfter(TimeSpan.FromSeconds(5));
        try
        {
            var tips = await _rpc.CallAsync<JsonElement>("getchaintips", Array.Empty<object>(), check.Token)
                .ConfigureAwait(false);
            foreach (var tip in tips.EnumerateArray())
            {
                if (tip.GetProperty("status").ValueEquals("invalid") &&
                    string.Equals(tip.GetProperty("hash").GetString(), fastParent, StringComparison.OrdinalIgnoreCase))
                    return true;
            }
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            SoloLog.Debug("Core fast parent check failed", ("error", ex.Message));
        }
        return false;
    }

    private void RecordAppliedGbtRevision(GbtResponse gbt)
    {
        _lastAppliedGbtLongpollId = ParseGbtLongpollRevision(gbt.LongPollId).HasValue
            ? gbt.LongPollId
            : null;
        _lastAppliedGbtScalarIdentity = _lastAppliedGbtLongpollId != null
            ? GbtScalarIdentity.FromResponse(gbt)
            : null;
        _appliedGbtGeneration++;
    }

    private long GetAppliedGbtGeneration()
    {
        lock (_jobLock)
            return _appliedGbtGeneration;
    }

    private void FailRefresh(long expectedGeneration)
    {
        // Bitcoin Core's mempool update counter restarts with the node process.
        // A failed outstanding GBT is the process-boundary signal available here.
        // Do not erase a newer revision concurrently applied by another RPC path.
        lock (_jobLock)
        {
            if (_appliedGbtGeneration != expectedGeneration)
                return;
            _metrics.LastRefreshOk = false;
            _lastAppliedGbtLongpollId = null;
            _lastAppliedGbtScalarIdentity = null;
            _appliedGbtGeneration++;
        }
    }

    internal static bool IsExactAppliedGbtResponse(
        GbtResponse response,
        string? lastAppliedLongpollId,
        GbtScalarIdentity? lastAppliedIdentity) =>
        !string.IsNullOrEmpty(response.LongPollId) &&
        string.Equals(response.LongPollId, lastAppliedLongpollId, StringComparison.Ordinal) &&
        lastAppliedIdentity.HasValue &&
        lastAppliedIdentity.Value == GbtScalarIdentity.FromResponse(response);

    internal static bool IsSupersededGbtResponse(
        GbtResponse response,
        JobTemplate authoritative,
        string? lastAppliedLongpollId) =>
        IsSupersededGbtResponse(
            response,
            authoritative.Ready,
            authoritative.Height,
            authoritative.PrevhashBe,
            lastAppliedLongpollId);

    private static bool IsSupersededGbtResponse(
        GbtResponse response,
        AuthoritativeJobSnapshot authoritative,
        string? lastAppliedLongpollId) =>
        IsSupersededGbtResponse(
            response,
            authoritative.Ready,
            authoritative.Height,
            authoritative.PrevhashBe,
            lastAppliedLongpollId);

    private static bool IsSupersededGbtResponse(
        GbtResponse response,
        bool authoritativeReady,
        uint authoritativeHeight,
        string authoritativePrevhash,
        string? lastAppliedLongpollId)
    {
        if (!authoritativeReady || response.Height != authoritativeHeight ||
            !string.Equals(
                response.PreviousBlockhash,
                authoritativePrevhash,
                StringComparison.OrdinalIgnoreCase))
            return false;

        var responseRevision = ParseGbtLongpollRevision(response.LongPollId);
        var appliedRevision = ParseGbtLongpollRevision(lastAppliedLongpollId);
        return responseRevision.HasValue && appliedRevision.HasValue &&
            string.Equals(
                responseRevision.Value.TipHash,
                response.PreviousBlockhash,
                StringComparison.OrdinalIgnoreCase) &&
            string.Equals(
                appliedRevision.Value.TipHash,
                responseRevision.Value.TipHash,
                StringComparison.OrdinalIgnoreCase) &&
            responseRevision.Value.TransactionsUpdated < appliedRevision.Value.TransactionsUpdated;
    }

    internal static GbtLongpollRevision? ParseGbtLongpollRevision(string? longpollId)
    {
        // Bitcoin Core format: <64-char best-chain hash><mempool update counter>.
        if (string.IsNullOrWhiteSpace(longpollId) || longpollId.Length <= 64)
            return null;

        var tipHash = longpollId[..64];
        if (!Hex.TryDecode(tipHash, out var tipBytes) || tipBytes.Length != 32 ||
            !ulong.TryParse(
                longpollId.AsSpan(64),
                System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture,
                out var transactionsUpdated))
            return null;

        return new GbtLongpollRevision(tipHash.ToLowerInvariant(), transactionsUpdated);
    }

    private void MarkRefreshOk()
    {
        RenewRpcDeadline();
        Volatile.Write(ref _chainTipMismatch, 0);
        _metrics.LastRefreshOk = true;
        _metrics.LastRefreshMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    }

    private void RenewRpcDeadline() => Volatile.Write(ref _rpcDeadlineMs,
        Environment.TickCount64 + _cfg.Runtime.RpcOutageGraceSecs * 1000L);

    private void ScheduleNetworkHashrateRefresh()
    {
        var ct = _lifetimeToken;

        lock (_networkHashrateLock)
        {
            var now = Environment.TickCount64;
            if (_networkHashrateTask is { IsCompleted: false } ||
                now < _nextNetworkHashrateRefreshMs)
                return;

            _nextNetworkHashrateRefreshMs = now + 30_000;
            _networkHashrateTask = RefreshNetworkHashrateAsync(ct);
        }
    }

    /// <summary>Best-effort dashboard metric; must not delay stratum job notify.</summary>
    private async Task RefreshNetworkHashrateAsync(CancellationToken ct)
    {
        try
        {
            var nh = await _rpc.CallAsync<double>("getnetworkhashps", Array.Empty<object>(), ct);
            _metrics.NetworkHashrateHps = nh;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // normal shutdown
        }
        catch
        {
            // ignore — stale network hashrate is acceptable
        }
    }

    private void PublishFastJob(JobTemplate job) =>
        PublishJob(job, cleanJobs: true, authoritative: false);

    private void PublishAuthoritativeJob(JobTemplate job, bool cleanJobs) =>
        PublishJobCore(job, cleanJobs, authoritative: true, markRefreshOk: true);

    private void PublishJob(JobTemplate job, bool cleanJobs, bool authoritative) =>
        PublishJobCore(job, cleanJobs, authoritative, markRefreshOk: false);

    private void PublishJobCore(JobTemplate job, bool cleanJobs, bool authoritative, bool markRefreshOk)
    {
        JobNotify notify;
        lock (_publicationLock)
        {
            // A pending clean flag follows the latest coalesced notification. This is
            // required when a P2P-fast clean job is superseded by its same-tip full GBT
            // before the Stratum broadcaster observes the fast notification.
            var clean = cleanJobs || (_pendingNotify?.CleanJobs ?? false);
            var epoch = Interlocked.Increment(ref _jobEpoch);
            job.Epoch = epoch;
            lock (_jobLock)
            {
                var now = RetentionNow;
                if (authoritative)
                {
                    if (_active.Source == TemplateSource.P2pFast && job.Height < _active.Height)
                        _expiredFastAnchor = job.PrevhashBe;
                    else if (_expiredFastAnchor != job.PrevhashBe)
                        _expiredFastAnchor = null;
                    _authoritative = AuthoritativeJobSnapshot.FromJob(job);
                    // A non-clean replacement keeps issued fast work valid on the same parent.
                    if (clean && _active.Source == TemplateSource.P2pFast)
                    {
                        var candidateUntil = now.Add(TimeSpan.FromSeconds(_cfg.Runtime.RetiredJobMaxAgeSecs));
                        var shareGraceUntil = now.Add(TimeSpan.FromMilliseconds(_cfg.Stratum.LateShareGraceMs));
                        foreach (var entry in _jobs)
                        {
                            if (entry.Job.Source == TemplateSource.P2pFast && !entry.FastBlockCandidateDeadline.HasValue)
                            {
                                entry.RetiredByEpoch ??= epoch;
                                entry.RetiredTimestamp ??= now;
                                entry.FastBlockCandidateDeadline = candidateUntil;
                                // On the same parent, a clean notification starts grace only after delivery.
                                if (ClassifyGbtTip(entry.Job, job.PrevhashBe, job.Height) != GbtTipRelation.SameTip)
                                    entry.FastShareGraceDeadline = shareGraceUntil;
                            }
                        }
                    }
                }
                _active = job;
                _fastParentConfirmed = false;
                _lastTemplateKey = job.TemplateKey;
                if (clean)
                {
                    foreach (var entry in _jobs)
                    {
                        if (!entry.RetiredByEpoch.HasValue)
                        {
                            entry.RetiredByEpoch = epoch;
                            entry.RetiredTimestamp = now;
                        }
                    }
                }
                var registration = new JobRegistration(job);
                _jobs.Insert(0, registration);
                _retainedTransactionBytes = checked(
                    _retainedTransactionBytes + job.TransactionBytes);
                if (job.JobKey != 0)
                    _jobsByKey[job.JobKey] = registration;
                TrimNonRetiredJobsLocked(now);
                ReclaimJobsLocked(now);
                // Publishing a job changes the lookup even when reclaim itself is a no-op:
                // the new key and any clean-retired flags must become visible atomically.
                PublishJobLookupSnapshotLocked();
                if (authoritative && markRefreshOk)
                    MarkRefreshOk();
            }

            notify = new JobNotify(epoch, job, clean);
            _pendingNotify = notify;
        }
        _notifySignal.Writer.TryWrite(true);
    }

    private void TrimNonRetiredJobsLocked(JobRetentionTime now)
    {
        var keep = Math.Max(1, _cfg.Runtime.KeepOldJobs + 1);
        var nonRetired = 0;
        for (var i = 0; i < _jobs.Count;)
        {
            var entry = _jobs[i];
            if (entry.RetiredByEpoch.HasValue)
            {
                i++;
                continue;
            }

            nonRetired++;
            if (nonRetired <= keep || ReferenceEquals(entry.Job, _active))
            {
                i++;
                continue;
            }

            RemoveJobAtLocked(i, now);
        }
    }

    private bool ReclaimJobsLocked(JobRetentionTime now, bool useUtc = false)
    {
        var grace = TimeSpan.FromMilliseconds(_cfg.Stratum.LateShareGraceMs);
        var maxAge = TimeSpan.FromSeconds(_cfg.Runtime.RetiredJobMaxAgeSecs);
        var retiredCount = 0;
        for (var i = 0; i < _jobs.Count; i++)
        {
            if (_jobs[i].RetiredByEpoch.HasValue)
                retiredCount++;
        }
        var lookupChanged = false;

        for (var i = _jobs.Count - 1; i >= 0; i--)
        {
            var entry = _jobs[i];
            if (ReferenceEquals(entry.Job, _active))
                continue;

            // The byte budget covers every retained transaction set, regardless of
            // clean/retired state. Walk oldest-first and preserve only the active job.
            if (_retainedTransactionBytes > _cfg.Runtime.MaxRetainedTransactionBytes)
            {
                lookupChanged |= RemoveJobAtLocked(i, now);
                if (entry.RetiredByEpoch.HasValue)
                    retiredCount--;
                continue;
            }
            if (!entry.RetiredByEpoch.HasValue)
                continue;

            var barrierAndGraceComplete = entry.BroadcastCompletedTimestamp.HasValue &&
                now.HasElapsedSince(entry.BroadcastCompletedTimestamp.Value, grace, useUtc);
            var hardAgeExceeded = entry.RetiredTimestamp.HasValue &&
                now.HasElapsedSince(entry.RetiredTimestamp.Value, maxAge, useUtc);
            var overMemoryBound = retiredCount > _cfg.Runtime.MaxRetiredJobs;
            if (entry.FastBlockCandidateDeadline.HasValue &&
                !now.HasReached(entry.FastBlockCandidateDeadline.Value, useUtc) && !overMemoryBound)
                continue;
            if (!barrierAndGraceComplete && !hardAgeExceeded && !overMemoryBound)
                continue;

            lookupChanged |= RemoveJobAtLocked(i, now);
            retiredCount--;
        }

        RemoveExpiredTombstones(_expiredJobIds, now, useUtc);
        lookupChanged |= RemoveExpiredTombstones(_expiredJobKeys, now, useUtc);
        return lookupChanged;
    }

    private void PublishJobLookupSnapshotLocked()
    {
        var jobs = new JobLookupSnapshotEntry[_jobsByKey.Count];
        var index = 0;
        foreach (var pair in _jobsByKey)
        {
            jobs[index++] = new JobLookupSnapshotEntry(
                pair.Key, pair.Value.Job, pair.Value.RetiredByEpoch.HasValue,
                pair.Value.FastBlockCandidateDeadline?.Timestamp, pair.Value.FastShareGraceDeadline?.Timestamp);
        }

        var expired = new ExpiredJobLookupEntry[_expiredJobKeys.Count];
        index = 0;
        foreach (var pair in _expiredJobKeys)
            expired[index++] = new ExpiredJobLookupEntry(pair.Key, pair.Value.Timestamp);

        Volatile.Write(ref _jobLookupSnapshot, new JobLookupSnapshot(jobs, expired));
        Interlocked.Increment(ref _jobLookupSnapshotPublicationCount);
    }

    private bool RemoveJobAtLocked(int index, JobRetentionTime now)
    {
        var job = _jobs[index].Job;
        RememberExpiredLocked(job, now);
        if (job.JobKey != 0)
            _jobsByKey.Remove(job.JobKey);
        _retainedTransactionBytes -= job.TransactionBytes;
        if (_retainedTransactionBytes < 0)
            _retainedTransactionBytes = 0;
        _jobs.RemoveAt(index);
        return job.JobKey != 0;
    }

    private static bool RemoveExpiredTombstones<TKey>(
        Dictionary<TKey, JobRetentionTime> tombstones,
        JobRetentionTime cutoff, bool useUtc)
        where TKey : notnull
    {
        List<TKey>? expiredKeys = null;
        foreach (var pair in tombstones)
        {
            if (cutoff.HasReached(pair.Value, useUtc))
                (expiredKeys ??= new List<TKey>()).Add(pair.Key);
        }

        if (expiredKeys == null)
            return false;

        foreach (var key in expiredKeys)
            tombstones.Remove(key);
        return true;
    }

    private void RememberExpiredLocked(JobTemplate job, JobRetentionTime now)
    {
        var tombstoneLifetime = TimeSpan.FromSeconds(
            Math.Max(_cfg.Runtime.RetiredJobMaxAgeSecs, 5));
        var expiresAt = now.Add(tombstoneLifetime);
        _expiredJobIds[job.JobId] = expiresAt;
        if (job.JobKey != 0)
            _expiredJobKeys[job.JobKey] = expiresAt;
    }

    internal static bool ShouldCleanGbtUpdate(JobTemplate active, JobTemplate next)
    {
        if (!active.Ready)
            return true;

        var chainChanged = active.Height != next.Height ||
            !string.Equals(active.PrevhashBe, next.PrevhashBe, StringComparison.OrdinalIgnoreCase);
        if (chainChanged)
            return true;

        // submitold describes replacement of Core's preceding GBT. A P2P-fast
        // job already mines on this exact tip, so confirming it must preserve
        // late fast-job shares and take over with clean=false.
        return !next.SubmitOld && active.Source != TemplateSource.P2pFast;
    }

    private static object[] BuildGbtParams(string? longpollId)
    {
        var rules = new Dictionary<string, object>
        {
            ["rules"] = new[] { "segwit" }
        };
        if (!string.IsNullOrEmpty(longpollId))
            rules["longpollid"] = longpollId;
        return new object[] { rules };
    }

    internal static string? ValidateP2pFastParentHeader(
        string networkName,
        ChainTip tip,
        string prevhashHex,
        string blockHashHex,
        uint blockTime,
        uint blockHeight,
        uint blockNbits,
        uint blockVersion,
        long nowUnixTime)
    {
        if (!networkName.Equals("mainnet", StringComparison.OrdinalIgnoreCase) &&
            !networkName.Equals("bitcoin", StringComparison.OrdinalIgnoreCase))
            return "unsupported_network";
        if (!IsHash256Hex(prevhashHex) || !IsHash256Hex(blockHashHex))
            return "malformed_header_hash";
        if (!tip.HashHex.Equals(prevhashHex, StringComparison.OrdinalIgnoreCase))
            return "prevhash_mismatch";
        if (tip.Height == uint.MaxValue || blockHeight != tip.Height + 1)
            return "height_mismatch";
        if (blockHeight == uint.MaxValue)
            return "height_overflow";
        if (blockNbits != tip.Nbits)
            return "nbits_mismatch";

        Span<byte> compactTargetLe = stackalloc byte[32];
        if (!BitcoinEncoding.TryCompactTargetToLe(blockNbits, compactTargetLe))
            return "invalid_compact_target";
        if (tip.TargetLe.Length != 32 || !tip.TargetLe.AsSpan().SequenceEqual(compactTargetLe))
            return "tip_target_mismatch";
        if (blockTime <= tip.MedianTimePast)
            return "time_too_old";
        if (nowUnixTime < 0 || (long)blockTime - nowUnixTime > 2 * 60 * 60)
            return "time_too_new";

        var signedVersion = unchecked((int)blockVersion);
        var minimumVersion = blockHeight >= 388_381 ? 4 :
            blockHeight >= 363_725 ? 3 :
            blockHeight >= 227_931 ? 2 : int.MinValue;
        if (signedVersion < minimumVersion)
            return "obsolete_version";
        if ((blockVersion & tip.Vbrequired) != tip.Vbrequired)
            return "missing_required_version_bits";
        if (!BlockHashMeetsTarget(blockHashHex, compactTargetLe))
            return "invalid_pow";
        return null;
    }

    internal static uint ConservativeMtpUpperBound(uint previousMtp, uint parentTime) =>
        Math.Max(previousMtp, parentTime);

    private static bool IsHash256Hex(string value)
    {
        if (value == null || value.Length != 64)
            return false;
        Span<byte> hash = stackalloc byte[32];
        return BitcoinEncoding.TryDecodeExactHex(value.AsSpan(), hash);
    }

    private static bool BlockHashMeetsTarget(string hashHex, ReadOnlySpan<byte> targetLe)
    {
        Span<byte> hashLe = stackalloc byte[32];
        if (!BitcoinEncoding.TryDecodeExactHex(hashHex.AsSpan(), hashLe))
            return false;
        hashLe.Reverse();
        return BitcoinEncoding.LeqLe256(hashLe, targetLe);
    }

    internal static GbtTipRelation ClassifyGbtTip(JobTemplate current, string gbtPrev, uint gbtHeight)
    {
        // Job.Height is the block being mined, while PrevhashBe is the active tip.
        // A P2P-fast announcement for block H publishes a speculative job for H+1.
        // Therefore an older Core GBT still mining H is Behind, not a same-height
        // reorg. Core confirming H on another hash produces an H+1 GBT and is the
        // genuine same-height reorg case.
        if (!current.Ready)
            return GbtTipRelation.Ahead;
        if (gbtHeight < current.Height)
            return GbtTipRelation.Behind;
        if (gbtHeight > current.Height)
            return GbtTipRelation.Ahead;
        return string.Equals(current.PrevhashBe, gbtPrev, StringComparison.OrdinalIgnoreCase)
            ? GbtTipRelation.SameTip
            : GbtTipRelation.Reorg;
    }
}

public readonly record struct JobNotify(long Epoch, JobTemplate Job, bool CleanJobs);

public readonly record struct AuthoritativeJobSnapshot(
    bool Ready,
    long Epoch,
    uint Height,
    long CoinbaseValue,
    int TransactionCount,
    double NetworkDifficulty,
    string PrevhashBe)
{
    public static AuthoritativeJobSnapshot Empty { get; } =
        new(false, 0, 0, 0, 0, 0, "");

    internal static AuthoritativeJobSnapshot FromJob(JobTemplate job) =>
        new(
            job.Ready,
            job.Epoch,
            job.Height,
            job.CoinbaseValue,
            job.TransactionCount,
            job.NetworkDifficulty,
            job.PrevhashBe);
}

internal readonly record struct GbtLongpollRevision(string TipHash, ulong TransactionsUpdated);

internal readonly record struct GbtScalarIdentity(
    uint Version,
    string PreviousBlockhash,
    long CoinbaseValue,
    string Target,
    uint CurTime,
    string Bits,
    uint Height,
    int TransactionCount,
    string? CoinbaseAuxFlags,
    string? WitnessCommitment,
    uint Mintime,
    uint Vbrequired,
    bool SubmitOld)
{
    public static GbtScalarIdentity FromResponse(GbtResponse response) =>
        new(
            response.Version,
            response.PreviousBlockhash,
            response.CoinbaseValue,
            response.Target,
            response.CurTime,
            response.Bits,
            response.Height,
            response.TransactionCount,
            response.CoinbaseAux?.Flags,
            response.DefaultWitnessCommitment,
            response.Mintime ?? response.CurTime,
            response.Vbrequired,
            response.SubmitOld ?? true);
}

internal sealed class JobLookupSnapshot
{
    public static JobLookupSnapshot Empty { get; } =
        new(Array.Empty<JobLookupSnapshotEntry>(), Array.Empty<ExpiredJobLookupEntry>());

    public JobLookupSnapshot(
        JobLookupSnapshotEntry[] jobs,
        ExpiredJobLookupEntry[] expired)
    {
        Jobs = jobs;
        Expired = expired;
    }

    public JobLookupSnapshotEntry[] Jobs { get; }
    public ExpiredJobLookupEntry[] Expired { get; }
}

internal readonly record struct JobLookupSnapshotEntry(
    ulong JobKey,
    JobTemplate Job,
    bool Retired,
    long? BlockCandidateDeadline,
    long? ShareGraceDeadline);

internal readonly record struct ExpiredJobLookupEntry(
    ulong JobKey,
    long ExpiresAt);

public readonly record struct JobLookupResult(JobLookupStatus Status, JobTemplate? Job);

public enum JobLookupStatus
{
    Available,
    RetiredWithinGrace,
    BlockOnly,
    Expired,
    Unknown
}

internal sealed class JobRegistration(JobTemplate job)
{
    public JobTemplate Job { get; } = job;
    public long? RetiredByEpoch { get; set; }
    public JobRetentionTime? RetiredTimestamp { get; set; }
    public JobRetentionTime? BroadcastCompletedTimestamp { get; set; }
    public JobRetentionTime? FastBlockCandidateDeadline { get; set; }
    public JobRetentionTime? FastShareGraceDeadline { get; set; }
}

// Production uses only Timestamp (elapsed TimeSpan ticks). The immutable UTC
// shadow preserves explicit-UTC completion/reclaim APIs across clock adjustments.
internal readonly record struct JobRetentionTime(long Timestamp, DateTimeOffset Utc)
{
    public JobRetentionTime Add(TimeSpan duration) => new(Timestamp + duration.Ticks, Utc + duration);

    public bool HasReached(JobRetentionTime deadline, bool useUtc) =>
        useUtc ? Utc >= deadline.Utc : Timestamp >= deadline.Timestamp;

    public bool HasElapsedSince(JobRetentionTime start, TimeSpan duration, bool useUtc) =>
        useUtc ? Utc - start.Utc >= duration : Timestamp - start.Timestamp >= duration.Ticks;
}

internal enum GbtTipRelation
{
    Behind,
    SameTip,
    Reorg,
    Ahead
}
