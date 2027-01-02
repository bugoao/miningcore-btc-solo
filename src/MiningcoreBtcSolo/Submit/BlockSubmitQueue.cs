using System.Buffers;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Share;
using MiningcoreBtcSolo.Util;

namespace MiningcoreBtcSolo.Submit;

/// <summary>
/// One owner per block hash. A miner can be acknowledged once Core accepts
/// the block or its recovery file is committed. Each owner backs off independently.
/// </summary>
public sealed class BlockSubmitQueue
{
    private static readonly int[] DefaultAttemptDelaysMs =
        [0, 200, 500, 1000, 2000, 4000, 8000, 15_000, 30_000];

    private readonly BitcoinRpcClient _rpc;
    private readonly MetricsStore _metrics;
    private readonly string _pendingDir;
    private readonly string _failedDir;
    private readonly int[] _attemptDelaysMs;
    private readonly int _delayedRetryDelayMs;
    // Replays and slow retries cannot consume the slots reserved for new blocks.
    private readonly SemaphoreSlim _firstAttempts = new(2, 2);
    private readonly SemaphoreSlim _retries = new(2, 2);
    private readonly Dictionary<string, PendingBlock> _active = new(StringComparer.Ordinal);
    private readonly object _chainStateLock = new();
    private TaskCompletionSource _chainStateChanged = NewChainStateSignal();
    private long _chainStateVersion;
    private Func<CancellationToken, Task>? _onAccepted;
    private readonly object _lifecycleLock = new();
    private readonly CancellationTokenSource _retryCts = new();
    private readonly CancellationTokenSource _rpcCts = new();
    private Task? _stopTask;
    private int _started;
    private int _stopping;

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    public BlockSubmitQueue(AppConfig cfg, BitcoinRpcClient rpc, MetricsStore metrics)
        : this(cfg, rpc, metrics, DefaultAttemptDelaysMs, delayedRetryDelayMs: 60_000)
    {
    }

    internal BlockSubmitQueue(
        AppConfig cfg,
        BitcoinRpcClient rpc,
        MetricsStore metrics,
        IReadOnlyList<int> attemptDelaysMs,
        int delayedRetryDelayMs)
    {
        ArgumentNullException.ThrowIfNull(attemptDelaysMs);
        if (attemptDelaysMs.Count == 0 || attemptDelaysMs.Any(delay => delay < 0))
            throw new ArgumentException("at least one non-negative attempt delay is required", nameof(attemptDelaysMs));
        if (delayedRetryDelayMs < 0)
            throw new ArgumentOutOfRangeException(nameof(delayedRetryDelayMs));

        _rpc = rpc;
        _metrics = metrics;
        _attemptDelaysMs = attemptDelaysMs.ToArray();
        _delayedRetryDelayMs = delayedRetryDelayMs;
        var root = ResolveDataDir(cfg.Runtime.DataDir);
        _pendingDir = Path.Combine(root, "pending-blocks");
        _failedDir = Path.Combine(root, "failed-blocks");
        Directory.CreateDirectory(_pendingDir);
        Directory.CreateDirectory(_failedDir);
    }

    public string PendingDir => _pendingDir;
    internal bool IsStopped => _stopTask?.IsCompletedSuccessfully == true;
    internal int DelayedRetryCount => Volatile.Read(ref _metrics.BlocksRetrying);

    /// <summary>Optional hook after submitblock accepted (e.g. refresh GBT).</summary>
    public void SetOnAccepted(Func<CancellationToken, Task> onAccepted) => _onAccepted = onAccepted;

    /// <summary>
    /// Wake a block waiting for its P2P-announced parent after Core publishes an
    /// authoritative template on the new chain tip.
    /// </summary>
    public void NotifyChainStateChanged()
    {
        TaskCompletionSource signal;
        lock (_chainStateLock)
        {
            signal = _chainStateChanged;
            _chainStateChanged = NewChainStateSignal();
            _chainStateVersion++;
        }
        signal.TrySetResult();
    }

    public Task StartAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_lifecycleLock)
        {
            if (Volatile.Read(ref _stopping) != 0)
                throw new InvalidOperationException("block submit queue is stopping");
            if (Volatile.Read(ref _started) != 0)
                return Task.CompletedTask;

            RecoverPending();
            Volatile.Write(ref _started, 1);
        }
        SoloLog.Info("block submit queue ready",
            ("mode", "parallel_submit_and_persist"),
            ("pending_dir", _pendingDir),
            ("failed_dir", _failedDir));
        return Task.CompletedTask;
    }

    /// <summary>
    /// Stop admitting candidates and cancel retry waits. Allow in-flight calls to
    /// drain up to the deadline. Never cancel the final recovery write.
    /// </summary>
    public Task StopAsync(TimeSpan? drainTimeout = null)
    {
        var timeout = drainTimeout ?? TimeSpan.FromMinutes(2);
        if (timeout < TimeSpan.Zero || timeout.TotalMilliseconds > uint.MaxValue - 1)
            throw new ArgumentOutOfRangeException(nameof(drainTimeout));
        lock (_lifecycleLock)
            return _stopTask ??= StopCoreAsync(timeout);
    }

    public Task EnqueueFoundBlockAsync(string blockHex, string blockHashHex, uint height)
    {
        if (!IsValidBlockHex(blockHex, blockHashHex))
            throw new ArgumentException("block hex/hash is malformed or does not match the header");

        var hash = blockHashHex.ToLowerInvariant();
        // Block hex from ShareValidator/Hex.Encode is already lowercase; avoid a full-string copy.
        var pending = new PendingBlock
        {
            Height = height,
            Hash = hash,
            BlockHex = blockHex,
            CreatedAtUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
            FromDisk = false
        };

        return Admit(pending);
    }

    public Task EnqueueFoundBlockAsync(BlockCandidate block, string blockHashHex, uint height)
    {
        ArgumentNullException.ThrowIfNull(block);
        if (!IsValidBlockBytes(block.Bytes.Span, blockHashHex))
            throw new ArgumentException(
                "block hash is malformed or does not match the header", nameof(blockHashHex));

        var hash = blockHashHex.ToLowerInvariant();
        var pending = new PendingBlock
        {
            Height = height,
            Hash = hash,
            Candidate = block,
            CreatedAtUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
            FromDisk = false
        };

        return Admit(pending);
    }

    private Task Admit(PendingBlock pending)
    {
        lock (_lifecycleLock)
        {
            if (_stopping != 0 || _started == 0)
                throw new InvalidOperationException("block submit queue is not running");
            if (_active.TryGetValue(pending.Hash, out var existing))
                return existing.SafeToAcknowledge.Task;
            StartCandidate(pending);
            return pending.SafeToAcknowledge.Task;
        }
    }

    // Called with _lifecycleLock held, including during startup recovery.
    private void StartCandidate(PendingBlock pending)
    {
        _active.Add(pending.Hash, pending);
        Interlocked.Increment(ref _metrics.BlocksPending);
        if (pending.FromDisk)
            pending.SafeToAcknowledge.TrySetResult();
        pending.Worker = Task.Run(() => ProcessCandidateAsync(pending));
    }

    private void RecoverPending()
    {
        string[] files;
        string[] tempFiles;
        try
        {
            files = Directory.GetFiles(_pendingDir, "*.json");
            tempFiles = Directory.GetFiles(_pendingDir, "*.json.tmp");
        }
        catch (Exception ex)
        {
            throw new IOException($"Cannot scan pending blocks in {_pendingDir}", ex);
        }

        if (files.Length == 0 && tempFiles.Length == 0)
            return;

        var candidatePaths = new HashSet<string>(files, StringComparer.Ordinal);
        foreach (var tempFile in tempFiles)
            candidatePaths.Add(tempFile[..^4]);
        files = candidatePaths.ToArray();
        Array.Sort(files, StringComparer.Ordinal);
        SoloLog.Alert("recovering pending blocks from disk", ("count", files.Length), ("dir", _pendingDir));

        foreach (var file in files)
        {
            var tempFile = file + ".tmp";
            PendingBlock? pending;
            if (File.Exists(file) && TryLoadPending(file, out pending))
            {
                DeleteStaleTemp(tempFile);
            }
            else
            {
                if (!File.Exists(tempFile) || !TryLoadPending(tempFile, out pending))
                    continue;

                try
                {
                    File.Move(tempFile, file, overwrite: true);
                    SoloLog.Alert("recovered pending block temp file", ("path", file));
                }
                catch (Exception ex)
                {
                    SoloLog.Alert("could not rename validated candidate, submitting from temp file",
                        ("path", tempFile), ("error", ex.Message));
                }
            }

            pending!.Hash = pending.Hash.ToLowerInvariant();
            pending.BlockHex = pending.BlockHex.ToLowerInvariant();
            pending.FromDisk = true;
            StartCandidate(pending);
            SoloLog.Alert("re-queued pending block", ("height", pending.Height), ("hash", pending.Hash));
        }
    }

    private static bool TryLoadPending(string path, out PendingBlock? pending)
    {
        pending = null;
        try
        {
            var json = File.ReadAllText(path);
            pending = JsonSerializer.Deserialize<PendingBlock>(json, JsonOpts);
            var fileHash = PendingHashFromPath(path);
            if (pending != null && fileHash != null &&
                string.Equals(fileHash, pending.Hash, StringComparison.OrdinalIgnoreCase) &&
                IsValidBlockHex(pending.BlockHex, pending.Hash))
                return true;

            SoloLog.Alert("skip corrupt pending block file", ("path", path));
        }
        catch (Exception ex)
        {
            SoloLog.Alert("failed to load pending block", ("path", path), ("error", ex.Message));
        }
        pending = null;
        return false;
    }

    private static void DeleteStaleTemp(string tempFile)
    {
        if (!File.Exists(tempFile))
            return;
        try
        {
            File.Delete(tempFile);
        }
        catch (Exception ex)
        {
            SoloLog.Warn("failed to remove stale pending block temp file",
                ("path", tempFile), ("error", ex.Message));
        }
    }

    private async Task ProcessCandidateAsync(PendingBlock pending)
    {
        var first = !pending.FromDisk;
        var attempt = 0;
        var terminal = false;
        var countedPending = true;
        try
        {
            while (true)
            {
                // Start the write independently: encoding and Flush(true) may block.
                var persistence = pending.FromDisk ? Task.CompletedTask : Task.Run(() => PersistAsync(pending));
                var slots = first ? _firstAttempts : _retries;
                long generation;
                string? result = null;
                Exception? failure = null;
                var accepted = false;
                try
                {
                    generation = GetChainStateVersion();
                    var ct = first ? _rpcCts.Token : _retryCts.Token;
                    await slots.WaitAsync(ct).ConfigureAwait(false);
                    try
                    {
                        if (first)
                            _metrics.RecordFirstSubmit(Stopwatch.GetTimestamp() - pending.QueuedAt);
                        result = pending.Candidate != null
                            ? await _rpc.SubmitBlockAsync(pending.Candidate, ct).ConfigureAwait(false)
                            : await _rpc.SubmitBlockAsync(pending.BlockHex, ct).ConfigureAwait(false);
                    }
                    finally
                    {
                        slots.Release();
                    }
                    accepted = result == null || string.Equals(result, "duplicate", StringComparison.OrdinalIgnoreCase);
                    if (accepted)
                        Acknowledge(pending);
                }
                catch (OperationCanceledException) when (_stopping != 0)
                {
                    return;
                }
                catch (Exception ex)
                {
                    generation = GetChainStateVersion();
                    failure = ex;
                    SoloLog.Warn("submitblock attempt failed", ("hash", pending.Hash), ("error", ex.Message));
                }
                finally
                {
                    // An accepted block must never be resurrected by a late writer.
                    await persistence.ConfigureAwait(false);
                }

                if (accepted)
                {
                    terminal = true;
                    DeletePending(pending.Hash);
                    var status = result == null ? "submitted" : "duplicate";
                    _metrics.RecordBlock(pending.Height, pending.Hash, status);
                    SoloLog.Info(result == null ? "submitblock accepted" : "submitblock duplicate",
                        ("height", pending.Height), ("hash", pending.Hash));
                    if (result == null)
                    {
                        // Keep the worker registered for deduplication and shutdown during refresh.
                        Interlocked.Decrement(ref _metrics.BlocksPending);
                        countedPending = false;
                        await InvokeOnAcceptedAsync(_rpcCts.Token).ConfigureAwait(false);
                    }
                    return;
                }

                if (!pending.FromDisk)
                    pending.SafeToAcknowledge.TrySetException(new IOException(
                        "block not persisted and Core has not accepted it", failure));

                var missingParent = IsMissingParentResult(result);
                var timeTooNew = string.Equals(result, "time-too-new", StringComparison.OrdinalIgnoreCase);
                if (failure == null && !missingParent && !timeTooNew && !IsInconclusiveResult(result))
                {
                    _metrics.RecordBlock(pending.Height, pending.Hash, "rejected");
                    SoloLog.Alert("submitblock rejected", ("hash", pending.Hash), ("reason", result));
                    terminal = ArchiveFailed(pending, result!);
                    return;
                }

                if (IsInconclusiveResult(result) && !pending.CountedInconclusive)
                {
                    _metrics.RecordBlock(pending.Height, pending.Hash, "inconclusive");
                    pending.CountedInconclusive = true;
                }
                if (missingParent)
                    SoloLog.Warn("submitblock waiting for parent block", ("hash", pending.Hash));
                if (timeTooNew)
                    SoloLog.Warn("submitblock waiting for block timestamp", ("hash", pending.Hash));

                first = false;
                var delay = ++attempt < _attemptDelaysMs.Length ? _attemptDelaysMs[attempt] : _delayedRetryDelayMs;
                if (attempt == _attemptDelaysMs.Length && !pending.CountedInconclusive)
                    _metrics.RecordBlock(pending.Height, pending.Hash, "submit_failed");
                Interlocked.Increment(ref _metrics.BlocksRetrying);
                try
                {
                    if (missingParent)
                        await WaitForChainStateOrDelayAsync(delay, generation, _retryCts.Token).ConfigureAwait(false);
                    else
                        await Task.Delay(delay, _retryCts.Token).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Decrement(ref _metrics.BlocksRetrying);
                }
            }
        }
        catch (OperationCanceledException) when (_stopping != 0)
        {
            // Shutdown owns the remaining recovery write below.
        }
        catch (Exception ex)
        {
            SoloLog.Alert("candidate worker failed", ("hash", pending.Hash), ("error", ex.Message));
        }
        finally
        {
            if (!terminal && !pending.FromDisk)
                await PersistAsync(pending).ConfigureAwait(false);
            if (!terminal && !pending.FromDisk)
            {
                var failure = new IOException($"no durable copy of block {pending.Hash}");
                pending.SafeToAcknowledge.TrySetException(failure);
                // Keep the only remaining copy reachable. StopAsync must not report success.
                throw failure;
            }
            lock (_lifecycleLock)
                _active.Remove(pending.Hash);
            if (countedPending)
                Interlocked.Decrement(ref _metrics.BlocksPending);
        }
    }

    private void Acknowledge(PendingBlock pending)
    {
        lock (_lifecycleLock)
        {
            // If both paths initially failed, a later miner retry can now succeed.
            if (pending.SafeToAcknowledge.Task.IsFaulted)
                pending.SafeToAcknowledge = new(TaskCreationOptions.RunContinuationsAsynchronously);
            pending.SafeToAcknowledge.TrySetResult();
        }
    }

    private async Task WaitForChainStateOrDelayAsync(
        int delayMs, long observedVersion, CancellationToken ct)
    {
        Task signalTask;
        lock (_chainStateLock)
        {
            if (_chainStateVersion != observedVersion)
                return;
            signalTask = _chainStateChanged.Task;
        }

        try
        {
            await signalTask
                .WaitAsync(TimeSpan.FromMilliseconds(delayMs), ct)
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // Periodic retry remains the fallback if no authoritative GBT arrives.
        }
    }

    private static TaskCompletionSource NewChainStateSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private long GetChainStateVersion()
    {
        lock (_chainStateLock)
            return _chainStateVersion;
    }

    internal static bool IsMissingParentResult(string? result) =>
        string.Equals(result, "prev-blk-not-found", StringComparison.OrdinalIgnoreCase);

    internal static bool IsInconclusiveResult(string? result) =>
        string.Equals(result, "inconclusive", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(result, "duplicate-inconclusive", StringComparison.OrdinalIgnoreCase);

    private async Task StopCoreAsync(TimeSpan drainTimeout)
    {
        // Admission is closed under _lifecycleLock before taking this snapshot.
        Volatile.Write(ref _stopping, 1);
        var workers = Task.WhenAll(_active.Values.Select(x => x.Worker));
        _retryCts.Cancel();
        _rpcCts.CancelAfter(drainTimeout);
        try
        {
            await workers.ConfigureAwait(false);
        }
        finally
        {
            _rpcCts.Dispose();
            _retryCts.Dispose();
            _firstAttempts.Dispose();
            _retries.Dispose();
        }
    }

    private async Task PersistAsync(PendingBlock pending)
    {
        try
        {
            // A stale/corrupt file with the same name is not proof of durability.
            await WritePendingAtomicAsync(PathForPending(pending.Hash), pending).ConfigureAwait(false);
            pending.FromDisk = true;
            Acknowledge(pending);
        }
        catch (Exception ex)
        {
            Interlocked.Increment(ref _metrics.BlockPersistFailures);
            SoloLog.Alert("failed to persist block candidate", ("hash", pending.Hash), ("error", ex.Message));
        }
    }

    private async Task InvokeOnAcceptedAsync(CancellationToken ct)
    {
        if (Volatile.Read(ref _stopping) != 0)
            return;
        var hook = _onAccepted;
        if (hook == null)
            return;
        try
        {
            await hook(ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            SoloLog.Warn("post-submit hook failed", ("error", ex.Message));
        }
    }

    private string PathForPending(string hash)
    {
        if (!IsHash256Hex(hash))
            throw new ArgumentException("block hash must be exactly 32 bytes of hex", nameof(hash));
        return Path.Combine(_pendingDir, $"{hash.ToLowerInvariant()}.json");
    }

    private static string? PendingHashFromPath(string path)
    {
        var fileName = Path.GetFileName(path);
        const string finalSuffix = ".json";
        const string tempSuffix = ".json.tmp";
        string hash;
        if (fileName.EndsWith(tempSuffix, StringComparison.OrdinalIgnoreCase))
            hash = fileName[..^tempSuffix.Length];
        else if (fileName.EndsWith(finalSuffix, StringComparison.OrdinalIgnoreCase))
            hash = fileName[..^finalSuffix.Length];
        else
            return null;

        // Files created by this process are canonical lowercase. Reject aliases so
        // cleanup can never target a different path on a case-sensitive filesystem.
        return hash.Equals(hash.ToLowerInvariant(), StringComparison.Ordinal) &&
               IsHash256Hex(hash)
            ? hash
            : null;
    }

    private static bool IsValidBlockHex(string? blockHex, string? blockHashHex)
    {
        if (blockHex == null || blockHex.Length < 162 ||
            !BitcoinEncoding.IsExactHex(blockHex.AsSpan()) || !IsHash256Hex(blockHashHex))
            return false;

        Span<byte> header = stackalloc byte[80];
        return BitcoinEncoding.TryDecodeExactHex(blockHex.AsSpan(0, 160), header) &&
               HeaderMatchesHash(header, blockHashHex!);
    }

    private static bool IsValidBlockBytes(ReadOnlySpan<byte> blockBytes, string? blockHashHex) =>
        blockBytes.Length >= 81 && IsHash256Hex(blockHashHex) &&
        HeaderMatchesHash(blockBytes[..80], blockHashHex!);

    private static bool IsHash256Hex(string? hash)
    {
        if (hash == null || hash.Length != 64)
            return false;
        Span<byte> decoded = stackalloc byte[32];
        return BitcoinEncoding.TryDecodeExactHex(hash.AsSpan(), decoded);
    }

    private static bool HeaderMatchesHash(ReadOnlySpan<byte> header, string hashHex)
    {
        Span<byte> expectedBe = stackalloc byte[32];
        Span<byte> actualLe = stackalloc byte[32];
        if (!BitcoinEncoding.TryDecodeExactHex(hashHex.AsSpan(), expectedBe))
            return false;
        BitcoinEncoding.DoubleSha256(header, actualLe);
        for (var i = 0; i < 32; i++)
        {
            if (actualLe[i] != expectedBe[31 - i])
                return false;
        }
        return true;
    }

    private static async Task WritePendingAtomicAsync(string path, PendingBlock pending)
    {
        var dir = Path.GetDirectoryName(path)!;
        Directory.CreateDirectory(dir);
        var tmp = path + ".tmp";
        await using (var fs = new FileStream(tmp, FileMode.Create, FileAccess.Write, FileShare.None,
                         bufferSize: 64 * 1024, useAsync: true))
        {
            await using var writer = new Utf8JsonWriter(fs);
            writer.WriteStartObject();
            writer.WriteNumber("height", pending.Height);
            writer.WriteString("hash", pending.Hash);
            writer.WriteNumber("createdAtUnix", pending.CreatedAtUnix);
            writer.WritePropertyName("blockHex");
            if (pending.Candidate == null)
                writer.WriteStringValue(pending.BlockHex);
            else
            {
                // Preserve the recovery format without allocating a full UTF-16 block.
                var bytes = pending.Candidate.Bytes;
                var buffer = ArrayPool<byte>.Shared.Rent(Math.Min(bytes.Length, 64 * 1024) * 2);
                try
                {
                    while (!bytes.IsEmpty)
                    {
                        var count = Math.Min(bytes.Length, buffer.Length / 2);
                        if (!Convert.TryToHexStringLower(bytes.Span[..count], buffer, out var written))
                            throw new InvalidOperationException("block hex buffer too short");
                        bytes = bytes[count..];
                        writer.WriteStringValueSegment(buffer.AsSpan(0, written), bytes.IsEmpty);
                        await writer.FlushAsync().ConfigureAwait(false);
                    }
                }
                finally { ArrayPool<byte>.Shared.Return(buffer); }
            }
            writer.WriteEndObject();
            await writer.FlushAsync().ConfigureAwait(false);
            fs.Flush(flushToDisk: true);
        }
        File.Move(tmp, path, overwrite: true);
    }

    private void DeletePending(string hash)
    {
        var path = PathForPending(hash);
        try
        {
            if (File.Exists(path))
                File.Delete(path);
            var tmp = path + ".tmp";
            if (File.Exists(tmp))
                File.Delete(tmp);
        }
        catch (Exception ex)
        {
            SoloLog.Warn("failed to delete pending block file", ("path", path), ("error", ex.Message));
        }
    }

    private bool ArchiveFailed(PendingBlock pending, string reason)
    {
        var pendingPath = PathForPending(pending.Hash);
        var failedPath = Path.Combine(_failedDir, $"{pending.Hash}.json");
        try
        {
            var archived = new FailedBlock
            {
                Height = pending.Height,
                Hash = pending.Hash,
                BlockHex = pending.GetBlockHex(),
                CreatedAtUnix = pending.CreatedAtUnix,
                FailedAtUnix = DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                Reason = reason
            };
            var tempPath = failedPath + ".tmp";
            using (var fs = new FileStream(tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                JsonSerializer.Serialize(fs, archived, JsonOpts);
                fs.Flush(flushToDisk: true);
            }
            File.Move(tempPath, failedPath, overwrite: true);
            DeletePending(pending.Hash);
            return true;
        }
        catch (Exception ex)
        {
            SoloLog.Alert("failed to archive rejected block",
                ("hash", pending.Hash),
                ("error", ex.Message),
                ("pending", pendingPath));
            return false;
        }
    }

    private static string ResolveDataDir(string dataDir)
    {
        if (string.IsNullOrWhiteSpace(dataDir))
            dataDir = "data";
        if (Path.IsPathRooted(dataDir))
            return dataDir;
        return Path.GetFullPath(Path.Combine(Directory.GetCurrentDirectory(), dataDir));
    }

    private sealed class PendingBlock
    {
        public uint Height { get; set; }
        public string Hash { get; set; } = "";
        public string BlockHex { get; set; } = "";
        [JsonIgnore] public BlockCandidate? Candidate { get; set; }
        public long CreatedAtUnix { get; set; }
        [JsonIgnore] public bool FromDisk { get; set; }
        [JsonIgnore] public bool CountedInconclusive { get; set; }
        [JsonIgnore] public long QueuedAt { get; } = Stopwatch.GetTimestamp();
        [JsonIgnore] public Task Worker { get; set; } = Task.CompletedTask;
        [JsonIgnore] public TaskCompletionSource SafeToAcknowledge { get; set; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public string GetBlockHex()
        {
            if (!string.IsNullOrEmpty(BlockHex))
                return BlockHex;
            return BlockHex = Candidate?.GetHex() ??
                throw new InvalidOperationException("pending block has no serialized payload");
        }
    }

    private sealed class FailedBlock
    {
        public uint Height { get; set; }
        public string Hash { get; set; } = "";
        public string BlockHex { get; set; } = "";
        public long CreatedAtUnix { get; set; }
        public long FailedAtUnix { get; set; }
        public string Reason { get; set; } = "";
    }
}
