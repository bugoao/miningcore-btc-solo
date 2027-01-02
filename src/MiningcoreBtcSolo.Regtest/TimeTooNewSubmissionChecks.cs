using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Share;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Util;

namespace MiningcoreBtcSolo.Regtest;

internal static class TimeTooNewSubmissionChecks
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    public static async Task RunAsync()
    {
        var checks = new (string Name, Func<Task> Check)[]
        {
            ("repeated time-too-new retries the same candidate until accepted",
                test_candidate_when_repeated_time_too_new_returns_accepted_once),
            ("shutdown preserves a binary future block for disk replay",
                test_binary_candidate_when_shutdown_interrupts_future_retry_returns_recoverable_file),
            ("storage failure withholds ACK and preserves a future binary block through shutdown",
                test_binary_candidate_when_storage_fails_and_time_is_future_returns_recoverable_owner),
            ("future retry followed by bad-txnmrklroot archives the permanent reason",
                () => test_candidate_when_future_then_permanent_rejection_returns_failed_file("bad-txnmrklroot")),
            ("future retry followed by time-too-old archives the permanent reason",
                () => test_candidate_when_future_then_permanent_rejection_returns_failed_file("time-too-old")),
            ("direct acceptance finishes without a retry",
                test_candidate_when_first_response_accepts_returns_completed_once),
            ("a suffix does not match the recoverable reason",
                () => test_candidate_when_reason_is_not_exact_returns_failed_file("time-too-new-extra")),
            ("a prefix does not match the recoverable reason",
                () => test_candidate_when_reason_is_not_exact_returns_failed_file("prefix-time-too-new"))
        };
        var failures = new List<string>();
        foreach (var (name, check) in checks)
        {
            try
            {
                await check();
                Console.WriteLine($"PASS time-too-new submission: {name}");
            }
            catch (Exception ex)
            {
                failures.Add(name);
                Console.WriteLine($"FAIL time-too-new submission: {name}: {ex.Message}");
            }
        }
        if (failures.Count != 0)
            throw new InvalidOperationException(
                $"Time-too-new submission checks failed ({failures.Count}/{checks.Length}): {string.Join(", ", failures)}");
    }

    private static async Task test_candidate_when_repeated_time_too_new_returns_accepted_once()
    {
        await using var fixture = new Fixture();
        var block = CreateBlock(41);
        await fixture.StartAsync();
        await fixture.Queue.EnqueueFoundBlockAsync(block.Hex, block.Hash, 101).WaitAsync(Timeout);
        foreach (var reason in new[] { "time-too-new", "TIME-TOO-NEW" })
        {
            using var request = await fixture.ReceiveAsync(block);
            AssertPending(fixture, block);
            AssertNoTerminalOrInconclusiveResult(fixture.Metrics);
            await request.ReplyAsync(reason);
        }
        // Receiving this request proves both previous refusals reached retry handling.
        using var accepted = await fixture.ReceiveAsync(block);
        AssertPending(fixture, block);
        AssertNoTerminalOrInconclusiveResult(fixture.Metrics);
        await fixture.Queue.EnqueueFoundBlockAsync(block.Hex, block.Hash, 101).WaitAsync(Timeout);
        await accepted.ReplyAsync(null);
        await AssertAcceptedAsync(fixture, block, expectedRequests: 3);
    }

    private static async Task test_binary_candidate_when_shutdown_interrupts_future_retry_returns_recoverable_file()
    {
        await using var fixture = new Fixture(longBackoff: true);
        var block = CreateBlock(42);
        await fixture.StartAsync();
        await fixture.Queue.EnqueueFoundBlockAsync(
            new BlockCandidate(Hex.Decode(block.Hex)), block.Hash, 102).WaitAsync(Timeout);
        using (var request = await fixture.ReceiveAsync(block))
            await request.ReplyAsync("time-too-new");
        await WaitUntilAsync(() => fixture.Queue.DelayedRetryCount == 1,
            "future block never entered its cancellable retry wait");
        AssertPending(fixture, block);
        if (fixture.Metrics.BlocksAccepted != 0 ||
            fixture.Metrics.GetBlocks().Any(item => item.result is "rejected" or "inconclusive"))
            throw new InvalidOperationException("future block was accepted or classified as a terminal/inconclusive result");

        // The 60-second backoff must be cancelled, rather than awaited, on stop.
        await fixture.Queue.StopAsync(TimeSpan.Zero).WaitAsync(Timeout);
        if (!fixture.Queue.IsStopped || fixture.Queue.DelayedRetryCount != 0 ||
            fixture.Metrics.BlocksPending != 0 || fixture.RequestCount != 1)
            throw new InvalidOperationException("shutdown did not release the future-block retry owner");
        AssertPendingFile(fixture.PendingPath(block), block);
        AssertNoFailedFiles(fixture);

        await fixture.RestartAsync();
        using (var replay = await fixture.ReceiveAsync(block))
        {
            AssertPending(fixture, block);
            await replay.ReplyAsync(null);
        }
        await AssertAcceptedAsync(fixture, block, expectedRequests: 2);
    }

    private static async Task test_binary_candidate_when_storage_fails_and_time_is_future_returns_recoverable_owner()
    {
        await using var fixture = new Fixture(longBackoff: true);
        var block = CreateBlock(46);
        await fixture.StartAsync();
        Directory.Delete(fixture.Queue.PendingDir);
        File.WriteAllText(fixture.Queue.PendingDir, "storage offline");
        try
        {
            var ack = fixture.Queue.EnqueueFoundBlockAsync(
                new BlockCandidate(Hex.Decode(block.Hex)), block.Hash, 106);
            using (var request = await fixture.ReceiveAsync(block))
                await request.ReplyAsync("time-too-new");
            try
            {
                await ack.WaitAsync(Timeout);
                throw new InvalidOperationException("future block received a success ACK without storage or Core acceptance");
            }
            catch (IOException) { }
            await WaitUntilAsync(() => fixture.Queue.DelayedRetryCount == 1,
                "unpersisted future block lost its retry owner");
            if (fixture.Metrics.BlocksPending != 1 || fixture.Metrics.BlocksAccepted != 0 ||
                fixture.Metrics.BlockPersistFailures == 0 ||
                fixture.Metrics.GetBlocks().Any(item => item.result is "rejected" or "inconclusive"))
                throw new InvalidOperationException("storage failure discarded or misclassified the future candidate");
            AssertNoFailedFiles(fixture);
        }
        finally
        {
            File.Delete(fixture.Queue.PendingDir);
            Directory.CreateDirectory(fixture.Queue.PendingDir);
        }
        await fixture.Queue.StopAsync(TimeSpan.Zero).WaitAsync(Timeout);
        if (fixture.Queue.DelayedRetryCount != 0 || fixture.Metrics.BlocksPending != 0 || fixture.RequestCount != 1)
            throw new InvalidOperationException("shutdown retained the unpersisted retry owner");
        AssertPendingFile(fixture.PendingPath(block), block);
        AssertNoFailedFiles(fixture);
        await fixture.RestartAsync();
        using (var replay = await fixture.ReceiveAsync(block))
            await replay.ReplyAsync(null);
        await AssertAcceptedAsync(fixture, block, expectedRequests: 2);
    }

    private static async Task test_candidate_when_future_then_permanent_rejection_returns_failed_file(string reason)
    {
        await using var fixture = new Fixture();
        var block = CreateBlock(43);
        await fixture.StartAsync();
        await fixture.Queue.EnqueueFoundBlockAsync(block.Hex, block.Hash, 103).WaitAsync(Timeout);
        using (var future = await fixture.ReceiveAsync(block))
            await future.ReplyAsync("time-too-new");
        using (var permanent = await fixture.ReceiveAsync(block))
        {
            AssertPending(fixture, block);
            AssertNoTerminalOrInconclusiveResult(fixture.Metrics);
            await permanent.ReplyAsync(reason);
        }
        await AssertArchivedAsync(fixture, block, reason, expectedRequests: 2);
    }

    private static async Task test_candidate_when_first_response_accepts_returns_completed_once()
    {
        await using var fixture = new Fixture();
        var block = CreateBlock(44);
        await fixture.StartAsync();
        await fixture.Queue.EnqueueFoundBlockAsync(block.Hex, block.Hash, 104).WaitAsync(Timeout);
        using (var accepted = await fixture.ReceiveAsync(block))
            await accepted.ReplyAsync(null);
        await AssertAcceptedAsync(fixture, block, expectedRequests: 1);
    }

    private static async Task test_candidate_when_reason_is_not_exact_returns_failed_file(string reason)
    {
        await using var fixture = new Fixture();
        var block = CreateBlock(45);
        await fixture.StartAsync();
        await fixture.Queue.EnqueueFoundBlockAsync(block.Hex, block.Hash, 105).WaitAsync(Timeout);
        using (var rejected = await fixture.ReceiveAsync(block))
            await rejected.ReplyAsync(reason);
        await AssertArchivedAsync(fixture, block, reason, expectedRequests: 1);
    }

    private static void AssertPending(Fixture fixture, (string Hex, string Hash) block)
    {
        if (fixture.Metrics.BlocksPending != 1 || fixture.Metrics.BlocksAccepted != 0 ||
            Directory.GetFiles(fixture.Queue.PendingDir, "*.json").Length != 1)
            throw new InvalidOperationException("retry did not retain exactly one unaccepted candidate");
        AssertPendingFile(fixture.PendingPath(block), block);
        AssertNoFailedFiles(fixture);
    }

    private static void AssertPendingFile(string path, (string Hex, string Hash) block)
    {
        if (!File.Exists(path))
            throw new InvalidOperationException("candidate lost its durable pending file");
        using var saved = JsonDocument.Parse(File.ReadAllBytes(path));
        if (saved.RootElement.GetProperty("hash").GetString() != block.Hash ||
            saved.RootElement.GetProperty("blockHex").GetString() != block.Hex)
            throw new InvalidOperationException("durable candidate hash or serialized payload changed");
    }

    private static void AssertNoTerminalOrInconclusiveResult(MetricsStore metrics)
    {
        if (metrics.BlocksAccepted != 0 || metrics.GetBlocks().Count != 0)
            throw new InvalidOperationException("future refusal was recorded as a completed/inconclusive block");
    }

    private static void AssertNoFailedFiles(Fixture fixture)
    {
        if (Directory.GetFiles(fixture.FailedDir, "*.json").Length != 0)
            throw new InvalidOperationException("recoverable future block was archived as failed");
    }

    private static async Task AssertAcceptedAsync(Fixture fixture, (string Hex, string Hash) block, int expectedRequests)
    {
        await WaitUntilAsync(() => fixture.Metrics.BlocksAccepted == 1 && fixture.Metrics.BlocksPending == 0 &&
                                  fixture.AcceptedHooks == 1,
            "accepted response did not finalize the candidate");
        await fixture.Queue.StopAsync(TimeSpan.Zero).WaitAsync(Timeout);
        var events = fixture.Metrics.GetBlocks();
        if (fixture.RequestCount != expectedRequests || fixture.AcceptedHooks != 1 ||
            fixture.Metrics.BlocksSubmitted != 1 || fixture.Metrics.BlocksAccepted != 1 ||
            fixture.Metrics.BlocksPending != 0 || fixture.Metrics.BlocksRetrying != 0 ||
            events.Count != 1 || events[0].hash != block.Hash || events[0].result != "submitted" ||
            File.Exists(fixture.PendingPath(block)))
            throw new InvalidOperationException("accepted candidate was not finalized and counted exactly once");
        AssertNoFailedFiles(fixture);
    }

    private static async Task AssertArchivedAsync(
        Fixture fixture, (string Hex, string Hash) block, string reason, int expectedRequests)
    {
        var failedPath = Path.Combine(fixture.FailedDir, block.Hash + ".json");
        await WaitUntilAsync(() => File.Exists(failedPath) && fixture.Metrics.BlocksPending == 0,
            "permanent refusal was retried instead of archived");
        await fixture.Queue.StopAsync(TimeSpan.Zero).WaitAsync(Timeout);
        using var saved = JsonDocument.Parse(await File.ReadAllBytesAsync(failedPath));
        var events = fixture.Metrics.GetBlocks();
        if (fixture.RequestCount != expectedRequests || fixture.Metrics.BlocksAccepted != 0 ||
            fixture.AcceptedHooks != 0 || fixture.Metrics.BlocksRetrying != 0 ||
            saved.RootElement.GetProperty("reason").GetString() != reason ||
            saved.RootElement.GetProperty("hash").GetString() != block.Hash ||
            saved.RootElement.GetProperty("blockHex").GetString() != block.Hex ||
            events.Count != 1 || events[0].result != "rejected" ||
            File.Exists(fixture.PendingPath(block)))
            throw new InvalidOperationException("permanent refusal did not preserve its original reason/payload");
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string failure)
    {
        var elapsed = Stopwatch.StartNew();
        while (!condition() && elapsed.Elapsed < Timeout)
            await Task.Delay(10);
        if (!condition())
            throw new InvalidOperationException(failure);
    }

    private static (string Hex, string Hash) CreateBlock(byte seed)
    {
        var bytes = new byte[81];
        for (var i = 0; i < 80; i++) bytes[i] = (byte)(seed + i * 17);
        bytes[80] = 1;
        var hash = BitcoinEncoding.DoubleSha256(bytes.AsSpan(0, 80));
        return (Hex.Encode(bytes), Hex.Encode(Hex.ReverseCopy(hash)));
    }

    private sealed class Fixture : IAsyncDisposable
    {
        private readonly DirectoryInfo _root = Directory.CreateTempSubdirectory("solo-future-submit-");
        private readonly HttpListener _listener = new();
        private readonly BitcoinRpcClient _rpc;
        private readonly bool _longBackoff;
        private Task<HttpListenerContext>? _receive;
        private int _acceptedHooks;

        public Fixture(bool longBackoff = false)
        {
            _longBackoff = longBackoff;
            using var probe = new TcpListener(IPAddress.Loopback, 0);
            probe.Start();
            var port = ((IPEndPoint)probe.LocalEndpoint).Port;
            probe.Stop();
            var url = $"http://127.0.0.1:{port}/";
            _listener.Prefixes.Add(url);
            _listener.Start();
            _rpc = new BitcoinRpcClient(url, "fixture", "fixture", requestTimeoutSecs: 15);
            Queue = CreateQueue();
        }

        public BlockSubmitQueue Queue { get; private set; }
        public MetricsStore Metrics { get; private set; } = new();
        public string FailedDir => Path.Combine(_root.FullName, "failed-blocks");
        public int RequestCount { get; private set; }
        public int AcceptedHooks => Volatile.Read(ref _acceptedHooks);
        public string PendingPath((string Hex, string Hash) block) =>
            Path.Combine(Queue.PendingDir, block.Hash + ".json");

        private BlockSubmitQueue CreateQueue()
        {
            var queue = new BlockSubmitQueue(
                new AppConfig { Runtime = new RuntimeConfig { DataDir = _root.FullName } },
                _rpc, Metrics, _longBackoff ? [0] : [0, 10, 10, 10],
                _longBackoff ? 60_000 : 10);
            queue.SetOnAccepted(_ =>
            {
                Interlocked.Increment(ref _acceptedHooks);
                return Task.CompletedTask;
            });
            return queue;
        }

        public Task StartAsync() => Queue.StartAsync(CancellationToken.None);

        public Task RestartAsync()
        {
            if (!Queue.IsStopped) throw new InvalidOperationException("old queue still owns the pending block");
            Metrics = new MetricsStore();
            Queue = CreateQueue();
            return StartAsync();
        }

        public async Task<Request> ReceiveAsync((string Hex, string Hash) block)
        {
            _receive = _listener.GetContextAsync();
            var context = await _receive.WaitAsync(Timeout);
            _receive = null;
            try
            {
                using var body = await JsonDocument.ParseAsync(context.Request.InputStream).WaitAsync(Timeout);
                if (body.RootElement.GetProperty("method").GetString() != "submitblock" ||
                    body.RootElement.GetProperty("params")[0].GetString() != block.Hex)
                    throw new InvalidOperationException("retry/replay changed the submitted block payload");
                RequestCount++;
                return new Request(context, body.RootElement.GetProperty("id").Clone());
            }
            catch
            {
                context.Response.Abort();
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await Queue.StopAsync(TimeSpan.Zero).WaitAsync(Timeout);
            }
            finally
            {
                _listener.Close();
                if (_receive != null)
                {
                    try { (await _receive).Response.Abort(); }
                    catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException) { }
                }
                _rpc.Dispose();
                _root.Delete(recursive: true);
            }
        }
    }

    private sealed class Request(HttpListenerContext context, JsonElement id) : IDisposable
    {
        private bool _closed;

        public async Task ReplyAsync(string? result)
        {
            var response = JsonSerializer.SerializeToUtf8Bytes(new { result, error = (object?)null, id });
            context.Response.ContentType = "application/json";
            context.Response.ContentLength64 = response.Length;
            await context.Response.OutputStream.WriteAsync(response);
            context.Response.Close();
            _closed = true;
        }

        public void Dispose()
        {
            if (!_closed) context.Response.Abort();
        }
    }
}
