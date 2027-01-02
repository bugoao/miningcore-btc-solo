using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class TemplateLifecycleChecks
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    public static async Task RunAsync()
    {
        await TestStopWhenStartupRpcIsBlockedCancelsAndJoinsAsync();
        await TestStartAndRefreshWhenAlreadyStoppedAreCancelledAsync();
        await TestCatchupWhenCompletedKeepsServiceRunningUntilStopAsync();
        await TestStopWhenPermanentServiceFaultsPropagatesFailureAsync();
        Console.WriteLine("PASS template shutdown joins blocked startup and rejects later startup/refresh");
    }

    private static async Task TestStopWhenStartupRpcIsBlockedCancelsAndJoinsAsync()
    {
        var root = Directory.CreateTempSubdirectory("solo-template-start-stop-");
        using var listener = Listen(out var url);
        using var rpc = new BitcoinRpcClient(url, "test", "test");
        using var lifetime = new CancellationTokenSource();
        var engine = CreateEngine(root.FullName, rpc);
        var starting = engine.StartAsync(lifetime.Token);
        HttpListenerContext? request = null;
        try
        {
            request = await listener.GetContextAsync().WaitAsync(Deadline);
            using var body = await JsonDocument.ParseAsync(request.Request.InputStream);
            if (body.RootElement.GetProperty("method").GetString() != "getblocktemplate")
                throw new InvalidOperationException("startup did not request a template");

            // The server keeps the response open. Stop must cancel its own RPC and
            // join the startup work, without requiring the caller to cancel first.
            var stopping = engine.StopAsync();
            if (!ReferenceEquals(stopping, engine.StopAsync()))
                throw new InvalidOperationException("concurrent template stops did not share completion");
            await stopping.WaitAsync(Deadline);
            if (!starting.IsCompleted)
                throw new InvalidOperationException(
                    "template stop returned before the blocked startup completed");
            await RequireCancellationAsync(() => starting, "blocked startup");
            await RequireCancellationAsync(
                () => engine.RefreshDirectAsync(TemplateSource.PostSubmit, CancellationToken.None),
                "refresh after startup stop");
        }
        finally
        {
            // Also releases the pre-fix implementation during the RED run.
            lifetime.Cancel();
            request?.Response.Abort();
            try { await starting.WaitAsync(Deadline); }
            catch (OperationCanceledException) { }
            await engine.StopAsync().WaitAsync(Deadline);
            root.Delete(recursive: true);
        }
    }

    private static async Task TestStartAndRefreshWhenAlreadyStoppedAreCancelledAsync()
    {
        var root = Directory.CreateTempSubdirectory("solo-template-stopped-");
        using var listener = Listen(out var url);
        using var rpc = new BitcoinRpcClient(url, "test", "test");
        using var lifetime = new CancellationTokenSource();
        var engine = CreateEngine(root.FullName, rpc);
        try
        {
            await engine.StopAsync().WaitAsync(Deadline);
            await RequireCancellationAsync(() => engine.StartAsync(lifetime.Token), "startup after stop");
            await RequireCancellationAsync(
                () => engine.RefreshDirectAsync(TemplateSource.ZmqHashblock, CancellationToken.None),
                "refresh after stop");
        }
        finally
        {
            lifetime.Cancel();
            listener.Close();
            await engine.StopAsync().WaitAsync(Deadline);
            root.Delete(recursive: true);
        }
    }

    private static async Task RequireCancellationAsync(Func<Task> action, string scenario)
    {
        try
        {
            await action().WaitAsync(Deadline);
        }
        catch (OperationCanceledException)
        {
            return;
        }
        throw new InvalidOperationException($"{scenario} completed without cancellation");
    }

    private static async Task TestCatchupWhenCompletedKeepsServiceRunningUntilStopAsync()
    {
        var root = Directory.CreateTempSubdirectory("solo-template-catchup-stop-");
        using var listener = Listen(out var url);
        using var rpc = new BitcoinRpcClient(url, "test", "test");
        using var lifetime = new CancellationTokenSource();
        var engine = CreateEngine(root.FullName, rpc);
        var catchupServed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        const string parent = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        var held = new List<HttpListenerContext>();
        var directRequests = 0;
        var server = ServeAsync();
        try
        {
            await engine.StartAsync(lifetime.Token).WaitAsync(Deadline);
            var completion = engine.Completion;
            // The finite catch-up normally runs six seconds after startup. A
            // permanent-service supervisor must not treat its return as failure.
            await catchupServed.Task.WaitAsync(TimeSpan.FromSeconds(12));
            await engine.RefreshDirectAsync(TemplateSource.PostSubmit, CancellationToken.None).WaitAsync(Deadline);
            if (completion.IsCompleted)
            {
                await completion;
                throw new InvalidOperationException("template service stopped when startup catch-up completed");
            }
            await Task.WhenAll(Task.Run(lifetime.Cancel), Task.Run(engine.StopAsync)).WaitAsync(Deadline);
            if (!completion.IsCompletedSuccessfully)
                throw new InvalidOperationException("normal template stop did not join permanent services");
        }
        finally
        {
            lifetime.Cancel();
            try
            {
                await engine.StopAsync().WaitAsync(Deadline);
            }
            finally
            {
                foreach (var context in held)
                    context.Response.Abort();
                listener.Close();
                await server.WaitAsync(Deadline);
                root.Delete(recursive: true);
            }
        }

        async Task ServeAsync()
        {
            try
            {
                while (listener.IsListening)
                {
                    var context = await listener.GetContextAsync();
                    using var request = await JsonDocument.ParseAsync(context.Request.InputStream);
                    var method = request.RootElement.GetProperty("method").GetString();
                    object result;
                    var direct = false;
                    if (method == "getblocktemplate")
                    {
                        if (request.RootElement.GetProperty("params")[0].TryGetProperty("longpollid", out _))
                        {
                            held.Add(context);
                            continue;
                        }
                        direct = true;
                        result = new
                        {
                            version = 0x20000000,
                            height = 101,
                            previousblockhash = parent,
                            bits = "207fffff",
                            target = "7fffff" + new string('0', 58),
                            curtime = (uint)DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                            coinbasevalue = 5_000_000_000L,
                            longpollid = parent + "1",
                            transactions = Array.Empty<object>()
                        };
                    }
                    else if (method == "getnetworkhashps")
                        result = 1000.0;
                    else if (method == "getbestblockhash")
                        result = parent;
                    else if (method == "getblockchaininfo")
                        result = new { blocks = 100, bestblockhash = parent };
                    else
                        throw new InvalidOperationException($"unexpected lifecycle RPC {method}");

                    var response = JsonSerializer.SerializeToUtf8Bytes(new
                    {
                        id = request.RootElement.GetProperty("id").GetString(),
                        result,
                        error = (object?)null
                    });
                    context.Response.ContentType = "application/json";
                    context.Response.Close(response, willBlock: false);
                    if (direct && ++directRequests == 2)
                        catchupServed.TrySetResult();
                }
            }
            catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException)
            {
                // The fixture closes the listener after all engine tasks joined.
            }
        }
    }

    private static async Task TestStopWhenPermanentServiceFaultsPropagatesFailureAsync()
    {
        var root = Directory.CreateTempSubdirectory("solo-template-fault-stop-");
        using var listener = Listen(out var url);
        using var rpc = new BitcoinRpcClient(url, "test", "test");
        using var lifetime = new CancellationTokenSource();
        // Inject a permanent-worker startup failure after normal config validation.
        // PeriodicTimer rejects zero; no production fault-injection hook is needed.
        var engine = CreateEngine(root.FullName, rpc, cfg => cfg.Runtime.RpcOutageGraceSecs = 0);
        var starting = engine.StartAsync(lifetime.Token);
        try
        {
            var context = await listener.GetContextAsync().WaitAsync(Deadline);
            using var request = await JsonDocument.ParseAsync(context.Request.InputStream);
            var response = JsonSerializer.SerializeToUtf8Bytes(new
            {
                id = request.RootElement.GetProperty("id").GetString(),
                result = new
                {
                    version = 0x20000000,
                    height = 101,
                    previousblockhash = new string('a', 64),
                    bits = "207fffff",
                    target = "7fffff" + new string('0', 58),
                    curtime = (uint)DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
                    coinbasevalue = 5_000_000_000L,
                    longpollid = new string('a', 64) + "1",
                    transactions = Array.Empty<object>()
                },
                error = (object?)null
            });
            context.Response.Close(response, willBlock: false);
            await starting.WaitAsync(Deadline);
            await RequireWorkerFailureAsync(() => engine.Completion);
            await RequireWorkerFailureAsync(engine.StopAsync);
        }
        finally
        {
            lifetime.Cancel();
            try { await engine.StopAsync().WaitAsync(Deadline); }
            catch (ArgumentOutOfRangeException) { } // The injected worker fault was checked above.
            root.Delete(recursive: true);
        }
    }

    private static async Task RequireWorkerFailureAsync(Func<Task> action)
    {
        try
        {
            await action().WaitAsync(Deadline);
        }
        catch (ArgumentOutOfRangeException)
        {
            return;
        }
        throw new InvalidOperationException("permanent template worker failure was hidden");
    }

    private static TemplateEngine CreateEngine(
        string dataDir, BitcoinRpcClient rpc, Action<AppConfig>? afterValidation = null)
    {
        var cfg = new AppConfig
        {
            NetworkName = "regtest",
            Bitcoind = new BitcoindConfig { RpcUser = "test", RpcPassword = "test" },
            Coinbase = new CoinbaseConfig
            {
                Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, Network.RegTest).ToString()
            },
            Runtime = new RuntimeConfig { DataDir = dataDir }
        };
        cfg.Validate();
        afterValidation?.Invoke(cfg);
        var metrics = new MetricsStore();
        return new TemplateEngine(cfg, rpc, metrics, new BlockSubmitQueue(cfg, rpc, metrics));
    }

    private static HttpListener Listen(out string url)
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        url = $"http://127.0.0.1:{((IPEndPoint)socket.LocalEndpoint).Port}/";
        socket.Stop();
        var listener = new HttpListener();
        listener.Prefixes.Add(url);
        listener.Start();
        return listener;
    }
}
