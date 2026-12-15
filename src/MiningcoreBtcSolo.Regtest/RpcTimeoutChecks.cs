using System.Net;
using System.Net.Sockets;
using System.Text;
using MiningcoreBtcSolo.Rpc;

namespace MiningcoreBtcSolo.Regtest;

internal static class RpcTimeoutChecks
{
    public static async Task RunAsync()
    {
        await Task.WhenAll(
            CheckCookieAsync(),
            CheckSubmitTimeoutAsync(submitTimeoutSecs: null),
            CheckSubmitTimeoutAsync(submitTimeoutSecs: 2),
            CheckNormalRetryAsync(),
            CheckCancellationAsync(longpoll: false),
            CheckCancellationAsync(longpoll: true));
        Console.WriteLine("PASS stalled RPC bodies, ordinary retry, submit timeout and caller cancellation");
    }

    private static async Task CheckCookieAsync()
    {
        using var listener = Listen(out var url);
        using var guard = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var path = Path.Combine(Path.GetTempPath(), $"rpc-{Guid.NewGuid():N}.cookie");
        using var rpc = new BitcoinRpcClient(url, cookieFile: path);
        try
        {
            foreach (var suffix in new[] { "first", "second" })
            {
                var cookie = "__cookie__:" + suffix;
                await File.WriteAllTextAsync(path, cookie + "\r\n", guard.Token);
                var call = rpc.CallAsync<string>("getbestblockhash", ct: guard.Token);
                var context = await listener.GetContextAsync().WaitAsync(guard.Token);
                var expected = "Basic " + Convert.ToBase64String(Encoding.ASCII.GetBytes(cookie));
                if (context.Request.Headers["Authorization"] != expected)
                    throw new InvalidOperationException("RPC request did not use the current cookie");
                await RespondAsync(context, guard.Token);
                if (await call != "ok")
                    throw new InvalidOperationException("RPC cookie response changed");
            }
            foreach (var invalid in new[] { "", "__cookie__:", "__cookie__:line\nextra", "plain", new string('A', 1025) })
            {
                await File.WriteAllTextAsync(path, invalid, guard.Token);
                try
                {
                    await rpc.SubmitBlockAsync("00", guard.Token);
                    throw new InvalidOperationException("invalid RPC cookie accepted");
                }
                catch (InvalidDataException) { }
            }
            File.Delete(path);
            try
            {
                await rpc.SubmitBlockAsync("00", guard.Token);
                throw new InvalidOperationException("RPC kept using a deleted cookie");
            }
            catch (FileNotFoundException) { }
        }
        finally { File.Delete(path); }
        Console.WriteLine("PASS RPC cookie rotation, invalid and missing cookie");
    }

    private static async Task CheckSubmitTimeoutAsync(int? submitTimeoutSecs)
    {
        using var listener = Listen(out var url);
        using var rpc = new BitcoinRpcClient(url, "user", "pass", requestTimeoutSecs: 15,
            submitTimeoutSecs: submitTimeoutSecs);
        var expectedSeconds = submitTimeoutSecs ?? 15;
        using var guard = new CancellationTokenSource(TimeSpan.FromSeconds(expectedSeconds + 8));
        var submit = rpc.SubmitBlockAsync("00", guard.Token);
        var stalled = await StartPartialResponseAsync(listener, guard.Token);
        try
        {
            await submit;
            throw new InvalidOperationException("submitblock accepted a partial response");
        }
        catch (TimeoutException ex) when (ex.Message.Contains("submitblock", StringComparison.Ordinal)) { }
        catch (OperationCanceledException) when (guard.IsCancellationRequested)
        {
            throw new InvalidOperationException($"submitblock body outlived its {expectedSeconds}s request deadline");
        }
        finally { stalled.Abort(); }
    }

    private static async Task CheckNormalRetryAsync()
    {
        using var listener = Listen(out var url);
        using var rpc = new BitcoinRpcClient(url, "user", "pass", requestTimeoutSecs: 15);
        using var guard = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var call = rpc.CallAsync<string>("getbestblockhash", ct: guard.Token);
        var stalled = await StartPartialResponseAsync(listener, guard.Token);
        try
        {
            var retry = await listener.GetContextAsync().WaitAsync(guard.Token);
            await RespondAsync(retry, guard.Token);
            if (await call != "ok")
                throw new InvalidOperationException("ordinary RPC lost the retry result");
        }
        catch (OperationCanceledException) when (guard.IsCancellationRequested)
        {
            throw new InvalidOperationException("ordinary RPC body timeout did not trigger retry");
        }
        finally { stalled.Abort(); }
    }

    private static async Task CheckCancellationAsync(bool longpoll)
    {
        using var listener = Listen(out var url);
        using var rpc = new BitcoinRpcClient(url, "user", "pass");
        using var caller = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var call = longpoll
            ? rpc.CallLongpollAsync<string>("getblocktemplate", ct: caller.Token)
            : rpc.CallAsync<string>("getbestblockhash", ct: caller.Token);
        var stalled = await StartPartialResponseAsync(listener, caller.Token);
        try
        {
            caller.CancelAfter(TimeSpan.FromMilliseconds(150));
            await call.WaitAsync(TimeSpan.FromSeconds(3));
            throw new InvalidOperationException("RPC completed despite cancellation during a partial response");
        }
        catch (OperationCanceledException) when (caller.IsCancellationRequested) { }
        finally { stalled.Abort(); }
    }

    private static HttpListener Listen(out string url)
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        url = $"http://127.0.0.1:{((IPEndPoint)probe.LocalEndpoint).Port}/";
        probe.Stop();
        var listener = new HttpListener();
        listener.Prefixes.Add(url);
        listener.Start();
        return listener;
    }

    private static async Task<HttpListenerResponse> StartPartialResponseAsync(HttpListener listener, CancellationToken ct)
    {
        var context = await listener.GetContextAsync().WaitAsync(ct);
        await context.Request.InputStream.CopyToAsync(Stream.Null, ct);
        var response = context.Response;
        response.ContentLength64 = 200;
        await response.OutputStream.WriteAsync("{\"result\":"u8.ToArray(), ct);
        await response.OutputStream.FlushAsync(ct);
        return response;
    }

    private static async Task RespondAsync(HttpListenerContext context, CancellationToken ct)
    {
        await context.Request.InputStream.CopyToAsync(Stream.Null, ct);
        var response = "{\"result\":\"ok\",\"error\":null}"u8.ToArray();
        context.Response.ContentLength64 = response.Length;
        await context.Response.OutputStream.WriteAsync(response, ct);
        context.Response.Close();
    }
}
