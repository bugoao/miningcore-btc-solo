using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using MiningcoreBtcSolo.Rpc;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class SerializationChecks
{
    public static void RunCommitmentConfigurationChecks()
    {
        var path = Path.Combine(Path.GetTempPath(), "solo-segwit-config-" + Guid.NewGuid().ToString("N") + ".json");
        var failures = new List<string>();
        try
        {
            foreach (var (name, network) in new[]
                     {
                         ("mainnet", Network.Main), ("bitcoin", Network.Main),
                         ("testnet", Network.TestNet), ("regtest", Network.RegTest)
                     })
            {
                var address = new Key().PubKey.GetAddress(ScriptPubKeyType.Segwit, network).ToString();
                foreach (var setting in new string?[] { null, "true", "false" })
                {
                    var commitment = setting == null ? "" : ", \"segwit_commitment\": " + setting;
                    File.WriteAllText(path, $$"""
                        {
                          "network": "{{name}}",
                          "bitcoind": { "rpc_user": "fixture", "rpc_password": "fixture" },
                          "coinbase": { "address": "{{address}}"{{commitment}} }
                        }
                        """);
                    try
                    {
                        var cfg = AppConfig.Load(path);
                        if (setting == "false" || !cfg.Coinbase.SegwitCommitment)
                            throw new InvalidOperationException("disabled commitment passed configuration validation");
                    }
                    catch (InvalidOperationException ex) when (setting == "false" &&
                        ex.Message.StartsWith("coinbase.segwit_commitment", StringComparison.Ordinal))
                    {
                        continue;
                    }
                    catch (Exception ex)
                    {
                        failures.Add($"{name}/{setting ?? "omitted"}: {ex.Message}");
                    }
                }
            }
        }
        finally
        {
            File.Delete(path);
        }
        if (failures.Count != 0)
            throw new InvalidOperationException("SegWit configuration checks failed: " + string.Join("; ", failures));
        Console.WriteLine("PASS SegWit commitment omitted/true accepted and false rejected on all supported networks (12 cases)");
    }

    public static void RunConfigurationChecks()
    {
        var path = Path.Combine(Path.GetTempPath(), "solo-config-" + Guid.NewGuid().ToString("N") + ".json");
        var address = new Key().PubKey.GetAddress(ScriptPubKeyType.Legacy, Network.RegTest).ToString();
        var json = $$"""
            {
              // Config files allow comments, case-insensitive names and trailing commas.
              "NETWORK": "regtest",
              "BITCOIND": {
                "RPC_USER": "local-user", "rpc_password": "local-password",
                "zmq_block_urls": ["tcp://127.0.0.1:28332",],
              },
              "coinbase": { "address": "{{address}}", "message": "矿工-test", },
              "stratum": { "extranonce2_size": 8, },
              "runtime": { "rpc_outage_grace_secs": 40 },
            }
            """;
        try
        {
            File.WriteAllText(path, json);
            var cfg = AppConfig.Load(path);
            if (cfg.Network != Network.RegTest || cfg.Coinbase.Address != address ||
                cfg.Coinbase.Message != "矿工-test" || cfg.Stratum.Extranonce2Size != 8 ||
                cfg.Stratum.Extranonce1Size != 4 || cfg.Bitcoind.RpcUser != "local-user" ||
                cfg.Runtime.RpcOutageGraceSecs != 40 ||
                cfg.Bitcoind.ZmqBlockUrls.Single() != "tcp://127.0.0.1:28332")
                throw new InvalidOperationException("generated configuration metadata changed config semantics");

            var cookieJson = json.Replace("\"RPC_USER\": \"local-user\", \"rpc_password\": \"local-password\",",
                "\"rpc_cookie_file\": \"regtest/.cookie\", \"submit_timeout_secs\": 1,", StringComparison.Ordinal);
            File.WriteAllText(path, cookieJson);
            var cookieConfig = AppConfig.Load(path);
            if (cookieConfig.Bitcoind.RpcCookieFile != "regtest/.cookie" || cookieConfig.Bitcoind.SubmitTimeoutSecs != 1)
                throw new InvalidOperationException("RPC cookie or submit timeout configuration was ignored");

            var unsupportedConfig = json.Replace("\"coinbase\":", "\"unsupported_option\": true, \"coinbase\":", StringComparison.Ordinal);
            File.WriteAllText(path, unsupportedConfig);
            try
            {
                AppConfig.Load(path);
                throw new InvalidOperationException("unsupported configuration fields passed validation");
            }
            catch (JsonException)
            {
                // The first-release configuration schema rejects unrecognized fields.
            }

            foreach (var invalid in new[]
                     {
                         "\"rpc_user\": \"ambiguous\"", "\"rpc_password\": \"ambiguous\"",
                         "\"submit_timeout_secs\": 0", "\"rpc_timeout_secs\": 301", "\"longpoll_timeout_secs\": 59"
                     })
            {
                File.WriteAllText(path, cookieJson.Replace("\"zmq_block_urls\"", invalid + ", \"zmq_block_urls\""));
                try
                {
                    AppConfig.Load(path);
                    throw new InvalidOperationException("invalid RPC settings passed validation");
                }
                catch (InvalidOperationException ex) when (ex.Message.StartsWith("bitcoind.", StringComparison.Ordinal)) { }
            }

            File.WriteAllText(path, json.Replace("\"regtest\"", "\"signet\"", StringComparison.Ordinal));
            try
            {
                AppConfig.Load(path);
                throw new InvalidOperationException("configuration loading skipped network validation");
            }
            catch (InvalidOperationException ex) when (ex.Message.Contains("Unsupported network: signet", StringComparison.Ordinal))
            {
                // Parsing must still pass through production validation.
            }
        }
        finally
        {
            File.Delete(path);
        }
        Console.WriteLine("PASS current configuration schema and validation");
    }

    public static async Task RunRpcChecksAsync()
    {
        using var portProbe = new TcpListener(IPAddress.Loopback, 0);
        portProbe.Start();
        var port = ((IPEndPoint)portProbe.LocalEndpoint).Port;
        portProbe.Stop();

        using var listener = new HttpListener();
        listener.Prefixes.Add($"http://127.0.0.1:{port}/");
        listener.Start();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = deadline.Token;
        var responses = new (string Method, string Json, int Status)[]
        {
            ("getbestblockhash", "{\"RESULT\":\"abc123\",\"ERROR\":null,\"extra\":true}", 200),
            ("getdifficulty", "{\"result\":12.5,\"error\":null}", 200),
            ("getblockchaininfo", "{\"result\":{\"chain\":\"regtest\"},\"error\":null}", 200),
            ("getblocktemplate", "{\"result\":{\"height\":123,\"transactions\":[{\"data\":\"00aB\",\"txid\":\"" + new string('1', 64) + "\"}]},\"error\":null}", 200),
            ("custom", "{\"result\":[1,2,3],\"error\":null}", 200),
            ("failure", "{\"result\":null,\"error\":{\"code\":-8,\"message\":\"fixture rejection\"}}", 500)
        };
        var serverTask = Task.Run(async () =>
        {
            foreach (var expected in responses)
            {
                var context = await listener.GetContextAsync().WaitAsync(ct);
                using var request = await JsonDocument.ParseAsync(context.Request.InputStream, cancellationToken: ct);
                if (request.RootElement.GetProperty("method").GetString() != expected.Method)
                    throw new InvalidOperationException("RPC request method changed");
                if (expected.Method == "custom")
                {
                    var parameter = request.RootElement.GetProperty("params")[0];
                    if (parameter.GetProperty("limit").GetInt32() != 3 || parameter.GetProperty("label").GetString() != "矿工")
                        throw new InvalidOperationException("RPC dynamic request serialization changed");
                }
                var payload = Encoding.UTF8.GetBytes(expected.Json);
                context.Response.StatusCode = expected.Status;
                context.Response.ContentType = "application/json";
                context.Response.ContentLength64 = payload.Length;
                await context.Response.OutputStream.WriteAsync(payload, ct);
                context.Response.Close();
            }
        }, ct);

        using var rpc = new BitcoinRpcClient($"http://127.0.0.1:{port}", "user", "pass");
        if (await rpc.CallAsync<string>("getbestblockhash", ct: ct) != "abc123" ||
            await rpc.CallAsync<double>("getdifficulty", ct: ct) != 12.5 ||
            (await rpc.CallAsync<JsonElement>("getblockchaininfo", ct: ct)).GetProperty("chain").GetString() != "regtest")
            throw new InvalidOperationException("RPC response metadata changed primitive/JSON result semantics");
        var gbt = await rpc.CallAsync<GbtResponse>("getblocktemplate", ct: ct);
        if (gbt.Height != 123 || gbt.TransactionCount != 1 ||
            !gbt.PackedTransactions!.Transactions.SerializedBytes.SequenceEqual(new byte[] { 0x00, 0xab }))
            throw new InvalidOperationException("generated RPC metadata bypassed packed GBT conversion");
        var fallback = await rpc.CallAsync<int[]>("custom", new object[] { new { Limit = 3, Label = "矿工" } }, ct);
        if (!fallback.AsSpan().SequenceEqual(new[] { 1, 2, 3 }))
            throw new InvalidOperationException("generic RPC result fallback changed");
        try
        {
            await rpc.CallAsync<JsonElement>("failure", ct: ct);
            throw new InvalidOperationException("JSON-RPC error response was accepted");
        }
        catch (InvalidOperationException ex) when (ex.Message.Contains("fixture rejection (-8)", StringComparison.Ordinal))
        {
            // HTTP 500 must preserve the daemon's structured RPC error.
        }
        await serverTask.WaitAsync(ct);
        Console.WriteLine("PASS generated RPC JSON, packed GBT, generic fallback and error handling");
    }
}
