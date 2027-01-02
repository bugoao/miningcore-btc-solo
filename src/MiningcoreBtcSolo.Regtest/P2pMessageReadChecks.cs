using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
using MiningcoreBtcSolo.Metrics;
using MiningcoreBtcSolo.P2p;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Submit;
using MiningcoreBtcSolo.Template;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class P2pMessageReadChecks
{
    public static async Task RunAsync()
    {
        var root = Path.Combine(Path.GetTempPath(), "solo-p2p-message-read-" + Guid.NewGuid().ToString("N"));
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
                Runtime = new RuntimeConfig { DataDir = root }
            };
            cfg.Validate();
            using var rpc = new BitcoinRpcClient(cfg.Bitcoind.RpcUrl, "unused", "unused");
            var metrics = new MetricsStore();
            var engine = new TemplateEngine(cfg, rpc, metrics, new BlockSubmitQueue(cfg, rpc, metrics));
            var peer = new P2pFastPeer(cfg, engine, rpc);

            await TestEmptyUnknownFrameWhenFollowedByPingPreservesFramingAsync(peer);
            await TestKnownFramesWhenReadPreservePayloadsAsync(peer);
            await TestUnknownFrameWhenTruncatedThrowsAsync(peer);
            await TestUnknownFrameWhenCancelledStopsReadingAsync(peer);
            await TestUnknownFrameWhenLargeDrainsWithoutRetainingPayloadAsync(peer);
            Console.WriteLine("PASS P2P unknown-frame bounded retention, empty/large framing, known payloads, cancellation and truncation");
        }
        finally
        {
            if (Directory.Exists(root))
                Directory.Delete(root, recursive: true);
        }
    }

    private static Task TestEmptyUnknownFrameWhenFollowedByPingPreservesFramingAsync(P2pFastPeer peer) =>
        WithConnectionAsync(async (sender, receiver, ct) =>
        {
            var reading = ReadUnknownThenPingAsync(peer, receiver, ct);
            await sender.WriteAsync(BuildHeader("featurex", 0), ct);
            await WritePingAsync(sender, ct);
            var unknown = await reading;
            if (unknown.Command != "featurex" || unknown.Payload.Length != 0)
                throw new InvalidOperationException("empty unknown P2P frame did not preserve its command and empty payload");
        });

    private static Task TestKnownFramesWhenReadPreservePayloadsAsync(P2pFastPeer peer) =>
        WithConnectionAsync(async (sender, receiver, ct) =>
        {
            foreach (var (command, length) in new[]
                     {
                         ("version", 85), ("verack", 0), ("ping", 8),
                         ("getheaders", 69), ("headers", 82), ("inv", 37)
                     })
            {
                var payload = Enumerable.Range(0, length).Select(i => (byte)(i * 17)).ToArray();
                var reading = peer.ReadMessageAsync(receiver.GetStream(), ct);
                await sender.WriteAsync(BuildHeader(command, length), ct);
                await sender.WriteAsync(payload, ct);
                var actual = await reading;
                if (actual.Command != command || !actual.Payload.AsSpan().SequenceEqual(payload))
                    throw new InvalidOperationException($"known P2P {command} frame lost its payload");
            }
        });

    private static Task TestUnknownFrameWhenTruncatedThrowsAsync(P2pFastPeer peer) =>
        WithConnectionAsync(async (sender, receiver, ct) =>
        {
            var reading = peer.ReadMessageAsync(receiver.GetStream(), ct);
            await sender.WriteAsync(BuildHeader("featurex", 131_072), ct);
            await sender.WriteAsync(new byte[13], ct);
            sender.Close();
            try
            {
                await reading;
                throw new InvalidOperationException("truncated unknown P2P frame was accepted");
            }
            catch (EndOfStreamException ex) when (ex.Message.Contains("featurex", StringComparison.Ordinal)) { }
        });

    private static Task TestUnknownFrameWhenCancelledStopsReadingAsync(P2pFastPeer peer) =>
        WithConnectionAsync(async (sender, receiver, ct) =>
        {
            using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var reading = peer.ReadMessageAsync(receiver.GetStream(), cancellation.Token);
            await sender.WriteAsync(BuildHeader("featurex", 131_072), ct);
            await sender.WriteAsync(new byte[13], ct);
            cancellation.Cancel();
            try
            {
                await reading;
                throw new InvalidOperationException("cancelled unknown P2P frame kept reading or returned successfully");
            }
            catch (OperationCanceledException) when (cancellation.IsCancellationRequested && !ct.IsCancellationRequested) { }
        });

    private static Task TestUnknownFrameWhenLargeDrainsWithoutRetainingPayloadAsync(P2pFastPeer peer) =>
        WithConnectionAsync(async (sender, receiver, ct) =>
        {
            const int length = 4 * 1024 * 1024;
            var reading = ReadUnknownThenPingAsync(peer, receiver, ct);
            await sender.WriteAsync(BuildHeader("featurex", length), ct);
            var chunk = Enumerable.Range(0, 8192).Select(i => (byte)(i * 31)).ToArray();
            for (var remaining = length; remaining > 0;)
            {
                var count = Math.Min(chunk.Length, remaining);
                await sender.WriteAsync(chunk.AsMemory(0, count), ct);
                remaining -= count;
            }
            await WritePingAsync(sender, ct);
            var unknown = await reading;
            if (unknown.Command != "featurex" || unknown.Payload.Length != 0)
                throw new InvalidOperationException(
                    $"unknown P2P frame retained {unknown.Payload.Length} payload bytes; ignored frames must return no retained payload after draining");
        });

    private static async Task<(string Command, byte[] Payload)> ReadUnknownThenPingAsync(
        P2pFastPeer peer, TcpClient receiver, CancellationToken ct)
    {
        var unknown = await peer.ReadMessageAsync(receiver.GetStream(), ct);
        var ping = await peer.ReadMessageAsync(receiver.GetStream(), ct);
        if (ping.Command != "ping" || !ping.Payload.AsSpan().SequenceEqual(PingPayload))
            throw new InvalidOperationException("unknown P2P frame drain corrupted the following ping frame");
        return unknown;
    }

    private static readonly byte[] PingPayload = [1, 3, 5, 7, 9, 11, 13, 15];

    private static async Task WritePingAsync(NetworkStream sender, CancellationToken ct)
    {
        await sender.WriteAsync(BuildHeader("ping", PingPayload.Length), ct);
        await sender.WriteAsync(PingPayload, ct);
    }

    private static byte[] BuildHeader(string command, int length)
    {
        var header = new byte[24];
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(0, 4), 0xdab5bffa);
        Encoding.ASCII.GetBytes(command.AsSpan(), header.AsSpan(4, 12));
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(16, 4), (uint)length);
        return header;
    }

    private static async Task WithConnectionAsync(
        Func<NetworkStream, TcpClient, CancellationToken, Task> check)
    {
        using var guard = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var endpoint = (IPEndPoint)listener.LocalEndpoint;
        using var sender = new TcpClient { NoDelay = true };
        var connecting = sender.ConnectAsync(endpoint.Address, endpoint.Port, guard.Token);
        using var receiver = await listener.AcceptTcpClientAsync(guard.Token);
        await connecting;
        await check(sender.GetStream(), receiver, guard.Token);
    }
}
