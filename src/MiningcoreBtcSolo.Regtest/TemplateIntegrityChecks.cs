using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Template;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class TemplateIntegrityChecks
{
    internal const string EmptyCommitment =
        "6a24aa21a9ede2f61c3f71d1defd3fa999dfa36953755c690689799962b48bebd836974e8cf9";

    public static void Run()
    {
        var cfg = new AppConfig { NetworkName = "regtest" };
        cfg.Bitcoind.RpcUser = "fixture-user";
        cfg.Bitcoind.RpcPassword = "fixture-password";
        cfg.Coinbase.Address = new Key().PubKey.GetAddress(ScriptPubKeyType.Legacy, Network.RegTest).ToString();
        cfg.Validate();
        var builder = new JobBuilder(cfg);
        var legacy = LegacyTransaction(1);
        var witness = WitnessTransaction();
        var mixed = new[] { legacy, witness };
        var commitment = Commitment(mixed);
        var large = new[] { WitnessTransaction(large: true) };
        var largeCommitment = Commitment(large);

        foreach (var packed in new[] { false, true })
        {
            JobTemplate Build(GbtTx[] transactions, string? script)
            {
                var template = new GbtResponse
                {
                    Version = 0x20000000, Height = 17, PreviousBlockhash = new string('1', 64),
                    Bits = "207fffff", Target = "7fffff" + new string('0', 58),
                    CurTime = 1_700_000_000, CoinbaseValue = 5_000_000_000,
                    Transactions = transactions, DefaultWitnessCommitment = script
                };
                if (!packed)
                    return builder.FromGbt(template, TemplateSource.Startup);

                template = JsonSerializer.Deserialize<GbtResponse>(JsonSerializer.Serialize(template))!;
                var key = builder.ComputeTemplateKeyParts(template);
                return builder.FromGbt(template, TemplateSource.Startup, key.Key, key.TxHashesLe);
            }

            void Reject(GbtTx[] transactions, string? script, string reason)
            {
                try
                {
                    Build(transactions, script);
                }
                catch (Exception ex) when ((ex is InvalidOperationException or JsonException) &&
                    ex.Message.Contains(reason, StringComparison.OrdinalIgnoreCase))
                {
                    return;
                }
                throw new InvalidOperationException($"GBT accepted invalid {reason} (packed={packed})");
            }

            if (Build([legacy], null).HasWitnessCommitment ||
                !Build([], EmptyCommitment).HasWitnessCommitment ||
                !Build(large, largeCommitment).Transactions.GetTransaction(0).SequenceEqual(large[0].Data) ||
                !Build(mixed, commitment + "01").Transactions.GetTransaction(1).SequenceEqual(witness.Data))
                throw new InvalidOperationException("valid GBT transaction set changed");

            var noHash = WitnessTransaction();
            noHash.Hash = null;
            Build([legacy, noHash], commitment);
            var changedTxid = LegacyTransaction(1);
            changedTxid.Data[5] ^= 1;
            Reject([changedTxid], null, "txid");
            var changedWitness = WitnessTransaction();
            changedWitness.Data[^5] ^= 1;
            Reject([legacy, changedWitness], commitment, "wtxid");
            changedWitness.Hash = new string('0', 64);
            Reject([legacy, changedWitness], commitment, "wtxid");
            changedWitness.Hash = null;
            Reject([legacy, changedWitness], commitment, "commitment");
            Reject([legacy, noHash], null, "commitment");
            Reject([legacy, witness], EmptyCommitment, "commitment");
            Reject([], "6a24aa21a9ed" + new string('0', 64), "commitment");
            Reject([witness, legacy], commitment, "commitment");
            foreach (byte[] malformed in new byte[][]
                     {
                         [.. legacy.Data, 0], [.. legacy.Data[..5]],
                         [.. legacy.Data[..4], 0xfd, 1, 0, .. legacy.Data[5..]],
                         [.. legacy.Data[..4], 0xfe, 0xff, 0xff, 0xff, 0xff, .. legacy.Data[5..]],
                         [.. legacy.Data[..4], 0, 2, .. legacy.Data[4..]],
                         [.. legacy.Data[..4], 0, 1, .. legacy.Data[4..^4], 0, .. legacy.Data[^4..]]
                     })
            {
                Reject([new GbtTx { Data = malformed, TxId = DisplayHash(malformed) }],
                    EmptyCommitment, "transaction");
            }
        }
        Console.WriteLine("PASS typed and packed GBT txid, wtxid, witness commitment and transaction framing");
    }

    // Deterministic, structurally valid 90-byte transactions for the large synthetic templates.
    internal static GbtTx LegacyTransaction(int seed)
    {
        var data = new byte[90];
        data[0] = 2;
        data[4] = 1;
        BinaryPrimitives.WriteInt32LittleEndian(data.AsSpan(5), seed);
        data[36] = 1;
        data.AsSpan(42, 4).Fill(0xff);
        data[46] = 1;
        data[47] = 1;
        data[55] = 30;
        data[56] = 0x6a;
        data[57] = 28;
        var id = DisplayHash(data);
        return new GbtTx { Data = data, TxId = id, Hash = id };
    }

    private static GbtTx WitnessTransaction(bool large = false)
    {
        var legacy = LegacyTransaction(2).Data;
        // Exercise both multi-byte CompactSize encodings and the large stripped-buffer path.
        byte[] data = large
            ? [.. legacy[..4], 0, 1, .. legacy[4..55], 0xfd, 0, 4, .. new byte[1024],
                1, 0xfe, 0, 0, 1, 0, .. new byte[65536], .. legacy[^4..]]
            : [.. legacy[..4], 0, 1, .. legacy[4..^4], 2, 2, 1, 2, 1, 3, .. legacy[^4..]];
        var parsed = Transaction.Load(data, Network.RegTest);
        return new GbtTx { Data = data, TxId = parsed.GetHash().ToString(), Hash = parsed.GetWitHash().ToString() };
    }

    private static byte[] Hash(byte[] data) => SHA256.HashData(SHA256.HashData(data));
    private static string DisplayHash(byte[] data) => Convert.ToHexStringLower(Hash(data).Reverse().ToArray());

    internal static string Commitment(GbtTx[] transactions)
    {
        var level = transactions.Select(tx => Hash(tx.Data)).Prepend(new byte[32]).ToList();
        while (level.Count > 1)
        {
            if ((level.Count & 1) != 0)
                level.Add(level[^1]);
            level = level.Chunk(2).Select(pair => Hash([.. pair[0], .. pair[1]])).ToList();
        }
        return "6a24aa21a9ed" + Convert.ToHexStringLower(Hash([.. level[0], .. new byte[32]]));
    }
}
