using System.Text;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Template;
using MiningcoreBtcSolo.Util;
using NBitcoin;

namespace MiningcoreBtcSolo.Regtest;

internal static class CoinbaseEncodingChecks
{
    public static void Run()
    {
        var address = new Key().PubKey.GetAddress(ScriptPubKeyType.Legacy, Network.RegTest);
        var cfg = new AppConfig { NetworkName = "regtest" };
        cfg.Bitcoind.RpcUser = "user";
        cfg.Bitcoind.RpcPassword = "pass";
        cfg.Coinbase.Address = address.ToString();
        cfg.Coinbase.Message = string.Concat(Enumerable.Repeat("矿工", 10));
        cfg.Validate();
        var tag = Encoding.UTF8.GetBytes(cfg.Coinbase.Message).AsSpan(0, 40).ToArray();
        var builder = new JobBuilder(cfg);

        // Parse independently with NBitcoin, covering BIP34's sign-byte transitions
        // and CompactSize output scripts on both sides of the 253-byte boundary.
        foreach (var height in new[] { 1, 16, 17, 127, 128, 0x7fffff, 0x800000 })
        foreach (var commitmentLength in new[] { 0, 38, 253 })
        {
            var gbt = Template(height, commitmentLength);
            var job = builder.FromGbt(gbt, TemplateSource.Startup);
            var en1 = new byte[] { 0x12, 0x34, 0x56, 0x78 };
            var en2 = new byte[] { 0x9a, 0xbc, 0xde, 0xf0 };
            var coinbase = job.Coinbase1.Concat(en1).Concat(en2).Concat(job.Coinbase2).ToArray();
            var transaction = Transaction.Load(coinbase, Network.RegTest);
            if (!transaction.IsCoinBase || transaction.Version != 1 || transaction.Inputs.Count != 1 ||
                transaction.Inputs[0].Sequence != Sequence.Final || transaction.LockTime != LockTime.Zero ||
                transaction.Outputs.Count != (commitmentLength == 0 ? 1 : 2) ||
                transaction.Outputs[0].Value.Satoshi != gbt.CoinbaseValue ||
                !transaction.Outputs[0].ScriptPubKey.Equals(address.ScriptPubKey))
                throw new InvalidOperationException("coinbase wire format or fixed payout changed");
            var script = transaction.Inputs[0].ScriptSig.ToBytes();
            var heightOp = transaction.Inputs[0].ScriptSig.ToOps().First();
            if (heightOp.GetInt() != height || !script.AsSpan(script.Length - 8).SequenceEqual(en1.Concat(en2).ToArray()) ||
                script.Length is < 2 or > 100)
                throw new InvalidOperationException("coinbase height or extranonce placement changed");
            var heightLength = BitcoinEncoding.EncodeCoinbaseHeight((uint)height).Length;
            if (script[heightLength] != 40 || !script.AsSpan(heightLength + 1, 40).SequenceEqual(tag) ||
                !script.AsSpan(heightLength + 41, 2).SequenceEqual(new byte[] { 0x01, 0xaa }))
                throw new InvalidOperationException("coinbase UTF-8 truncation or auxiliary flags changed");
            if (commitmentLength > 0 && (transaction.Outputs[1].Value != Money.Zero ||
                !transaction.Outputs[1].ScriptPubKey.ToBytes().AsSpan().SequenceEqual(Convert.FromHexString(gbt.DefaultWitnessCommitment!))))
                throw new InvalidOperationException("coinbase witness commitment output changed");
        }

        // At height 17: two height bytes + 41 tag bytes + 8 extranonce bytes.
        var boundary = Template(17, 0);
        boundary.CoinbaseAux!.Flags = new string('0', 49 * 2);
        builder.FromGbt(boundary, TemplateSource.Startup);
        boundary.CoinbaseAux.Flags += "00";
        try
        {
            builder.FromGbt(boundary, TemplateSource.Startup);
            throw new InvalidOperationException("101-byte coinbase scriptSig was accepted");
        }
        catch (InvalidOperationException ex) when (ex.Message.Contains("out of range 2..100", StringComparison.Ordinal))
        {
            // Consensus length guard must be applied before writing into the stack buffer.
        }
        Console.WriteLine("PASS coinbase independent parsing, BIP34, UTF-8 tag, extranonces, witness and length bounds");
        RunMainnetChecks();
    }

    private static void RunMainnetChecks()
    {
        foreach (var networkName in new[] { "mainnet", "bitcoin" })
        foreach (var payoutType in new[]
                 {
                     ScriptPubKeyType.Legacy, ScriptPubKeyType.Segwit,
                     ScriptPubKeyType.SegwitP2SH, ScriptPubKeyType.TaprootBIP86
                 })
        {
            var address = new Key().PubKey.GetAddress(payoutType, Network.Main);
            var cfg = new AppConfig { NetworkName = networkName };
            cfg.Bitcoind.RpcUser = "fixture-user";
            cfg.Bitcoind.RpcPassword = "fixture-password";
            cfg.Coinbase.Address = address.ToString();
            cfg.Coinbase.Message = "mainnet-fixture";
            cfg.Validate();
            var builder = new JobBuilder(cfg);

            foreach (var commitmentLength in new[] { 0, 38 })
            foreach (var bits in new[] { "1d00ffff", "1701abcd" })
            {
                var gbt = Template(1_000_000, commitmentLength);
                gbt.CoinbaseValue = 312_500_123; // subsidy after height 840,000 plus fees
                gbt.Bits = bits;
                gbt.Target = bits == "1d00ffff"
                    ? "00000000ffff" + new string('0', 52)
                    : new string('0', 18) + "01abcd" + new string('0', 40);
                var job = builder.FromGbt(gbt, TemplateSource.Startup);
                var coinbase = job.Coinbase1.Concat(new byte[8]).Concat(job.Coinbase2).ToArray();
                var parsed = Transaction.Load(coinbase, Network.Main);
                if (!parsed.IsCoinBase || parsed.Inputs[0].ScriptSig.ToOps().First().GetInt() != 1_000_000 ||
                    parsed.Outputs[0].Value.Satoshi != 312_500_123 ||
                    !parsed.Outputs[0].ScriptPubKey.Equals(address.ScriptPubKey) ||
                    parsed.Outputs.Count != (commitmentLength == 0 ? 1 : 2) ||
                    job.Nbits != Convert.ToUInt32(bits, 16))
                    throw new InvalidOperationException($"mainnet coinbase encoding failed for {networkName}/{payoutType}");
            }

            try
            {
                builder.FromGbt(Template(1_000_000, 0), TemplateSource.Startup);
                throw new InvalidOperationException("mainnet configuration accepted a regtest proof-of-work target");
            }
            catch (InvalidOperationException ex) when (ex.Message.Contains("network proof-of-work limit", StringComparison.Ordinal))
            {
                // Mainnet configuration must retain its stricter target limit.
            }
        }
        Console.WriteLine("PASS offline mainnet/bitcoin coinbase: P2PKH/P2WPKH/P2SH-P2WPKH/P2TR, subsidy+fees, witness and target limits");
    }

    private static GbtResponse Template(int height, int commitmentLength) => new()
    {
        Version = 0x20000000,
        Height = (uint)height,
        PreviousBlockhash = new string('1', 64),
        Bits = "207fffff",
        Target = "7fffff" + new string('0', 58),
        CurTime = 1_700_000_000,
        CoinbaseValue = 5_000_000_123,
        CoinbaseAux = new GbtCoinbaseAux { Flags = "01aa" },
        DefaultWitnessCommitment = commitmentLength == 0 ? null :
            TemplateIntegrityChecks.EmptyCommitment + new string('0', (commitmentLength - 38) * 2)
    };
}
