using System.Buffers;
using System.Buffers.Binary;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Util;

namespace MiningcoreBtcSolo.Template;

/// <summary>Verify the block's transaction identifiers and BIP141 commitment before advertising work.</summary>
internal static class TemplateIntegrity
{
    internal static void Validate(
        GbtResponse gbt, TransactionSet transactions, ReadOnlySpan<byte> txids, string? commitment)
    {
        var witnessBytes = string.IsNullOrEmpty(commitment) ? 0 : checked((transactions.Count + 1) * 32);
        byte[]? rented = witnessBytes == 0 ? null : ArrayPool<byte>.Shared.Rent(witnessBytes);
        try
        {
            var leaves = rented.AsSpan(0, witnessBytes);
            Span<byte> txid = stackalloc byte[32];
            Span<byte> wtxid = stackalloc byte[32];
            Span<byte> expected = stackalloc byte[32];
            for (var i = 0; i < transactions.Count; i++)
            {
                var data = transactions.GetTransaction(i);
                var hasWitness = HashTransaction(data, txid, wtxid);
                if (!txid.SequenceEqual(txids.Slice(i * 32, 32)))
                    throw new InvalidOperationException($"GBT transaction {i} txid does not match data");

                if (gbt.PackedTransactions is { } packed)
                {
                    var hash = packed.GetWitnessHash(i);
                    if (!hash.IsEmpty && !wtxid.SequenceEqual(hash))
                        throw new InvalidOperationException($"GBT transaction {i} wtxid does not match data");
                }
                else if (gbt.Transactions[i].Hash is { } hash)
                {
                    if (!BitcoinEncoding.TryDecodeExactHex(hash, expected))
                        throw new InvalidOperationException($"GBT transaction {i} invalid wtxid");
                    expected.Reverse();
                    if (!wtxid.SequenceEqual(expected))
                        throw new InvalidOperationException($"GBT transaction {i} wtxid does not match data");
                }

                if (!leaves.IsEmpty)
                    wtxid.CopyTo(leaves.Slice((i + 1) * 32, 32));
                else if (hasWitness)
                    throw new InvalidOperationException("GBT witness transaction requires default_witness_commitment");
            }

            if (!leaves.IsEmpty)
            {
                // BIP141 defines a zero coinbase leaf. ShareValidator writes a zero reserved value.
                leaves[..32].Clear();
                for (var count = transactions.Count + 1; count > 1; count = (count + 1) / 2)
                {
                    for (var i = 0; i < count; i += 2)
                    {
                        var left = leaves.Slice(i * 32, 32);
                        var right = i + 1 < count ? leaves.Slice((i + 1) * 32, 32) : left;
                        BitcoinEncoding.MerkleStep(left, right, leaves.Slice(i / 2 * 32, 32));
                    }
                }
                Span<byte> reserved = stackalloc byte[32];
                reserved.Clear();
                BitcoinEncoding.MerkleStep(leaves[..32], reserved, wtxid);
                if (!BitcoinEncoding.TryDecodeExactHex(commitment.AsSpan(12, 64), expected) ||
                    !wtxid.SequenceEqual(expected))
                    throw new InvalidOperationException("GBT default_witness_commitment does not match transactions");
            }
        }
        finally
        {
            if (rented != null)
                ArrayPool<byte>.Shared.Return(rented);
        }
    }

    // Walk the wire layout without allocating a transaction object graph. Only witness
    // transactions need a second hash over version, vin, vout and locktime.
    private static bool HashTransaction(ReadOnlySpan<byte> data, Span<byte> txid, Span<byte> wtxid)
    {
        var remaining = data;
        Take(ref remaining, 4);
        var witness = !remaining.IsEmpty && remaining[0] == 0;
        if (witness && Take(ref remaining, 2)[1] != 1)
            throw new InvalidOperationException("GBT transaction has unknown witness flags");
        var body = remaining;
        var inputs = ReadSize(ref remaining);
        if (inputs == 0)
            throw new InvalidOperationException("GBT transaction has no inputs");
        for (var i = 0; i < inputs; i++)
        {
            Take(ref remaining, 36); // outpoint
            var length = ReadSize(ref remaining);
            Take(ref remaining, length);
            Take(ref remaining, 4); // sequence
        }
        var outputs = ReadSize(ref remaining);
        if (outputs == 0)
            throw new InvalidOperationException("GBT transaction has no outputs");
        for (var i = 0; i < outputs; i++)
        {
            Take(ref remaining, 8);
            var length = ReadSize(ref remaining);
            Take(ref remaining, length);
        }
        body = body[..(body.Length - remaining.Length)];
        if (witness)
        {
            var hasStack = false;
            for (var i = 0; i < inputs; i++)
            {
                var items = ReadSize(ref remaining);
                hasStack |= items != 0;
                for (var j = 0; j < items; j++)
                {
                    var length = ReadSize(ref remaining);
                    Take(ref remaining, length);
                }
            }
            if (!hasStack)
                throw new InvalidOperationException("GBT transaction has superfluous witness data");
        }
        if (remaining.Length != 4)
            throw new InvalidOperationException("GBT transaction has missing locktime or trailing data");

        BitcoinEncoding.DoubleSha256(data, wtxid);
        if (!witness)
        {
            wtxid.CopyTo(txid);
            return false;
        }

        var strippedSize = checked(body.Length + 8);
        byte[]? rented = null;
        Span<byte> stripped = strippedSize <= 1024
            ? stackalloc byte[strippedSize]
            : (rented = ArrayPool<byte>.Shared.Rent(strippedSize)).AsSpan(0, strippedSize);
        try
        {
            data[..4].CopyTo(stripped);
            body.CopyTo(stripped[4..]);
            remaining.CopyTo(stripped[^4..]);
            BitcoinEncoding.DoubleSha256(stripped, txid);
        }
        finally
        {
            if (rented != null)
                ArrayPool<byte>.Shared.Return(rented);
        }
        return true;
    }

    private static ReadOnlySpan<byte> Take(ref ReadOnlySpan<byte> data, int length)
    {
        if ((uint)length > (uint)data.Length)
            throw new InvalidOperationException("truncated GBT transaction");
        var bytes = data[..length];
        data = data[length..];
        return bytes;
    }

    private static int ReadSize(ref ReadOnlySpan<byte> data)
    {
        var prefix = Take(ref data, 1)[0];
        if (prefix < 253)
            return prefix;
        // A canonical eight-byte CompactSize cannot fit in a Bitcoin block.
        var size = prefix switch
        {
            253 => BinaryPrimitives.ReadUInt16LittleEndian(Take(ref data, 2)),
            254 => BinaryPrimitives.ReadUInt32LittleEndian(Take(ref data, 4)),
            _ => throw new InvalidOperationException("oversized GBT transaction CompactSize")
        };
        if (size < (prefix == 253 ? 253u : 65536u) || size > data.Length)
            throw new InvalidOperationException("invalid GBT transaction CompactSize");
        return (int)size;
    }
}
