package dietcoin;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.BitSet;
import java.util.LinkedList;
import java.util.List;

import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.Transaction;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Policy where the first k bits of a transaction hash determines the shard a transaction output belongs to.
 */
public class PrefixShardingPolicy {
    private static final Logger log = LoggerFactory.getLogger(PrefixShardingPolicy.class);

    /** Key length in bits */
    private static int keyLength;
    private static byte[] keyMask;

    /**
     *  Apply the sharding policy to the transaction input to get its shard key
     * Helper for getKeyFor(Sha256Hash).
     */
    public static ByteBuffer getKeyFor(TransactionOutPoint outpoint) {
        return getKeyFor(outpoint.getHash());
    }

    /**
     *  Apply the sharding policy to the transaction to get its shard key.
     *  Helper for getKeyFor(Sha256Hash).
     */
    public static ByteBuffer getKeyFor(Transaction tx) {
        return getKeyFor(tx.getHash());
    }

    /**
     *  Apply the sharding policy to the first keyLength bytes of the given hash
     * @param hash A transaction hash
     * @return The shard key this transaction hash belongs to
     */
    public static ByteBuffer getKeyFor(Sha256Hash hash) {
        byte[] hashBytes = hash.getBytes();
        byte[] result = new byte[Sha256Hash.LENGTH];

        for (int i = 0; i < result.length && i < keyMask.length; i++) {
            result[i] = (byte) (hashBytes[i] & keyMask[i]);
        }
        return ByteBuffer.wrap(result);
    }

    /**
     *  Generate all the possible keys for the set key length.
     *  @return List of all shard keys.
     */
    public static List<ByteBuffer> generateAllKeys() {
        List<ByteBuffer> allKeys = new LinkedList<ByteBuffer>();
        BitSet set = new BitSet(Sha256Hash.LENGTH * 8);
        int pos = 0;
        while (pos < keyLength) {
            // Good looking printing
            // for (int j = 0; j < 40; j++)
            //     System.out.print((set.get(j)) ? "1" : "0");
            // System.out.println();

            byte[] key = new byte[Sha256Hash.LENGTH];
            byte[] setBytes = set.toByteArray();
            System.arraycopy(setBytes, 0, key, 0, setBytes.length);
            allKeys.add(ByteBuffer.wrap(key));

            // Little endian bit adder on a bit set
            pos = 0;
            set.flip(pos);
            while (!set.get(pos)) { // Propagate the addition to a non-zero bit
                pos++;
                set.flip(pos);
            }
        }
        return allKeys;
    }

    /**
     * Set the number of bits to use as prefix for the policy.
     * @param length Number of bits to use.
     */
    public static void setKeyLengthInBit(int length) {
        keyLength = length;
        BitSet set = new BitSet(Sha256Hash.LENGTH * 8);
        set.set(0, keyLength, true);

        keyMask = new byte[Sha256Hash.LENGTH];
        byte[] setBytes = set.toByteArray();
        System.arraycopy(setBytes, 0, keyMask, 0, setBytes.length);
    }

    public static void serializeToStream(OutputStream out) throws IOException {
        Utils.uint32ToByteStreamLE(keyLength, out);
    }

    public static void deserializeFromStream(InputStream in) throws IOException {
        byte[] keyLengthBytes = new byte[4];
        if (in.read(keyLengthBytes) != 4)
            throw new EOFException();
        int keyLengthInt = (int) Utils.readUint32(keyLengthBytes, 0);
        setKeyLengthInBit(keyLengthInt);
    }
}
