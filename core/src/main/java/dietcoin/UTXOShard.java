package dietcoin;

import java.math.BigInteger;
import java.util.Map;

import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.Transaction;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.UTXO;
import org.bitcoinj.core.Utils;

public class UTXOShard {
    public static final int LENGTH_REQUEST = 32+32; // Only key and creationDate, utxos is empty

    private static byte[] keyMask;

    private BigInteger key;
    private Sha256Hash creationDate;
    private Map<TransactionOutPoint, UTXO> utxos;

    public UTXOShard(BigInteger key, Sha256Hash creationDate) {
        this(key, creationDate, null);
    }

    public UTXOShard(BigInteger key, Sha256Hash creationDate, Map<TransactionOutPoint, UTXO> utxos) {
        this.key = key;
        this.creationDate = creationDate;
        this.utxos = utxos;
    }

    // Two shards are equal if they have the same key and are generated from the same block hash
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        UTXOShard cast = (UTXOShard) obj;
        return key.equals(cast.key)	&& creationDate.equals(cast.creationDate);
    }

    public BigInteger getKey() {
        return key;
    }

    public Sha256Hash getCreationDate() {
        return creationDate;
    }

    public Map<TransactionOutPoint, UTXO> getUtxos() {
        return utxos;
    }

    /*
     * Static
     */

    // Apply the sharding policy to the transaction input to get its shard key
    // Only one sharding policy for now: first k bits of the tx id of the previous output
    public static BigInteger getKeyFor(TransactionOutPoint outpoint) {
        return getKeyFor(outpoint.getHash().getBytes());
    }

    // Apply the sharding policy to the transaction to get its shard key
    // Only one sharding policy for now: first k bits of the tx id
    public static BigInteger getKeyFor(Transaction tx) {
        return getKeyFor(tx.getHash().getBytes());
    }

    private static BigInteger getKeyFor(final byte[] hash) {
        // TODO: use ByteBuffer?
        byte[] key = new byte[Sha256Hash.LENGTH];
        for (int i = 0; i < key.length; i++) {
            key[i] = hash[i];
            key[i] &= keyMask[i];
        }
        return new BigInteger(1, key);
    }

    // TODO: watch out for endianness and correct masks
    // Create a bitmask with as many 1 as given in parameters
    public static void setKeyLengthBits(int length) {
        keyMask = new byte[Sha256Hash.LENGTH];
        for (int i = 0; i < length; i++) {
            Utils.setBitLE(keyMask, i);
        }
    }
}
