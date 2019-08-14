package dietcoin;

import static com.google.common.base.Preconditions.checkArgument;

import java.util.Arrays;

import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.Utils;

/** Container for a byte array. It's clearer than having byte[] everywhere. **/
public class UTXOShardKey {

    private byte[] key;

    private UTXOShardKey(byte[] shardKey) {
        this.key = shardKey;
    }

    public static UTXOShardKey wrap(byte[] shardKey) {
        checkArgument(shardKey.length == Sha256Hash.LENGTH);
        return new UTXOShardKey(shardKey);
    }

    public static UTXOShardKey copyOf(byte[] shardKey) {
        checkArgument(shardKey.length == Sha256Hash.LENGTH);
        return new UTXOShardKey(Arrays.copyOf(shardKey, shardKey.length));
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        UTXOShardKey cast = (UTXOShardKey) obj;
        return Arrays.equals(getBytes(), cast.getBytes());
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(getBytes());
    }

    @Override
    public String toString() {
        return "UTXO shard key " + Utils.readUint32(getBytes(), 0);
    }

    public byte[] getBytes() {
        return key;
    }
}
