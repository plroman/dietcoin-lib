package dietcoin;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;

import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.Utils;

/**
 * This class contains the metadata needed to store and cleanup older versions of UTXO shards
 */
public class VersionedUTXOShardIndex {
    private int deletionHeight;
    private UTXOShardKey shardKey;

    public VersionedUTXOShardIndex(int deletionHeight, UTXOShardKey shardKey) {
        this.deletionHeight = deletionHeight;
        this.shardKey = shardKey;
    }

    public VersionedUTXOShardIndex(InputStream in) throws IOException {
        byte[] deletionHeightBytes = new byte[4];
        if (in.read(deletionHeightBytes) != 4)
            throw new EOFException();
        this.deletionHeight = (int) Utils.readUint32(deletionHeightBytes, 0);

        byte[] shardKeyBytes = new byte[Sha256Hash.LENGTH];
        if (in.read(shardKeyBytes) != Sha256Hash.LENGTH)
            throw new EOFException();
        this.shardKey = UTXOShardKey.wrap(shardKeyBytes);
    }

    public void serializeToStream(OutputStream out) throws IOException {
        Utils.uint32ToByteStreamLE(deletionHeight, out);
        out.write(getShardKey().getBytes());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        VersionedUTXOShardIndex other = (VersionedUTXOShardIndex) o;
        return deletionHeight == other.deletionHeight && shardKey.equals(other.shardKey);
    }

    @Override
    public int hashCode() {
        return Objects.hash(deletionHeight, shardKey);
    }

    public int getDeletionHeight() {
        return deletionHeight;
    }

    public UTXOShardKey getShardKey() {
        return shardKey;
    }
}
