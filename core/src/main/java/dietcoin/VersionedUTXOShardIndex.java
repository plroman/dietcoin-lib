package dietcoin;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;

import org.bitcoinj.core.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class contains the metadata needed to store and cleanup older versions of UTXO shards
 */
public class VersionedUTXOShardIndex {
    private static final Logger log = LoggerFactory.getLogger(VersionedUTXOShardIndex.class);

    private int deletionHeight;
    private DatabaseKey dbKey;

    public VersionedUTXOShardIndex(int deletionHeight, DatabaseKey levelDBKey) {
        this.deletionHeight = deletionHeight;
        this.dbKey = levelDBKey;
    }

    public VersionedUTXOShardIndex(InputStream in) throws IOException {
        byte[] deletionHeightBytes = new byte[4];
        if (in.read(deletionHeightBytes) != 4)
            throw new EOFException();
        this.deletionHeight = (int) Utils.readUint32(deletionHeightBytes, 0);

        byte[] dbKeyBytes = new byte[LevelDBShardedBlockStore.DB_KEY_LENGTH_UTXO_SHARD_VERSIONED];
        if (in.read(dbKeyBytes) != LevelDBShardedBlockStore.DB_KEY_LENGTH_UTXO_SHARD_VERSIONED)
            throw new EOFException();
        this.dbKey = DatabaseKey.wrap(dbKeyBytes);
    }

    public void serializeToStream(OutputStream out) throws IOException {
        Utils.uint32ToByteStreamLE(deletionHeight, out);
        out.write(getDbKey().getBytes());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        VersionedUTXOShardIndex other = (VersionedUTXOShardIndex) o;
        return deletionHeight == other.deletionHeight && dbKey.equals(other.dbKey);
    }

    @Override
    public int hashCode() {
        return Objects.hash(deletionHeight, dbKey);
    }

    public int getDeletionHeight() {
        return deletionHeight;
    }

    public DatabaseKey getDbKey() {
        return dbKey;
    }
}
