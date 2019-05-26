package dietcoin;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;

import org.bitcoinj.core.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class contains the metadata needed to store and cleanup older versions of UTXO shards
 */
public class VersionedUTXOShard implements Comparable<VersionedUTXOShard> {
    private static final Logger log = LoggerFactory.getLogger(VersionedUTXOShard.class);

    private int deletionHeight;
    private ByteBuffer dbKey;

    public VersionedUTXOShard(int deletionHeight, ByteBuffer levelDBKey) {
        this.deletionHeight = deletionHeight;
        this.dbKey = levelDBKey;
    }

    public VersionedUTXOShard(InputStream in) throws IOException {
        byte[] deletionHeightBytes = new byte[4];
        if (in.read(deletionHeightBytes) != 4)
            throw new EOFException();
        this.deletionHeight = (int) Utils.readUint32(deletionHeightBytes, 0);

        byte[] dbKeyBytes = new byte[LevelDBShardedBlockStore.DB_KEY_LENGTH_VERSIONED_UTXO_SHARD];
        if (in.read(dbKeyBytes) != LevelDBShardedBlockStore.DB_KEY_LENGTH_VERSIONED_UTXO_SHARD)
            throw new EOFException();
        this.dbKey = ByteBuffer.wrap(dbKeyBytes);
    }

    public void serializeToStream(OutputStream out) throws IOException {
        Utils.uint32ToByteStreamLE(deletionHeight, out);
        out.write(dbKey.array());
    }

    @Override
    public int compareTo(VersionedUTXOShard o) {
        int result = Integer.compare(deletionHeight, o.deletionHeight);
        if (result != 0) return result;
        return new ByteArrayComparator().compare(dbKey.array(), o.dbKey.array());
    }

    public int getDeletionHeight() {
        return deletionHeight;
    }

    public ByteBuffer getDbKey() {
        return dbKey;
    }
}
