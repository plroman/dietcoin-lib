package dietcoin;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.UTXO;
import org.bitcoinj.core.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UTXOShard {
    public static final int LENGTH_REQUEST = 32 + 32; // Only key and creationBlockHash, utxos is empty

    private static final Logger log = LoggerFactory.getLogger(LevelDBShardedBlockStore.class);

    private ByteBuffer key;
    private Sha256Hash creationBlockHash;
    private int creationBlockHeight;
    // TODO DTC: could maybe replace TreeMap with HashMap and sort only when serializing
    // but the copy-then-sorting overhead on the entire map might be bigger than sorting
    // when putting/removing items as is done now
    private Map<TransactionOutPoint, UTXO> utxos;
    private Sha256Hash hash;
    private boolean hashToDate;

    /**
     *  Used to create a shard request to another node.
     */
    public UTXOShard(ByteBuffer key, Sha256Hash creationBlockHash) {
        this(key, creationBlockHash, -1, new TreeMap<TransactionOutPoint, UTXO>());
    }

    /**
     *  Used when receiving a shard from another node.
     */
    public UTXOShard(ByteBuffer key, Sha256Hash creationBlockHash, Map<TransactionOutPoint, UTXO> utxos) {
        this(key, creationBlockHash, -1, utxos);
    }

    /**
     *  Used to create an empty shard.
     */
    public UTXOShard(ByteBuffer key, Sha256Hash creationBlockHash, int creationBlockHeight) {
        this(key, creationBlockHash, creationBlockHeight, new TreeMap<TransactionOutPoint, UTXO>());
    }

    public UTXOShard(ByteBuffer key, Sha256Hash creationBlockHash, int creationBlockHeight, Map<TransactionOutPoint, UTXO> utxos) {
        this.key = key;
        this.creationBlockHash = creationBlockHash;
        this.creationBlockHeight = creationBlockHeight;
        this.utxos = new TreeMap<TransactionOutPoint, UTXO>(utxos);
        this.hashToDate = false;
        try {
            updateHash();
        } catch (IOException e) {
            log.error("Error computing shard hash of key " + key.array() + ": ", e);
        }
    }

    public UTXOShard(NetworkParameters params, InputStream in) throws IOException {
        byte[] hashBytes = new byte[Sha256Hash.LENGTH];
        if (in.read(hashBytes) != Sha256Hash.LENGTH)
            throw new EOFException();
        this.hash = Sha256Hash.wrap(hashBytes);

        byte[] keyBytes = new byte[Sha256Hash.LENGTH];
        if (in.read(keyBytes) != Sha256Hash.LENGTH)
            throw new EOFException();
        this.key = ByteBuffer.wrap(keyBytes);

        byte[] creationBlockHashBytes = new byte[Sha256Hash.LENGTH];
        if (in.read(creationBlockHashBytes) != Sha256Hash.LENGTH)
            throw new EOFException();
        this.creationBlockHash = Sha256Hash.wrap(creationBlockHashBytes);

        byte[] creationBlockHeightBytes = new byte[4];
        if (in.read(creationBlockHeightBytes) != 4)
            throw new EOFException();
        this.creationBlockHeight = (int) Utils.readUint32(creationBlockHeightBytes, 0);

        byte[] mapSizeBytes = new byte[4];
        if (in.read(mapSizeBytes) != 4)
            throw new EOFException();
        int mapSize = (int) Utils.readUint32(mapSizeBytes, 0);

        this.utxos = new TreeMap<TransactionOutPoint, UTXO>();
        for (int i = 0; i < mapSize; i++) {
            TransactionOutPoint outpoint = new TransactionOutPoint(params, in);
            UTXO utxo = new UTXO(in);
            this.utxos.put(outpoint, utxo);
        }

        // Optional: check consistency of the shard wrt its hash
        // Sha256Hash builtHash = computeHash();
        // if (!this.hash.equals(builtHash)) {
        //     throw new IOException("Inconsistent state, the read shard hash is different from the built shard hash.");
        // }
    }

    public void serializeToStream(OutputStream out) throws IOException {
        updateHash();
        out.write(hash.getBytes());
        serializeToStreamWithoutHash(out);
    }

    private void serializeToStreamWithoutHash(OutputStream out) throws IOException {
        out.write(key.array());
        out.write(creationBlockHash.getBytes());
        Utils.uint32ToByteStreamLE(creationBlockHeight, out);
        Utils.uint32ToByteStreamLE(utxos.size(), out);
        for (TransactionOutPoint outpoint : utxos.keySet()) {
            UTXO utxo = utxos.get(outpoint);
            outpoint.serializeToStream(out);
            utxo.serializeToStream(out);
        }
    }

    /**
     * Computes the shard hash only when needed.
     */
    private void updateHash() throws IOException {
        if (!hashToDate) {
            hash = computeHash();
            hashToDate = true;
        }
    }

    /**
     * Computes the hash of the serialized shard.
     * hash = sha256(sha256( serialized(key, creation hash, creation height, utxos) ))
     * @return The computed hash
     * @throws IOException
     */
    private Sha256Hash computeHash() throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        serializeToStreamWithoutHash(bos);
        return Sha256Hash.twiceOf(bos.toByteArray());
    }

    /**
     *  Two shards are equal if they have the same key and are generated from the same block hash (creation date)
     */
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        UTXOShard cast = (UTXOShard) obj;
        return key.equals(cast.key) && creationBlockHash.equals(cast.creationBlockHash);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("UTXO shard");
        Long keyHumanReadable = Utils.readUint32(getKey().array(), 0);
        sb.append("\tkey: ").append(keyHumanReadable);
        sb.append("\thash: ").append(getHash());
        sb.append("\tutxos: ").append(getUtxosCount());

        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            for (UTXO utxo : getAllUTXOs()) {
                utxo.serializeToStream(bos);
            }
            double size = bos.toByteArray().length / 1024.0;
            sb.append("\tsize: ").append(String.format(Locale.US, "%.3f", size)).append(" KiB");
        } catch (IOException e) {
            log.error("Error serializing a UTXO shard, key: " + key.array(), e);
        }
        return sb.toString();
    }

    public ByteBuffer getKey() {
        return key;
    }

    public Sha256Hash getCreationBlockHash() {
        return creationBlockHash;
    }

    public int getCreationBlockHeight() {
        return creationBlockHeight;
    }

    /**
     * Used when versioning shards to update the current shard creation date without creating a new shard.
     */
    public void updateCreationDate(Sha256Hash creationBlockHash, int creationBlockHeight) {
        this.creationBlockHash = creationBlockHash;
        this.creationBlockHeight = creationBlockHeight;
    }

    public Collection<UTXO> getAllUTXOs() {
        return utxos.values();
    }

    public int getUtxosCount() {
        return utxos.size();
    }

    public UTXO getUTXO(TransactionOutPoint outpoint) {
        return utxos.get(outpoint);
    }

    public UTXO putUTXO(TransactionOutPoint outpoint, UTXO utxo) {
        hashToDate = false;
        return utxos.put(outpoint, utxo);
    }

    public UTXO removeUTXO(TransactionOutPoint outpoint) {
        hashToDate = false;
        return utxos.remove(outpoint);
    }

    public Sha256Hash getHash() {
        return hash;
    }
}
