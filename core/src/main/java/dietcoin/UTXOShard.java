package dietcoin;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

import org.bitcoinj.core.Context;
import org.bitcoinj.core.Message;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UTXOShard extends Message {
    public static final int LENGTH_REQUEST = 32 + 32; // Only key and creationBlockHash, utxos is empty

    private static final Logger log = LoggerFactory.getLogger(UTXOShard.class);

    private UTXOShardKey key;
    private Sha256Hash creationBlockHash;
    private int creationBlockHeight;
    private TreeSet<TransactionOutPoint> outpoints;
    private Sha256Hash hash;

    private Map<TransactionOutPoint, byte[]> serializedOutpoints;
    private boolean hashToDate;


    /** Used to create a shard query when sending/receiving it. */
    public UTXOShard(UTXOShardKey key, Sha256Hash creationBlockHash) {
        this(key, creationBlockHash, -1, new TreeSet<TransactionOutPoint>());
        this.hashToDate = true;
    }

    @Override
    protected void bitcoinSerializeToStream(OutputStream stream) throws IOException {
        stream.write(Utils.reverseBytes(getKey().getBytes()));
        stream.write(getCreationBlockHash().getReversedBytes());
        Utils.uint32ToByteStreamLE(getCreationBlockHeight(), stream);
        // outpoints are sent separately
    }

    /** Used when receiving a shard, works in pair with parse(). */
    public UTXOShard(NetworkParameters params, byte[] payloadBytes) {
        super(params, payloadBytes, 0);
    }

    public UTXOShard(NetworkParameters params, byte[] payloadBytes, int offset) {
        super(params, payloadBytes, offset);
    }

    @Override
    protected void parse() {
        // Read the metadata of a shard
        // - 32B key of shard
        // - 32B block creation hash of shard
        // - 4B block creation height of shard
        int initialCursor = cursor;
        key = UTXOShardKey.wrap(Utils.reverseBytes(readBytes(Sha256Hash.LENGTH)));
        creationBlockHash = readHash();
        creationBlockHeight = (int) readUint32();
        length = cursor - initialCursor;

        outpoints = new TreeSet<TransactionOutPoint>();
        serializedOutpoints = new HashMap<TransactionOutPoint, byte[]>();
        hash = null;
        hashToDate = false;
    }

    /** Used to create an empty shard to fill later. */
    public UTXOShard(UTXOShardKey key, Sha256Hash creationBlockHash, int creationBlockHeight) {
        this(key, creationBlockHash, creationBlockHeight, new TreeSet<TransactionOutPoint>());
    }

    /** Copy constructor, watch out for the Collections content that don't get copied */
    public UTXOShard(UTXOShard dolly) {
        this.key = dolly.key;
        this.creationBlockHash = dolly.creationBlockHash;
        this.creationBlockHeight = dolly.creationBlockHeight;
        this.outpoints = new TreeSet<TransactionOutPoint>();
        for (TransactionOutPoint outpoint : dolly.outpoints) {
            this.outpoints.add(new TransactionOutPoint(Context.get().getParams(), outpoint.getIndex(), outpoint.getHash()));
        }
        this.serializedOutpoints = dolly.serializedOutpoints;
        this.hash = dolly.hash;
        this.hashToDate = dolly.hashToDate;
    }

    private UTXOShard(UTXOShardKey key, Sha256Hash creationBlockHash, int creationBlockHeight, TreeSet<TransactionOutPoint> outpoints) {
        this.key = key;
        this.creationBlockHash = creationBlockHash;
        this.creationBlockHeight = creationBlockHeight;
        this.outpoints = outpoints;
        this.serializedOutpoints = new HashMap<TransactionOutPoint, byte[]>();
        this.hash = null;
        this.hashToDate = false;
    }

    /** Used for database serializing, works in pair with serializeToStream(). */
    public UTXOShard(NetworkParameters params, InputStream in) throws IOException {
        this.serializedOutpoints = new HashMap<TransactionOutPoint, byte[]>();
        this.hashToDate = true;

        this.hash = Sha256Hash.fromStream(in);
        this.key = UTXOShardKey.fromStream(in);
        this.creationBlockHash = Sha256Hash.fromStream(in);
        this.creationBlockHeight = (int) Utils.readUint32FromByteStreamLE(in);

        int size = (int) Utils.readUint32FromByteStreamLE(in);
        this.outpoints = new TreeSet<TransactionOutPoint>();
        for (int i = 0; i < size; i++) {
            this.outpoints.add(new TransactionOutPoint(params, in));
        }
    }

    public void serializeToStream(OutputStream out) throws IOException {
        out.write(getHash().getBytes());
        serializeToStreamWithoutHash(out);
    }

    private void serializeToStreamWithoutHash(OutputStream out) throws IOException {
        out.write(getKey().getBytes());
        out.write(creationBlockHash.getBytes());
        Utils.uint32ToByteStreamLE(creationBlockHeight, out);

        Utils.uint32ToByteStreamLE(outpoints.size(), out);
        for (TransactionOutPoint outpoint : outpoints) {
            byte[] bytes = serializedOutpoints.get(outpoint);
            if (bytes == null) {
                // Store in memory the serialization to avoid having to recompute it
                ByteArrayOutputStream localOut = new ByteArrayOutputStream();
                outpoint.serializeToStream(localOut);
                bytes = localOut.toByteArray();
                serializedOutpoints.put(outpoint, bytes);
            }
            out.write(bytes);
        }
    }

    public Sha256Hash getHash() {
        updateHash();
        return hash;
    }

    /** Computes the shard hash only when needed. */
    private void updateHash() {
        if (!hashToDate) {
            hash = computeHash();
            hashToDate = true;
        }
    }

    /**
     * Computes the hash of the serialized shard.
     * hash = sha256(sha256( serialized(key, creation hash, creation height, utxo outpoints) ))
     * @return The computed hash
     * @throws IOException
     */
    private Sha256Hash computeHash() {
        Sha256Hash hash = null;
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            serializeToStreamWithoutHash(bos);
            hash = Sha256Hash.twiceOf(bos.toByteArray());
        } catch (IOException e) {
            log.error("Error computing shard hash of key " + getKey().getBytes() + ": ", e);
        }
        return hash;
    }

    /** Two shards are equal if they have the same key and are generated from the same block hash (creation date). */
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        UTXOShard cast = (UTXOShard) obj;
        return creationBlockHash.equals(cast.creationBlockHash) && getKey().equals(cast.getKey());
    }

    @Override
    public int hashCode() {
        return Objects.hash(getCreationBlockHash(), getKey());
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("UTXO shard");
        Long keyHumanReadable = Utils.readUint32(getKey().getBytes(), 0);
        sb.append("\tkey: ").append(keyHumanReadable);
        sb.append("\thash: ").append(getHash());
        sb.append("\toutpoints: ").append(getOutPoints().size());

        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            for (TransactionOutPoint outpoint : getOutPoints()) {
                outpoint.serializeToStream(bos);
            }
            double size = bos.toByteArray().length / 1024.0;
            sb.append("\tsize: ").append(String.format(Locale.US, "%.3f", size)).append(" KiB");
        } catch (IOException e) {
            log.error("Error serializing a UTXO shard, key: " + getKey().getBytes(), e);
        }
        sb.append("\tcreation height: ").append(getCreationBlockHeight());
        return sb.toString();
    }

    public UTXOShardKey getKey() {
        return key;
    }

    public Sha256Hash getCreationBlockHash() {
        return creationBlockHash;
    }

    public int getCreationBlockHeight() {
        return creationBlockHeight;
    }

    /** Used when versioning shards to update the current shard creation date without creating a new shard. */
    public void updateCreationDate(Sha256Hash creationBlockHash, int creationBlockHeight) {
        this.creationBlockHash = creationBlockHash;
        this.creationBlockHeight = creationBlockHeight;
    }

    public TreeSet<TransactionOutPoint> getOutPoints() {
        return outpoints;
    }

    public boolean containsOutPoint(Sha256Hash hash, long index) {
        return outpoints.contains(new TransactionOutPoint(Context.get().getParams(), index, hash));
    }

    public boolean addOutPoint(Sha256Hash hash, long index) {
        boolean newItem = outpoints.add(new TransactionOutPoint(Context.get().getParams(), index, hash));
        if (newItem) {
            hashToDate = false;
        }
        return newItem;
    }

    public boolean removeOutPoint(Sha256Hash hash, long index) {
        TransactionOutPoint outpoint = new TransactionOutPoint(Context.get().getParams(), index, hash);
        boolean wasPresent = outpoints.remove(outpoint);
        if (wasPresent) {
            hashToDate = false;
            serializedOutpoints.remove(outpoint);
        }
        return wasPresent;
    }
}
