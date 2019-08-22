package dietcoin;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collection;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import org.bitcoinj.core.Coin;
import org.bitcoinj.core.Message;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.UTXO;
import org.bitcoinj.core.Utils;
import org.bitcoinj.script.Script;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UTXOShard extends Message {
    public static final int LENGTH_REQUEST = 32 + 32; // Only key and creationBlockHash, utxos is empty

    private static final Logger log = LoggerFactory.getLogger(UTXOShard.class);

    private UTXOShardKey key;
    private Sha256Hash creationBlockHash;
    private int creationBlockHeight;
    // TODO DTC: could maybe replace TreeMap with HashMap and sort only when serializing
    // but the copy-then-sorting overhead on the entire map might be bigger than sorting
    // when putting/removing items as is done now
    private Map<TransactionOutPoint, UTXO> utxos;
    private Sha256Hash hash;
    private boolean hashToDate;

    private Map<TransactionOutPoint, byte[]> serializedItems;


    /** Used to create a shard query when sending/receiving it. */
    public UTXOShard(UTXOShardKey key, Sha256Hash creationBlockHash) {
        this(key, creationBlockHash, -1, new TreeMap<TransactionOutPoint, UTXO>());
    }

    @Override
    protected void bitcoinSerializeToStream(OutputStream stream) throws IOException {
        stream.write(Utils.reverseBytes(getKey().getBytes()));
        stream.write(getCreationBlockHash().getReversedBytes());
        Utils.uint32ToByteStreamLE(getCreationBlockHeight(), stream);
        Utils.uint32ToByteStreamLE(utxos.size(), stream);
        for (UTXO utxo : utxos.values()) {
            stream.write(utxo.getHash().getReversedBytes());
            Utils.uint32ToByteStreamLE(utxo.getIndex(), stream);
            Utils.int64ToByteStreamLE(utxo.getValue().getValue(), stream);
            Utils.uint32ToByteStreamLE(utxo.getHeight(), stream);
            stream.write(new byte[]{utxo.isCoinbase() ? (byte) 1 : 0});
            byte[] script = utxo.getScript().getProgram();
            Utils.uint32ToByteStreamLE(script.length, stream);
            stream.write(script);
        }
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
        // Read a shard with its metadata (key, date) and data (UTXOs)
        // - 32B key of shard
        // - 32B block creation hash of shard
        // - 32B block creation height of shard
        // - 4B nbUTXOs in shard
        //     - xB UTXO #1
        //     ...
        int initialCursor = cursor;
            serializedItems = new HashMap<TransactionOutPoint, byte[]>();
            key = UTXOShardKey.wrap(Utils.reverseBytes(readBytes(Sha256Hash.LENGTH)));
            creationBlockHash = readHash();
            creationBlockHeight = (int) readUint32();
            long nbUtxos = readUint32();
            utxos = new TreeMap<TransactionOutPoint, UTXO>();
            for (int i = 0; i < nbUtxos; i++) {
                // TODO: move that to UTXO.parse() instead?
                Sha256Hash txHash = readHash();
                long index = readUint32();
                Coin value = Coin.valueOf(readInt64());
                int height = (int) readUint32();
                boolean coinbase = readBytes(1)[0] == 1;
                int scriptLength = (int) readUint32();
                Script script = new Script(readBytes(scriptLength));

                TransactionOutPoint outpoint = new TransactionOutPoint(getParams(), index, txHash);
                UTXO utxo = new UTXO(txHash, index, value, height, coinbase, script);
                putUTXO(outpoint, utxo);

            }
            this.hash = Sha256Hash.ZERO_HASH;
            length = cursor - initialCursor;
    }

    /** Used to create an empty shard to fill later. */
    public UTXOShard(UTXOShardKey key, Sha256Hash creationBlockHash, int creationBlockHeight) {
        this(key, creationBlockHash, creationBlockHeight, new TreeMap<TransactionOutPoint, UTXO>());
    }

    private UTXOShard(UTXOShardKey key, Sha256Hash creationBlockHash, int creationBlockHeight, Map<TransactionOutPoint, UTXO> utxos) {
        this.key = key;
        this.creationBlockHash = creationBlockHash;
        this.creationBlockHeight = creationBlockHeight;
        this.utxos = new TreeMap<TransactionOutPoint, UTXO>(utxos);
        this.hash = Sha256Hash.ZERO_HASH;
        this.hashToDate = false;
        this.serializedItems = new HashMap<TransactionOutPoint, byte[]>();
    }

    /** Used for database serializing, works in pair with serializeToStream(). */
    public UTXOShard(NetworkParameters params, InputStream in) throws IOException {
        this.hashToDate = false;
        this.serializedItems = new HashMap<TransactionOutPoint, byte[]>();

        byte[] hashBytes = new byte[Sha256Hash.LENGTH];
        if (in.read(hashBytes) != Sha256Hash.LENGTH)
            throw new EOFException();
        this.hash = Sha256Hash.wrap(hashBytes);

        byte[] keyBytes = new byte[Sha256Hash.LENGTH];
        if (in.read(keyBytes) != Sha256Hash.LENGTH)
            throw new EOFException();
        this.key = UTXOShardKey.wrap(keyBytes);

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
    }

    public void serializeToStream(OutputStream out) throws IOException {
        updateHash();
        out.write(hash.getBytes());
        serializeToStreamWithoutHash(out);
    }

    private void serializeToStreamWithoutHash(OutputStream out) throws IOException {
        out.write(getKey().getBytes());
        out.write(creationBlockHash.getBytes());
        Utils.uint32ToByteStreamLE(creationBlockHeight, out);
        Utils.uint32ToByteStreamLE(utxos.size(), out);
        for (TransactionOutPoint outpoint : utxos.keySet()) {
            byte[] itemBytes = serializedItems.get(outpoint);
            if (itemBytes == null) {
                // Store the serialization of an immutable pair (outpoint, utxo) to avoid having to recompute it
                UTXO utxo = utxos.get(outpoint);

                ByteArrayOutputStream localOut = new ByteArrayOutputStream();
                outpoint.serializeToStream(localOut);
                utxo.serializeToStream(localOut);

                itemBytes = localOut.toByteArray();
                serializedItems.put(outpoint, itemBytes);
            }
            out.write(itemBytes);
        }
    }


    public Sha256Hash getHash() {
        try {
            updateHash();
        } catch (IOException e) {
            log.error("Error computing shard hash of key " + getKey().getBytes() + ": ", e);
        }
        return hash;
    }

    /** Computes the shard hash only when needed. */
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

    /** Two shards are equal if they have the same key and are generated from the same block hash (creation date). */
    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        UTXOShard cast = (UTXOShard) obj;
        return creationBlockHash.equals(cast.creationBlockHash) && getKey().equals(cast.getKey());
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("UTXO shard");
        Long keyHumanReadable = Utils.readUint32(getKey().getBytes(), 0);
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
        UTXO utxo = utxos.remove(outpoint);
        if (utxo != null) {
            hashToDate = false;
            serializedItems.remove(outpoint);
        }
        return utxo;
    }
}
