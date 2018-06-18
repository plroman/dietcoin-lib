package dietcoin;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.bitcoinj.core.Coin;
import org.bitcoinj.core.Message;
import org.bitcoinj.core.MessageSerializer;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.PartialMerkleTree;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.UTXO;
import org.bitcoinj.core.Utils;
import org.bitcoinj.core.VerificationException;
import org.bitcoinj.script.Script;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UTXOShardsMessage extends Message {
    private static final Logger log = LoggerFactory.getLogger(UTXOShard.class);

    private List<UTXOShard> shards;
    private PartialMerkleTree merkleTree;
    private Sha256Hash merkleRoot;

    public UTXOShardsMessage(NetworkParameters params, byte[] payload, int offset, int protocolVersion)
            throws ProtocolException {
        super(params, payload, offset, protocolVersion);
        // TODO Auto-generated constructor stub
    }

    public UTXOShardsMessage(NetworkParameters params, byte[] payload, int offset, int protocolVersion,
            MessageSerializer serializer, int length) throws ProtocolException {
        super(params, payload, offset, protocolVersion, serializer, length);
        // TODO Auto-generated constructor stub
    }

    public UTXOShardsMessage(NetworkParameters params, byte[] payload, int offset) throws ProtocolException {
        super(params, payload, offset);
        // TODO Auto-generated constructor stub
    }

    public UTXOShardsMessage(NetworkParameters params, byte[] payload, int offset, MessageSerializer serializer,
            int length) throws ProtocolException {
        super(params, payload, offset, serializer, length);
        // TODO Auto-generated constructor stub
    }

    private List<UTXOShard> factoryListUTXOShardEmpty() {
        return factoryListUTXOShard(null);
    }

    private List<UTXOShard> factoryListUTXOShard(Collection<UTXOShard> dolly) {
        return new LinkedList<UTXOShard>(dolly);
    }

    public List<UTXOShard> getShards() {
        return shards;
    }

    @Override
    protected void parse() throws ProtocolException {
        // Read multiple shards with their metadata (key, date), data (UTXOs) and their associated partial merkle tree
        // - 4B nbShards
        //     - 32B key of shard #1
        //     - 32B date of shard #1
        //     - 4B nbUTXOs in shard #1
        //         - 4B size UTXO #1 = x
        //         - xB UTXO #1
        //         ...
        //     ...
        // - partial merkle tree
        try {
            long nbShards = readUint32();
            shards = factoryListUTXOShardEmpty();
            for (int i = 0; i < nbShards; i++) {
                ByteBuffer key = ByteBuffer.wrap(Utils.reverseBytes(readBytes(32)));
                Sha256Hash creationDate = readHash();
                int nbUTXOs = (int) readUint32();

                // TODO: use the current stream instead of creating another one just to compute the hash(UTXOs)
                ByteArrayOutputStream concatenatedUtxos = new ByteArrayOutputStream();
                Map<TransactionOutPoint, UTXO> utxos = new HashMap<TransactionOutPoint, UTXO>();
                for (int j = 0; j < nbUTXOs; j++) {
                    // TODO: move that to UTXO.parse() instead?
                    Sha256Hash blockHash = readHash();
                    long index = readUint32();
                    Coin value = Coin.valueOf(readInt64());
                    int height = (int) readUint32();
                    boolean coinbase = (readBytes(1)[0] == 1);
                    int scriptLength = (int) readUint32();
                    Script script = new Script(readBytes(scriptLength));

                    TransactionOutPoint outpoint = new TransactionOutPoint(getParams(), index, blockHash);
                    UTXO utxo = new UTXO(blockHash, index, value, height, coinbase, script);
                    utxos.put(outpoint, utxo);

                    // Concatenate all the UTXOs of one shard to compute their hash
                    utxo.serializeToStream(concatenatedUtxos);
                }
                concatenatedUtxos.flush();

                // TODO DTC: check shard hash
                Sha256Hash shardHash = Sha256Hash.wrapReversed(concatenatedUtxos.toByteArray());
                shards.add(new UTXOShard(key, creationDate, utxos));
            }

            // Parse the partial merkle tree, based on PartialMerkleTree.parse()
            int nodeCount = (int) readUint32();
            int nbHashes = (int) readVarInt();
            List<Sha256Hash> hashes = new ArrayList<Sha256Hash>(nbHashes);
            for (int i = 0; i < nbHashes; i++) {
                hashes.add(readHash());
            }
            int lengthFlags = (int) readVarInt();
            byte[] flags = readBytes(lengthFlags);
            merkleTree = new PartialMerkleTree(params, flags, hashes, nodeCount);
            merkleRoot = null;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    // Compare the merkle root from the message with the one given in argument
    public void verifyMerkleRoot(Sha256Hash utxoMerkleRootFromBlock) throws VerificationException {
        if (merkleRoot == null) {
            List<Sha256Hash> matchedHashes = new ArrayList<Sha256Hash>();
            merkleRoot = merkleTree.getTxnHashAndMerkleRoot(matchedHashes);

            // Check that the shards are in the tree leaves
            Set<Sha256Hash> hashesInTree = new HashSet<Sha256Hash>();
            for (Sha256Hash hash: matchedHashes) {
                hashesInTree.add(hash);
            }
            for (UTXOShard shard: shards) {
                if (!hashesInTree.contains(shard.getHash())) {
                    throw new VerificationException("Shard hash not in merkle tree leaves: " + shard.getHash());
                }
            }
        }

        if (!merkleRoot.equals(utxoMerkleRootFromBlock)) {
            log.error("Merkle tree did not verify");
            throw new VerificationException("Merkle hashes from message and from block do not match: "
                    + merkleRoot + " vs " + utxoMerkleRootFromBlock);
        }
    }

}
