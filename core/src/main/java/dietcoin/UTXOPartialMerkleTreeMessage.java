package dietcoin;

import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;

import org.bitcoinj.core.Context;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.PartialMerkleTree;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Sha256Hash;

/**
 * The structure and protocol messages for sharing partial Merkle tree to prove the inclusion of transactions
 * in a block (merkleblock message) is reused to prove the inclusion of UTXO shards in the set of shards.
 * https://bitcoin.org/en/developer-reference#merkleblock
 *  **/
public class UTXOPartialMerkleTreeMessage extends PartialMerkleTree {
    public static final String NAME = "utxomtree";

    /** Dummy constructor for updateTreeDatabase() */
    protected UTXOPartialMerkleTreeMessage() {
        super(Context.get().getParams(), null, null, 0);
        store = null;
    }

    /** Used when creating a tree to answer a getutxomtree query **/
    public UTXOPartialMerkleTreeMessage(NetworkParameters params, byte[] bits, List<Sha256Hash> hashes, int origTxCount) {
        super(params, bits, hashes, origTxCount);
    }

    public UTXOPartialMerkleTreeMessage(NetworkParameters params, byte[] payloadBytes, int offset)
            throws ProtocolException {
        super(params, payloadBytes, offset);
    }

    /** Used when receiving a message, works in pair with parse(). */
    public UTXOPartialMerkleTreeMessage(NetworkParameters params, byte[] payloadBytes) {
        super(params, payloadBytes, 0);
    }

    @Override
    protected void parse() throws ProtocolException {
        super.parse();
    }

    // Helper class to update the tree, conveniently already written for another purpose
    protected class PairNode extends VersionedUTXOShardIndex {
        public PairNode(int index, UTXOShardKey shardKey) {
            super(index, shardKey);
        }
        public int getIndex() { return super.getDeletionHeight(); };
    }

    /** Update the MTree stored in database and version the modified nodes with the height of the current block */
    public static void updateTreeDatabase(LevelDBShardedBlockStore store, int blockHeight, Sha256Hash blockHash)
            throws BlockStoreException {
        /**
         * Algo:
         * for all the modified leaves and their parents, starting from the leaves:
         * - version the node
         * - update the node value based on (i) children's values, or (ii) new shard hash if the node is a leaf
         * - enqueue the node's parent
         */

        // Dummy object to be allowed to use the PairNode class
        UTXOPartialMerkleTreeMessage dummy = new UTXOPartialMerkleTreeMessage();

        // Get the tree leaf index of all the shards that were modified by this block
        Queue<PairNode> nodes = new LinkedList<PairNode>();
        HashSet<Integer> modifiedNodes = new HashSet<Integer>();
        for (UTXOShardKey shardKey : PrefixShardingPolicy.getAllKeysFor(blockHash, store)) {
            int index = store.getMerkleLeafIndex(shardKey);
            nodes.add(dummy.new PairNode(index, shardKey));
            modifiedNodes.add(index);
        }

        while (!nodes.isEmpty()) {
            PairNode node = nodes.poll();

            // Compute the node new hash
            Sha256Hash newValue = null;
            if (node.getShardKey() == null) {
                // Non-leaf: update the node with its children's hashes (in a complete tree)
                Sha256Hash hashLeft = store.getMerkleNode(2 * node.getIndex() + 1);
                if (hashLeft == null) {
                    hashLeft = Sha256Hash.ZERO_HASH;
                }
                Sha256Hash hashRight = store.getMerkleNode(2 * node.getIndex() + 2);
                if (hashRight == null) {
                    hashRight = Sha256Hash.ZERO_HASH;
                }
                newValue = PartialMerkleTree.combineLeftRight(hashLeft.getBytes(), hashRight.getBytes());
            } else {
                // Leaf: update the node with the shard hash
                newValue = Sha256Hash.ZERO_HASH;
                UTXOShard shard = store.getUTXOShard(node.getShardKey());
                if (shard != null) {
                    newValue = shard.getHash();
                }
            }

            // Update node's value and version its old value if there is one
            Sha256Hash oldValue = store.getMerkleNode(node.getIndex());
            if (oldValue != null) {
                store.versionedMerkleNodes.put(new VersionedMerkleTreeNodeIndex(blockHeight, node.getIndex()), oldValue);
                store.removeMerkleNode(node.getIndex());
            }
            store.putMerkleNode(node.getIndex(), newValue);

            // Reached the root of the tree
            if (node.getIndex() == 0) {
                break;
            }
            // Enqueue the parent node
            int parentIndex = node.getIndex() / 2;
            if (node.getIndex() % 2 == 0) {
                parentIndex--;
            }
            // Avoid processing the same node twice
            if (!modifiedNodes.contains(parentIndex)) {
                modifiedNodes.add(parentIndex);
                nodes.add(dummy.new PairNode(parentIndex, null));
            }
        }
    }
}
