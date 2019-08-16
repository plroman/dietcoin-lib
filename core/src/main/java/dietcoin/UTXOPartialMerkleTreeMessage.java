package dietcoin;

import java.util.List;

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
}


