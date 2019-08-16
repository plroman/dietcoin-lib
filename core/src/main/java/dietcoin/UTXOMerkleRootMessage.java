package dietcoin;

import java.io.IOException;
import java.io.OutputStream;

import org.bitcoinj.core.Message;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Sha256Hash;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UTXOMerkleRootMessage extends Message {
    private static final Logger log = LoggerFactory.getLogger(UTXOMerkleRootMessage.class);

    private Sha256Hash utxoMerkleRoot;

    /** Used when sending a message, works in pair with bitcoinSerializeToStream(). */
    public UTXOMerkleRootMessage(NetworkParameters params, Sha256Hash utxoMerkleRoot) {
        super(params);
        this.utxoMerkleRoot = utxoMerkleRoot;
    }

    @Override
    protected void bitcoinSerializeToStream(OutputStream stream) throws IOException {
        stream.write(getUtxoMerkleRoot().getReversedBytes());
    }

    /** Used when receiving a message, works in pair with parse(). */
    public UTXOMerkleRootMessage(NetworkParameters params, byte[] payloadBytes) {
        super(params, payloadBytes, 0);
    }

    @Override
    protected void parse() throws ProtocolException {
        utxoMerkleRoot = readHash();
        length = cursor;
    }

    public Sha256Hash getUtxoMerkleRoot() {
        return utxoMerkleRoot;
    }
}
