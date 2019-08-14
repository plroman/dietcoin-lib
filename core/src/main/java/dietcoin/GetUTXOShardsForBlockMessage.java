package dietcoin;

import java.io.IOException;
import java.io.OutputStream;

import org.bitcoinj.core.Message;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Sha256Hash;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GetUTXOShardsForBlockMessage extends Message {
    private static final Logger log = LoggerFactory.getLogger(GetUTXOShardsForBlockMessage.class);

    private Sha256Hash blockHash;

    /** Used when sending a message, works in pair with bitcoinSerializeToStream(). */
    public GetUTXOShardsForBlockMessage(NetworkParameters params, Sha256Hash blockHash) {
        super(params);
        this.blockHash = blockHash;
    }

    @Override
    protected void bitcoinSerializeToStream(OutputStream stream) throws IOException {
        stream.write(blockHash.getReversedBytes());
    }

    /** Used when receiving a message, works in pair with parse(). */
    public GetUTXOShardsForBlockMessage(NetworkParameters params, byte[] payloadBytes) {
        super(params, payloadBytes, 0);
    }

    @Override
    protected void parse() throws ProtocolException {
        blockHash = readHash();
        length = cursor;
    }

    public Sha256Hash getBlockHash() {
        return blockHash;
    }

    @Override
    public String toString() {
        return "message getutxoshardsblk with block hash: " + getBlockHash();
    }
}
