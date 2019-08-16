package dietcoin;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Collection;
import java.util.LinkedList;
import java.util.List;

import org.bitcoinj.core.Message;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UTXOShardsMessage extends Message {
    public static final String NAME = "shards";

    private static final Logger log = LoggerFactory.getLogger(UTXOShardsMessage.class);

    private List<UTXOShard> shards;

    /** Used when sending a message, works in pair with bitcoinSerializeToStream(). */
    public UTXOShardsMessage(NetworkParameters params, Collection<UTXOShard> shards) {
        super(params);
        this.shards = new LinkedList<UTXOShard>(shards);
    }

    @Override
    protected void bitcoinSerializeToStream(OutputStream stream) throws IOException {
        Utils.uint32ToByteStreamLE(shards.size(), stream);
        for (UTXOShard shard : shards) {
            shard.bitcoinSerializeToStream(stream);
        }
    }

    /** Used when receiving a message, works in pair with parse(). */
    public UTXOShardsMessage(NetworkParameters params, byte[] payloadBytes) {
        super(params, payloadBytes, 0);
    }

    @Override
    protected void parse() throws ProtocolException {
        // Read multiple shards with their metadata and data
        // - 4B nbShards
        //     - xB shard #1
        //     ...
        long nbShards = readUint32();
        shards = new LinkedList<UTXOShard>();
        for (int i = 0; i < nbShards; i++) {
            UTXOShard shard = new UTXOShard(params, payload, cursor);
            shards.add(shard);
            cursor += shard.getMessageSize();
        }
        length = cursor;
    }

    public List<UTXOShard> getShards() {
        return shards;
    }

}
