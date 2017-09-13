package dietcoin;

import java.math.BigInteger;
import java.util.Collection;
import java.util.LinkedList;
import java.util.List;

import org.bitcoinj.core.Message;
import org.bitcoinj.core.MessageSerializer;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.Utils;

public class GetUTXOShardsMessage extends Message {

    private List<UTXOShard> shards;

    public GetUTXOShardsMessage(NetworkParameters params, Collection<UTXOShard> shards) {
        super(params);
        this.shards = factoryListUTXOShard(shards);
    }

    public GetUTXOShardsMessage(NetworkParameters params, byte[] payloadBytes) {
        super(params, payloadBytes, 0);
    }

    public GetUTXOShardsMessage(NetworkParameters params, byte[] payload, int offset, int protocolVersion)
            throws ProtocolException {
        super(params, payload, offset, protocolVersion);
        // TODO Auto-generated constructor stub
    }

    public GetUTXOShardsMessage(NetworkParameters params, byte[] payload, int offset, int protocolVersion,
            MessageSerializer serializer, int length) throws ProtocolException {
        super(params, payload, offset, protocolVersion, serializer, length);
        // TODO Auto-generated constructor stub
    }

    public GetUTXOShardsMessage(NetworkParameters params, byte[] payload, int offset) throws ProtocolException {
        super(params, payload, offset);
        // TODO Auto-generated constructor stub
    }

    public GetUTXOShardsMessage(NetworkParameters params, byte[] payload, int offset, MessageSerializer serializer,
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

    @Override
    protected void parse() throws ProtocolException {
        shards = factoryListUTXOShardEmpty();
        long nbShards = readUint32();
        for (int i = 0; i < nbShards; i++) {
            BigInteger key = new BigInteger(1, Utils.reverseBytes(readBytes(32)));
            Sha256Hash creationDate = readHash();
            shards.add(new UTXOShard(key, creationDate));
        }
    }

}
