package dietcoin;

import java.math.BigInteger;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

import org.bitcoinj.core.Coin;
import org.bitcoinj.core.Message;
import org.bitcoinj.core.MessageSerializer;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.ProtocolException;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.UTXO;
import org.bitcoinj.core.Utils;
import org.bitcoinj.script.Script;

public class UTXOShardsMessage extends Message {
    private List<UTXOShard> shards;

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
        return new LinkedList<>(dolly);
    }

    public List<UTXOShard> getShards() {
        return shards;
    }

    @Override
    protected void parse() throws ProtocolException {
        // Read multiple shards with its metadata (key, date) and data (UTXOs)
        // - 4B nbShards
        //     - 32B key of shard #1
        //     - 32B date of shard #1
        //     - 4B nbUTXOs in shard #1
        //         - 4B size UTXO #1
        //         - XB UTXO #1
        // ...
        long nbShards = readUint32();
        shards = factoryListUTXOShardEmpty();
        for (int i = 0; i < nbShards; i++) {
            BigInteger key = new BigInteger(1, Utils.reverseBytes(readBytes(32)));
            Sha256Hash creationDate = readHash();
            long nbUTXOs = readUint32();
            Map<TransactionOutPoint, UTXO> utxos = new HashMap<>();
            for (int j = 0; j < nbUTXOs; j++) {
                Sha256Hash hash = readHash();
                long index = readUint32();
                Coin value = Coin.valueOf(readInt64());
                int height = (int) readUint32();
                boolean coinbase = (readBytes(1)[0] == 1);
                long scriptLength = readUint32();
                Script script = new Script(readBytes((int) scriptLength));

                TransactionOutPoint outpoint = new TransactionOutPoint(getParams(), index, hash);
                UTXO utxo = new UTXO(hash, index, value, height, coinbase, script);
                utxos.put(outpoint, utxo);
            }
            shards.add(new UTXOShard(key, creationDate, utxos));
        }
    }

}
