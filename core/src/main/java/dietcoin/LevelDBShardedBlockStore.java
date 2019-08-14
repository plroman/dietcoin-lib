package dietcoin;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.bitcoinj.core.Address;
import org.bitcoinj.core.AddressFormatException;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.ScriptException;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.StoredBlock;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.UTXO;
import org.bitcoinj.core.UTXOProviderException;
import org.bitcoinj.core.Utils;
import org.bitcoinj.script.Script;
import org.bitcoinj.store.BlockStoreException;
import org.bitcoinj.store.LevelDBFullPrunedBlockStore;
import org.iq80.leveldb.DBException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LevelDBShardedBlockStore extends LevelDBFullPrunedBlockStore {
    // LRUCache
    protected class LRUShardCache extends LinkedHashMap<DatabaseKey, UTXOShard> {
        private static final long serialVersionUID = 1L;
        private int capacity;

        public LRUShardCache(int capacity, float loadFactor) {
            super(capacity, loadFactor, true);
            this.capacity = capacity;
        }

        @Override
        protected boolean removeEldestEntry(Map.Entry<DatabaseKey, UTXOShard> eldest) {
            return size() > this.capacity;
        }
    }

    // Copied from LevelDBFullPrunedBlockStore.KeyType, fastest way to inherit an enum
    protected enum KeyTypeExtended {
        CREATED, CHAIN_HEAD_SETTING, VERIFIED_CHAIN_HEAD_SETTING, VERSION_SETTING, HEADERS_ALL, UNDOABLEBLOCKS_ALL, HEIGHT_UNDOABLEBLOCKS, OPENOUT_ALL, ADDRESS_HASHINDEX,
        /** Dietcoin specific */
        UTXO_SHARDING_POLICY, UTXO_SHARDS_CURRENT, UTXO_SHARDS_VERSIONED, UTXO_SHARDS_HISTORY
    }

    protected static final int DB_KEY_LENGTH_UTXO_SHARD = 1 + Sha256Hash.LENGTH; // enum ordinal + shard key
    protected static final int DB_KEY_LENGTH_UTXO_SHARD_VERSIONED = 1 + Sha256Hash.LENGTH + 4; // enum ordinal + shard key + deletion height

    private static final Logger log = LoggerFactory.getLogger(LevelDBShardedBlockStore.class);

    // LRU Cache for getUTXOShard
    protected Map<DatabaseKey, UTXOShard> utxoShardCache;
    // Additional cache to cope with case when transactions are rolled back
    // e.g. when block fails to verify.
    protected Map<DatabaseKey, UTXOShard> utxoShardUncommittedCache;
    protected Set<DatabaseKey> utxoShardUncommittedDeletedCache;

    // Versioning for shards, keep shards deleted in the last few blocks for cache and to send to diet nodes
    private int shardMaxAge;
    // Ordered queue of versioned shards (dbKey, deletion height), oldest shard first
    private Deque<VersionedUTXOShardIndex> versionedShards;


    public LevelDBShardedBlockStore(NetworkParameters params, String filename, int blockCount, int shardMaxAge) {
        super(params, filename, blockCount);
        this.shardMaxAge = shardMaxAge;
    }

    public LevelDBShardedBlockStore(NetworkParameters params, String filename, int blockCount, int shardMaxAge, long leveldbReadCache,
            int leveldbWriteCache, int openOutCache, boolean instrument, int exitBlock) {
        super(params, filename, blockCount, leveldbReadCache, leveldbWriteCache, openOutCache, instrument, exitBlock);
        this.shardMaxAge = shardMaxAge;
    }

    @Override
    protected void beginMethod(String name) {
        if (instrument) {
            super.beginMethod(name);
        }
    }

    @Override
    protected void endMethod(String name) {
        if (instrument) {
            super.endMethod(name);
        }
    }

    @Override
    protected void createNewStore(NetworkParameters params) throws BlockStoreException {
        super.createNewStore(params);
        versionedShards = new LinkedList<VersionedUTXOShardIndex>();
    }

    @Override
    protected void openDB() {
        super.openDB();
        utxoShardCache = new LRUShardCache(openOutCache, 0.75f);
        // Disable the legacy UTXO cache or force it to produce exceptions
        utxoCache = null;
    }

    @Override
    protected void initFromDb() throws BlockStoreException {
        super.initFromDb();
        readAndInitShardingPolicy();
        readAndInitShardsHistory();
    }

    @Override
    public void resetStore() {
        super.resetStore();
        utxoShardCache = new LRUShardCache(openOutCache, 0.75f);
        // Disable the legacy UTXO cache or force it to produce exceptions
        utxoCache = null;
    }

    // Only kept here to make sure everything needed is implemented
    @Override
    public void close() throws BlockStoreException {
        super.close();
    }

    @Override
    public void beginDatabaseBatchWrite() throws BlockStoreException {
        if (!autoCommit) {
            return;
        }
        // Super call must be put after the auto commit test
        super.beginDatabaseBatchWrite();
        beginMethod("beginDatabaseBatchWrite");
        try {
            utxoShardUncommittedCache = new HashMap<DatabaseKey, UTXOShard>();
            utxoShardUncommittedDeletedCache = new HashSet<DatabaseKey>();
            // Disable the legacy UTXO cache or force it to produce exceptions
            utxoUncommittedCache = null;
            utxoUncommittedDeletedCache = null;
        } finally {
            endMethod("beginDatabaseBatchWrite");
        }
    }

    @Override
    public void commitDatabaseBatchWrite() throws BlockStoreException {
        if (batch == null) {
            return;
        }
        beginMethod("commitDatabaseBatchWrite");
        try {
            uncommited = null;
            uncommitedDeletes = null;

            db.write(batch);
            // order of these is not important as we only allow entry to be in one
            // or the other.
            // must update cache with uncommitted adds/deletes.
            for (Map.Entry<DatabaseKey, UTXOShard> entry : utxoShardUncommittedCache.entrySet()) {
                utxoShardCache.put(entry.getKey(), entry.getValue());
            }
            utxoShardUncommittedCache = null;
            for (DatabaseKey entry : utxoShardUncommittedDeletedCache) {
                utxoShardCache.remove(entry);
            }
            utxoShardUncommittedDeletedCache = null;

            autoCommit = true;

            try {
                batch.close();
                batch = null;
            } catch (IOException e) {
                log.error("Error in db commit.", e);
                throw new BlockStoreException("could not close batch.");
            }

            if (instrument && verifiedChainHeadBlock.getHeight() % 1000 == 0) {
                log.info("Height: " + verifiedChainHeadBlock.getHeight());
                dumpStats();
                if (verifiedChainHeadBlock.getHeight() == exitBlock) {
                    System.err.println("Exit due to exitBlock set");
                    System.exit(1);
                }
            }
        } finally {
            endMethod("commitDatabaseBatchWrite");
        }
    }

    @Override
    public void abortDatabaseBatchWrite() throws BlockStoreException {
        utxoShardUncommittedCache = null;
        utxoShardUncommittedDeletedCache = null;
        super.abortDatabaseBatchWrite();
    }

    public void readAndInitShardingPolicy() throws BlockStoreException {
        beginMethod("readAndInitShardingPolicy");
        try {
            byte[] policyBytes = batchGet(getKey(KeyTypeExtended.UTXO_SHARDING_POLICY));
            ByteArrayInputStream bis = new ByteArrayInputStream(policyBytes);
            PrefixShardingPolicy.deserializeFromStream(bis);
        } catch (IOException e) {
            throw new BlockStoreException("Error loading sharding policy from database: " + e);
        } finally {
            endMethod("readAndInitShardingPolicy");
        }
    }

    public void setShardingPolicy(int keyLengthInBits) throws BlockStoreException {
        PrefixShardingPolicy.setKeyLengthInBit(keyLengthInBits);

        // Store the sharding policy
        beginMethod("setShardingPolicy");
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            PrefixShardingPolicy.serializeToStream(bos);
            batchPut(getKey(KeyTypeExtended.UTXO_SHARDING_POLICY), bos.toByteArray());
        } catch (IOException e) {
            throw new BlockStoreException("Error storing sharding policy to database: " + e);
        } finally {
            endMethod("setShardingPolicy");
        }
    }

    public void readAndInitShardsHistory() throws BlockStoreException {
        beginMethod("readAndInitShardsHistory");
        try {
            byte[] historyBytes = batchGet(getKey(KeyTypeExtended.UTXO_SHARDS_HISTORY));
            ByteArrayInputStream bis = new ByteArrayInputStream(historyBytes);

            byte[] arraySizeBytes = new byte[4];
            if (bis.read(arraySizeBytes) != 4)
                throw new EOFException();
            int arraySize = (int) Utils.readUint32(arraySizeBytes, 0);

            this.versionedShards = new LinkedList<VersionedUTXOShardIndex>();
            for (int i = 0; i < arraySize; i++) {
                versionedShards.add(new VersionedUTXOShardIndex(bis));
            }
        } catch (IOException e) {
            throw new BlockStoreException("Error loading UTXO shards history from database: " + e);
        } finally {
            endMethod("readAndInitShardsHistory");
        }
    }

    public void storeShardsHistory() throws BlockStoreException {
        beginMethod("storeShardsHistory");
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            Utils.uint32ToByteStreamLE(versionedShards.size(), bos);
            for (VersionedUTXOShardIndex shard : versionedShards) {
                shard.serializeToStream(bos);
            }
            batchPut(getKey(KeyTypeExtended.UTXO_SHARDS_HISTORY), bos.toByteArray());
        } catch (IOException e) {
            throw new BlockStoreException("Error storing UTXO shards history to database: " + e);
        } finally {
            endMethod("storeShardsHistory");
        }
    }

    protected byte[] getKey(KeyTypeExtended keytype) {
        byte[] key = new byte[1];
        key[0] = (byte) keytype.ordinal();
        return key;
    }

    public DatabaseKey getUTXOShardDbKey(UTXOShardKey shardKey) {
        byte[] dbKey = new byte[DB_KEY_LENGTH_UTXO_SHARD];
        dbKey[0] = (byte) KeyTypeExtended.UTXO_SHARDS_CURRENT.ordinal();
        System.arraycopy(shardKey.getBytes(), 0, dbKey, 1, Sha256Hash.LENGTH);
        return DatabaseKey.wrap(dbKey);
    }

    public DatabaseKey getVersionedUTXOShardDbKey(UTXOShardKey shardKey, int deletionHeight) {
        byte[] dbKey = new byte[DB_KEY_LENGTH_UTXO_SHARD_VERSIONED];
        dbKey[0] = (byte) KeyTypeExtended.UTXO_SHARDS_VERSIONED.ordinal();
        System.arraycopy(shardKey.getBytes(), 0, dbKey, 1, Sha256Hash.LENGTH);
        Utils.uint32ToByteArrayLE(deletionHeight, dbKey, 1 + Sha256Hash.LENGTH);
        return DatabaseKey.wrap(dbKey);
    }

    public UTXOShard getUTXOShard(UTXOShardKey shardKey) throws BlockStoreException {
        beginMethod("getUTXOShard");
        try {
            UTXOShard result = null;
            DatabaseKey dbKey = getUTXOShardDbKey(shardKey);

            if (autoCommit) {
                result = utxoShardCache.get(dbKey);
            } else {
                // Check if we have an uncommitted delete.
                if (utxoShardUncommittedDeletedCache.contains(dbKey)) {
                    hit++;
                    return result;
                }
                // Check if we have an uncommitted entry
                result = utxoShardUncommittedCache.get(dbKey);
                if (result == null)
                    result = utxoShardCache.get(dbKey);
                // And lastly above check if we have a committed cached entry
            }
            if (result != null) {
                hit++;
                return result;
            }
            miss++;
            // If we get here have to hit the database.
            byte[] inbytes = batchGet(dbKey.getBytes());
            if (inbytes == null) {
                return null;
            }
            ByteArrayInputStream bis = new ByteArrayInputStream(inbytes);
            UTXOShard shard = new UTXOShard(getParams(), bis);
            return shard;
        } catch (IOException e) {
            throw new BlockStoreException("Error getting UTXO shard key: " + shardKey.getBytes());
        } finally {
            endMethod("getUTXOShard");
        }
    }

    public void putUTXOShard(UTXOShard shard, DatabaseKey dbKey) throws BlockStoreException {
        beginMethod("putUTXOShard");
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try {
                shard.serializeToStream(bos);
            } catch (IOException e) {
                throw new BlockStoreException("Error serializing utxo", e);
            }

            batchPut(dbKey.getBytes(), bos.toByteArray());
            if (autoCommit) {
                utxoShardCache.put(dbKey, shard);
            } else {
                utxoShardUncommittedCache.put(dbKey, shard);
                // leveldb just stores the last key/value added.
                // So if we do an add we must remove any previous deletes.
                utxoShardUncommittedDeletedCache.remove(dbKey);
            }
        } finally {
            endMethod("putUTXOShard");
        }
    }

    public void removeUTXOShard(UTXOShard shard, int deletionHeight) throws BlockStoreException {
        beginMethod("removeUTXOShard");
        try {
            DatabaseKey dbKey = getUTXOShardDbKey(shard.getKey());
            if (autoCommit) {
                utxoShardCache.remove(dbKey);
            } else {
                utxoShardUncommittedDeletedCache.add(dbKey);
                utxoShardUncommittedCache.remove(dbKey);
            }
            batchDelete(dbKey.getBytes());

            // Keep some history of shards
            putVersionedUTXOShard(shard, deletionHeight);
        } finally {
            endMethod("removeUTXOShard");
        }
    }

    public UTXOShard getVersionedUTXOShard(DatabaseKey dbKey) throws BlockStoreException {
        beginMethod("getVersionedUTXOShard");
        try {
            byte[] inbytes = batchGet(dbKey.getBytes());
            if (inbytes == null) {
                return null;
            }
            ByteArrayInputStream bis = new ByteArrayInputStream(inbytes);
            UTXOShard shard = new UTXOShard(getParams(), bis);
            return shard;
        } catch (IOException e) {
            throw new BlockStoreException("Error getting versioned shard dbKey: " + dbKey.getBytes(), e);
        } finally {
            endMethod("getVersionedUTXOShard");
        }
    }

    public void putVersionedUTXOShard(UTXOShard shard, int deletionHeight) throws BlockStoreException {
        beginMethod("addVersionedUTXOShard");
        try {
            DatabaseKey dbKey = getVersionedUTXOShardDbKey(shard.getKey(), deletionHeight);
            if (getVersionedUTXOShard(dbKey) != null) {
                // Don't overwrite an already versioned shard for this block (the shard would be incomplete)
                return;
            }

            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            try {
                shard.serializeToStream(bos);
            } catch (IOException e) {
                throw new BlockStoreException("Error serializing utxo", e);
            }
            batchPut(dbKey.getBytes(), bos.toByteArray());
            // Make it easily findable when cleaning up old shards
            versionedShards.add(new VersionedUTXOShardIndex(deletionHeight, dbKey));
        } finally {
            endMethod("addVersionedUTXOShard");
        }
    }

    public void removeVersionedUTXOShard(DatabaseKey dbKey) throws BlockStoreException {
        beginMethod("removeVersionedUTXOShard");
        try {
            batchDelete(dbKey.getBytes());
        } finally {
            endMethod("removeVersionedUTXOShard");
        }
    }

    /**
     * Return all the shards needed to verify and affected by the asked block hash, wrapper for getMostFittingShard().
     * @param blockHash hash of the block to get verified
     * @return a set containing all the shards affected by block blockHash
     * @throws BlockStoreException
     */
    public Set<UTXOShard> getAllShardsModifiedByBlock(Sha256Hash blockHash) throws BlockStoreException {
        beginMethod("getAllShardsModifiedByBlock");
        try {
            StoredBlock sBlock = get(blockHash);
            if (sBlock == null) {
                // Unknown block
                return null;
            }
            // Need to use the previous block hash to verify this block
            Sha256Hash prevBlockHash = sBlock.getHeader().getPrevBlockHash();

            Set<UTXOShard> shards = new HashSet<UTXOShard>();
            for (UTXOShardKey key : PrefixShardingPolicy.getAllKeysFor(blockHash, this)) {
                UTXOShard shard = getMostFittingShard(key, prevBlockHash);
                if (shard != null) {
                    shards.add(shard);
                }
            }
            return shards;
        } finally {
            endMethod("getAllShardsModifiedByBlock");
        }
    }

    /**
     * Find the shard with the given pair (shard key, creationDate) such that creationDate <= queryDate
     * and no other shard with this key has a higher creationDate.
     * @param shardKey identifier of the shard
     * @param queryDate most recent possible creationDate for the shard
     * @return desired shard or null if not found
     * @throws BlockStoreException
     */
    public UTXOShard getMostFittingShard(UTXOShardKey shardKey, Sha256Hash queryDate) throws BlockStoreException {
        beginMethod("getMostFittingShard");
        try {
            if (shardMaxAge == 0) {
                // We don't store versioned data and it's best to make the weakest assumption on
                // what is stored in cache if their is no versioned data
                return null;
            }

            StoredBlock b = get(queryDate);
            if (b == null) {
                // Asking for a node from a block we haven't received yet
                return null;
            }
            int queryHeight = get(queryDate).getHeight();

            // Most recent shard?
            UTXOShard reply = getUTXOShard(shardKey);
            if (queryHeight >= reply.getCreationBlockHeight()) {
                return reply;
            }

            // See if there is a matching versioned shards
            for (int deletionHeight = queryHeight + 1; deletionHeight <= getVerifiedChainHead().getHeight(); deletionHeight++) {
                DatabaseKey versionedDbKey = getVersionedUTXOShardDbKey(shardKey, deletionHeight);
                reply = getVersionedUTXOShard(versionedDbKey);
                if (reply != null) {
                    if (queryHeight < reply.getCreationBlockHeight()) {
                        // The query concerns a shard that is older than the oldest versioned shard stored
                        return null;
                    }
                    return reply;
                }
            }

            // Query may have an incorrect shard key or may be asking for a too old shard
            return null;
        } finally {
            endMethod("getMostFittingShard");
        }
    }

    @Override
    public UTXO getTransactionOutput(Sha256Hash hash, long index) throws BlockStoreException {
        beginMethod("getTransactionOutput");
        try {
            UTXOShardKey shardKey = PrefixShardingPolicy.getKeyFor(hash);
            UTXOShard shard = getUTXOShard(shardKey);
            if (shard == null || shard.getUtxosCount() == 0) {
                return null;
            }
            TransactionOutPoint outpoint = new TransactionOutPoint(getParams(), index, hash);
            return shard.getUTXO(outpoint);
        } finally {
            endMethod("getTransactionOutput");
        }
    }

    @Override
    public void addUnspentTransactionOutput(UTXO utxo, int blockHeight, Sha256Hash blockHash) throws BlockStoreException {
        beginMethod("addUnspentTransactionOutput");
        try {
            // Bloom filter of stored UTXOs, unrelated to filter for pubkeys, here it's for fast sync
            bloom.add(utxo.getHash());

            // Add the given UTXO to its shard or create a new shard for it if none is found
            UTXOShardKey shardKey = PrefixShardingPolicy.getKeyFor(utxo.getHash());
            UTXOShard shard = getUTXOShard(shardKey);
            if (shard == null) {
                shard = new UTXOShard(shardKey, getVerifiedChainHead().getHeader().getHash(), getVerifiedChainHead().getHeight());
            } else {
                // Remove the current version of the shard
                removeUTXOShard(shard, blockHeight);
            }
            TransactionOutPoint outpoint = new TransactionOutPoint(getParams(), utxo.getIndex(), utxo.getHash());
            shard.putUTXO(outpoint, utxo);
            shard.updateCreationDate(blockHash, blockHeight);
            putUTXOShard(shard, getUTXOShardDbKey(shard.getKey()));

            // Populate the index (address, UTXO)
            if (utxo.getAddress() == null || utxo.getAddress().equals("")) {
                return;
            }
            Address addr;
            try {
                addr = Address.fromBase58(params, utxo.getAddress());
            } catch (AddressFormatException e) {
                return;
            }
            ByteBuffer bb = ByteBuffer.allocate(Address.LENGTH + Sha256Hash.LENGTH + 4 + 1); // 57
            bb.put((byte) KeyType.ADDRESS_HASHINDEX.ordinal());
            bb.put(addr.getHash160());
            bb.put(utxo.getHash().getBytes());
            bb.putInt((int) utxo.getIndex());
            byte[] value = new byte[0];
            batchPut(bb.array(), value);
        } finally {
            endMethod("addUnspentTransactionOutput");
        }
    }

    @Override
    public void removeUnspentTransactionOutput(UTXO utxo, int blockHeight) throws BlockStoreException {
        beginMethod("removeUnspentTransactionOutput");
        try {
            // Find the shard the given UTXO should belong to
            UTXOShardKey shardKey = PrefixShardingPolicy.getKeyFor(utxo.getHash());
            UTXOShard shard = getUTXOShard(shardKey);
            if (shard == null) {
                // Inexistent shard, nothing to remove
                log.error("Trying to remove a non existing UTXO shard, shard key: " + shardKey);
                return;
            }
            TransactionOutPoint outpoint = new TransactionOutPoint(getParams(), utxo.getIndex(), utxo.getHash());
            if (shard.getUTXO(outpoint) == null) {
                // The UTXO is not in the set, nothing to remove
                log.error("Trying to remove a non existing UTXO: " + utxo.getHash() + ":" + utxo.getIndex());
                return;
            }

            // Remove the old shard, add the new shard with the given UTXO removed from it
            removeUTXOShard(shard, blockHeight);
            shard.removeUTXO(outpoint);
            putUTXOShard(shard, getUTXOShardDbKey(shard.getKey()));

            // Remove the UTXO from the index (adress, UTXO)
            ByteBuffer bb = ByteBuffer.allocate(1 + Address.LENGTH + Sha256Hash.LENGTH + 4); // 57
            Address addr;
            byte[] hashBytes = null;
            try {
                String address = utxo.getAddress();
                if (address == null || address.equals("")) {
                    Script sc = utxo.getScript();
                    addr = sc.getToAddress(params);
                    hashBytes = addr.getHash160();
                } else {
                    addr = Address.fromBase58(params, utxo.getAddress());
                    hashBytes = addr.getHash160();
                }
            } catch (AddressFormatException e) {
                return;
            } catch (ScriptException e) {
                return;
            }
            bb.put((byte) KeyType.ADDRESS_HASHINDEX.ordinal());
            bb.put(hashBytes);
            bb.put(utxo.getHash().getBytes());
            bb.putInt((int) utxo.getIndex());
            batchDelete(bb.array());
        } finally {
            endMethod("removeUnspentTransactionOutput");
        }
    }

    @Override
    public boolean hasUnspentOutputs(Sha256Hash hash, int numOutputs) throws BlockStoreException {
        // TODO DTC: numOutputs unused, same in super()
        beginMethod("hasUnspentOutputs");
        try {
            hasCall++;
            if (!bloom.wasAdded(hash)) {
                hasFalse++;
                return false;
            }
            // Get the shard that should contain the UTXOs from hash
            UTXOShardKey shardKey = PrefixShardingPolicy.getKeyFor(hash);
            UTXOShard shard = getUTXOShard(shardKey);
            if (shard == null) {
                hasFalse++;
                return false;
            }
            // Bruteforce search, look at all the UTXOs in the shard
            for (UTXO utxo : shard.getAllUTXOs()) {
                if (hash.equals(utxo.getHash())) {
                    hasTrue++;
                    return true;
                }
            }
            hasFalse++;
            return false;
        } finally {
            endMethod("hasUnspentOutputs");
        }
    }

    // Only kept here to make sure everything needed is implemented
    @Override
    public List<UTXO> getOpenTransactionOutputs(List<Address> addresses) throws UTXOProviderException {
        return super.getOpenTransactionOutputs(addresses);
    }

    @Override
    public void setVerifiedChainHead(StoredBlock chainHead) throws BlockStoreException {
        // Ignore when opening database and setting the genesis block as chainhead before the constructor is finished
        if (chainHead.getHeight() == 0) {
            super.setVerifiedChainHead(chainHead);
            return;
        }

        beginMethod("setVerifiedChainHead");
        try {
            int heightLimit = chainHead.getHeight() - shardMaxAge;

            // Remove shards that passed the age limit and update the stored list of versioned shards
            while (!versionedShards.isEmpty()) {
                VersionedUTXOShardIndex shard = versionedShards.getFirst();
                if (shard.getDeletionHeight() > heightLimit) {
                    break;
                }
                removeVersionedUTXOShard(shard.getDbKey());
                versionedShards.remove(shard);
            }

            // Update the store <shardKey, version>
            storeShardsHistory();

            super.setVerifiedChainHead(chainHead);
        } catch (DBException e) {
            throw new BlockStoreException(e);
        } finally {
            endMethod("setVerifiedChainHead");
        }
    }

    /**
     * Debug method to display stats on runtime of each method and cache hit rates etc..
     * */
    @Override
    public void dumpStats() {
        long wallTimeNanos = totalStopwatch.elapsed(TimeUnit.NANOSECONDS);
        long dbtime = 0;
        for (String name : methodCalls.keySet()) {
            long calls = methodCalls.get(name);
            long time = methodTotalTime.get(name);
            dbtime += time;
            long average = time / calls;
            double proportion = (time + 0.0) / (wallTimeNanos + 0.0);
            log.info(name + " c:" + calls + " r:" + time + " a:" + average + " p:" + String.format("%.2f", proportion));
        }
        double dbproportion = (dbtime + 0.0) / (wallTimeNanos + 0.0);
        double hitrate = (hit + 0.0) / (hit + miss + 0.0);
        log.info("Cache size:" + utxoShardCache.size() + " hit:" + hit + " miss:" + miss + " rate:"
                + String.format("%.2f", hitrate));
        bloom.printStat();
        log.info("hasTxOut call:" + hasCall + " True:" + hasTrue + " False:" + hasFalse);
        log.info("Wall:" + totalStopwatch + " percent:" + String.format("%.2f", dbproportion));
        String stats = db.getProperty("leveldb.stats");
        System.out.println(stats);
    }

    /**
     * Debug method to display the total UTXO set size and its hash when serialized.
     * Used to compare the results between a LevelDBShardedBlockStore and a LevelDBFullPrunedBlockStore.
     */
    @Override
    public void dumpUTXOSetStats(){
        List<byte[]> allUtxos = new ArrayList<byte[]>();

        // Scan the database to add all the UTXOs to the array
        // Probably could be faster by using an iterator like in super.dumpUTXOSetStats()
        try {
            List<UTXOShardKey> shardKeys = PrefixShardingPolicy.generateAllKeys();
            for (UTXOShardKey shardKey : shardKeys) {
                UTXOShard shard = getUTXOShard(shardKey);
                if (shard == null) continue;
                for (UTXO utxo : shard.getAllUTXOs()) {
                    ByteArrayOutputStream bos = new ByteArrayOutputStream();
                    utxo.serializeToStream(bos);
                    allUtxos.add(bos.toByteArray());
                }
            }
        } catch (BlockStoreException e) {
            log.error("Error getting a shard while dumping UTXO set stats: ", e);
            return;
        } catch (IOException e) {
            log.error("Error serializing a shard while dumping UTXO set stats: ", e);
            return;
        }

        // Sort all the serialized utxos
        Collections.sort(allUtxos, new ByteArrayComparator());

        // Find the length of the serialized UTXO set
        int utxoSetLength = 0;
        for (byte[] utxo : allUtxos) {
            utxoSetLength += utxo.length;
        }

        // Serialize the entire UTXO set into one byte buffer
        System.out.println("WARNING: about to serialize the UTXO set, this can take a lot of RAM, or swap... :)");
        byte[] utxoSet = new byte[utxoSetLength];
        int position = 0;
        for (byte[] utxo : allUtxos) {
            System.arraycopy(utxo, 0, utxoSet, position, utxo.length);
            position += utxo.length;
        }
        Sha256Hash utxoSetHash = Sha256Hash.twiceOf(utxoSet);
        System.out.println("UTXO set hash: " + utxoSetHash + "\titems: "
                + allUtxos.size() + "\tsize: " + String.format("%.3f", utxoSetLength / 1024.0) + " KiB");
    }

    /**
     * Debug method to display the size and the hash of each UTXO shard, one line per shard
     */
    public void dumpUTXOShardsStats(){
        try {
            int i = -1;
            List<UTXOShardKey> shardKeys = PrefixShardingPolicy.generateAllKeys();
            for (UTXOShardKey shardKey : shardKeys) {
                i++;
                UTXOShard shard = getUTXOShard(shardKey);
                if (shard == null) continue;
                System.out.println(i + "\t" + shard.toString());
            }
        } catch (BlockStoreException e) {
            log.error("Error getting a shard while dumping UTXO shard stats: ", e);
        }
    }

    /**
     * Debug method to display the size and the hash of each versioned UTXO shard, one line per shard
     */
    public void dumpVersionedUTXOShardsStats() {
        try {
            int i = -1;
            for (VersionedUTXOShardIndex versionedShard : versionedShards) {
                i++;
                System.out.println(i + "\t" + getVersionedUTXOShard(versionedShard.getDbKey())
                + "\tdeletion height: " + versionedShard.getDeletionHeight());
            }
        } catch (BlockStoreException e) {
            log.error("Error getting a shard while dumping UTXO shard stats: ", e);
        }
    }
}
