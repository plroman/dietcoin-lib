package dietcoin;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;

import javax.annotation.Nullable;

import org.bitcoinj.core.AbstractBlockChain;
import org.bitcoinj.core.Block;
import org.bitcoinj.core.Coin;
import org.bitcoinj.core.Context;
import org.bitcoinj.core.FilteredBlock;
import org.bitcoinj.core.NetworkParameters;
import org.bitcoinj.core.Peer;
import org.bitcoinj.core.PrunedException;
import org.bitcoinj.core.Sha256Hash;
import org.bitcoinj.core.StoredBlock;
import org.bitcoinj.core.Transaction;
import org.bitcoinj.core.TransactionInput;
import org.bitcoinj.core.TransactionOutPoint;
import org.bitcoinj.core.TransactionOutput;
import org.bitcoinj.core.TransactionOutputChanges;
import org.bitcoinj.core.UTXO;
import org.bitcoinj.core.VerificationException;
import org.bitcoinj.script.Script;
import org.bitcoinj.script.Script.VerifyFlag;
import org.bitcoinj.store.BlockStore;
import org.bitcoinj.store.BlockStoreException;
import org.bitcoinj.utils.ContextPropagatingThreadFactory;
import org.bitcoinj.wallet.Wallet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class DietBlockChain extends AbstractBlockChain {
    private static final Logger log = LoggerFactory.getLogger(DietBlockChain.class);

    ExecutorService scriptVerificationExecutor = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors(), new ContextPropagatingThreadFactory("Script verification"));

    // Hashmap of StoredBlock
    protected final BlockStore blockStore;

    /*
     * Specific to Dietcoin
     */
    private Set<Sha256Hash> blocksToDownload;
    private int lengthBlocksToFullyVerify;
    // NOTE: Can be replaced by a Set<Peer>, updated by subscribing this class to
    // PeerGroup.addConnectedEventListener() PeerGroup.addDisconnectedEventListener()
    private Peer downloaderPeer;

    /*
     * Constructors
     */

    // A Context contains a NetworkParameters, bitcoinj is transitioning into Context
    // Constructor with a list of wallets
    public DietBlockChain(Context context, List<? extends Wallet> wallets, BlockStore blockStore) throws BlockStoreException {
        super(context, wallets, blockStore);
        this.blockStore = blockStore;
        this.blocksToDownload = new HashSet<Sha256Hash>();
        this.lengthBlocksToFullyVerify = context.getLengthBlocksToFullyVerify();
    }

    public DietBlockChain(NetworkParameters params, List<? extends Wallet> wallets, BlockStore blockStore) throws BlockStoreException {
        this(Context.getOrCreate(params), wallets, blockStore);
    }

    // Constructor with one wallet
    public DietBlockChain(Context context, Wallet wallet, BlockStore blockStore) throws BlockStoreException {
        this(context, new ArrayList<Wallet>(), blockStore);
        addWallet(wallet);
    }

    public DietBlockChain(NetworkParameters params, Wallet wallet, BlockStore blockStore) throws BlockStoreException {
        this(Context.getOrCreate(params), wallet, blockStore);
    }

    // Constructor with no wallet, can't receive nor send money
    public DietBlockChain(Context context, BlockStore blockStore) throws BlockStoreException {
        this(context, new ArrayList<Wallet>(), blockStore);
    }

    public DietBlockChain(NetworkParameters params, BlockStore blockStore) throws BlockStoreException {
        this(params, new ArrayList<Wallet>(), blockStore);
    }

    /*
     * Implementation of interfaces
     */

    @Override
    protected StoredBlock addToBlockStore(StoredBlock storedPrev, Block blockHeader, boolean inMainChain)
            throws BlockStoreException, VerificationException {
        StoredBlock newBlock = storedPrev.build(blockHeader);
        blockStore.put(newBlock);
        if (inMainChain) {
            storedPrev.setNextBlockHash(blockHeader.getHash());
            blockStore.put(storedPrev);
        }
        return newBlock;
    }

    @Override
    protected StoredBlock addToBlockStore(StoredBlock storedPrev, Block blockHeader,
            TransactionOutputChanges txOutputChanges, boolean inMainChain) throws BlockStoreException, VerificationException {
        // TODO: handle txoutputchanges in stored shards?
        StoredBlock newBlock = storedPrev.build(blockHeader);
        blockStore.put(newBlock);
        if (inMainChain) {
            storedPrev.setNextBlockHash(blockHeader.getHash());
            blockStore.put(storedPrev);
        }
        return newBlock;
    }

    // Mostly copied from BlockChain
    // Add block matching the bloom filter to a list of blocks to download
    @Override
    public boolean add(FilteredBlock block) throws VerificationException, PrunedException {
        boolean success = super.add(block);
        if (success) {
            trackFilteredTransactions(block.getTransactionCount());
            blocksToDownload.add(block.getHash());
        }
        return success;
    }

    @Override
    protected void rollbackBlockStore(int height) throws BlockStoreException {
        lock.lock();
        try {
            int currentHeight = getBestChainHeight();
            checkArgument(height >= 0 && height <= currentHeight, "Bad height: %s", height);
            if (height == currentHeight)
                return; // nothing to do

            // Look for the block we want to be the new chain head
            StoredBlock newChainHead = blockStore.getChainHead();
            while (newChainHead.getHeight() > height) {
                newChainHead = newChainHead.getPrev(blockStore);
                if (newChainHead == null)
                    throw new BlockStoreException("Unreachable height");
            }

            // Modify store directly
            blockStore.put(newChainHead);
            this.setChainHead(newChainHead);
        } finally {
            lock.unlock();
        }
    }

    // Copied from BlockChain
    @Override
    protected boolean shouldVerifyTransactions() {
        // Verify only some blocks, not all
        return false;
    }

    @Override
    protected void doSetChainHead(StoredBlock chainHead) throws BlockStoreException {
        blockStore.setChainHead(chainHead);
    }

    @Override
    protected void notSettingChainHead() throws BlockStoreException {
    }

    @Override
    protected StoredBlock getStoredBlockInCurrentScope(Sha256Hash hash) throws BlockStoreException {
        return blockStore.get(hash);
    }

    @Override
    protected void disconnectTransactions(StoredBlock block) throws PrunedException, BlockStoreException {
        throw new UnsupportedOperationException();
    }

    @Override
    protected TransactionOutputChanges connectTransactions(int height, Block block)
            throws VerificationException, BlockStoreException {
        throw new UnsupportedOperationException();
    }

    @Override
    protected TransactionOutputChanges connectTransactions(StoredBlock newBlock)
            throws VerificationException, BlockStoreException, PrunedException {
        throw new UnsupportedOperationException();
    }

    // Parse the list of blocks to download and ask a peer to download the most recent ones
    public void onChainDownloadComplete(Peer peer) {
        // TODO: synchronized?
        // Use this peer to download shards later
        this.downloaderPeer = peer;
        List<Future<Block>> downloadedBlocks = new LinkedList<Future<Block>>();
        StoredBlock sBlock = chainHead;

        while (!blocksToDownload.isEmpty() && sBlock.getHeight() > chainHead.getHeight() - lengthBlocksToFullyVerify) {
            Sha256Hash hash = sBlock.getHeader().getHash();
            if (blocksToDownload.contains(hash)) {
                downloadedBlocks.add(peer.getBlock(hash));
                blocksToDownload.remove(hash);
            }
            try {
                sBlock = sBlock.getPrev(blockStore);
            } catch (BlockStoreException e) {
                throw new RuntimeException(e);
            }
        }

        verifyBlocks(downloadedBlocks);
    }

    private void verifyBlocks(List<Future<Block>> blocks) {
        for (Future<Block> future : blocks) {
            try {
                Block block = future.get();
                // Verify proof of work and block timestamp
                block.verifyHeader();
                // Verify the tx merkle root and whether the transactions are well-formed
                block.verifyTransactions(blockStore.get(block.getHash()).getHeight(), EnumSet.noneOf(Block.VerifyFlag.class));
                // Take the utxo Merkle Root from the coinbase
                block.extractUtxoMerkleRoot();
                // Fully verify transactions (existence of transactions in the UTXO downloaded from others)
                verifyTransactions(block);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            } catch (VerificationException e) {
                throw new RuntimeException(e);
            } catch (BlockStoreException e) {
                throw new RuntimeException(e);
            }
        }
    }

    // Code mostly taken from FullPrunedBlockchain.connectTransactions()
    private void verifyTransactions(Block block) {
        checkState(lock.isHeldByCurrentThread());
        StoredBlock sBlock = null;

        try {
            sBlock = blockStore.get(block.getHash());
            if (sBlock.isFullyVerified()) {
                return; // Piece o' cake
            }
            int height = sBlock.getHeight();

            if (block.getTransactions() == null) {
                throw new RuntimeException("verifyTransactions called with Block that didn't have transactions!");
            }

            // Find the needed shards and start downloading them, send a batch with all the requests at once
            Set<UTXOShard> utxoShardsToDownload = new HashSet<UTXOShard>();
            for (Transaction tx : block.getTransactions()) {
                for (TransactionInput input: tx.getInputs()) {
                    UTXOShard shard = new UTXOShard(UTXOShard.getKeyFor(input.getOutpoint()), block.getHash());
                    utxoShardsToDownload.add(shard); // add() implies a contains(), avoid getting the same shard twice
                }
            }

            // Wait for shard downloads to complete and verify the utxoMerkleRoot in the message
            Map<BigInteger, UTXOShard> utxoShards = new HashMap<BigInteger, UTXOShard>();
            try {
                UTXOShardsMessage msg = downloaderPeer.getUTXOShards(utxoShardsToDownload).get();
                msg.verifyMerkleRoot(block.getUtxoMerkleRoot());
                for (UTXOShard shard: msg.getShards()) {
                    utxoShards.put(shard.getKey(), shard);
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }

            // All shards have been downloaded, full verification of transactions can happen
            if (scriptVerificationExecutor.isShutdown()) {
                scriptVerificationExecutor = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
            }
            List<Future<VerificationException>> listScriptVerificationResults = new ArrayList<Future<VerificationException>>(block.getTransactions().size());

            // Look for douple txID existence (output of tx already in a shard)
            // TODO: we can't fully check for BIP30 violators, what if all the outputs from a tx have been spent
            // but a new tx with the same hash is created after, we're vulnerable to it for the moment
            long sigOps = 0;
            if (!params.isCheckpoint(height)) {
                // BIP30 violator blocks are ones that contain a duplicated transaction. They are all in the
                // checkpoints list and we therefore only check non-checkpoints for duplicated transactions here. See the
                // BIP30 document for more details on this: https://github.com/bitcoin/bips/blob/master/bip-0030.mediawiki
                for (final Transaction tx : block.getTransactions()) {
                    final Set<VerifyFlag> verifyFlags = params.getTransactionVerificationFlags(block, tx, getVersionTally(), height);
                    BigInteger key = UTXOShard.getKeyFor(tx);
                    // If we already have unspent outputs for this hash, we saw the tx already. Either the block is
                    // being added twice (bug) or the block is a BIP30 violator.
                    for (final TransactionOutput output: tx.getOutputs()) {
                        if (utxoShards.get(key).getUtxos().containsKey(output)) {
                            throw new VerificationException("Block failed BIP30 test!");
                        }
                        if (verifyFlags.contains(VerifyFlag.P2SH)) {// We already check non-BIP16 sigops in Block.verifyTransactions(true)
                            sigOps += tx.getSigOpCount();
                        }
                    }
                }
            }

            LinkedList<UTXO> utxosSpent = new LinkedList<UTXO>();
            LinkedList<UTXO> utxosCreated = new LinkedList<UTXO>();
            Coin totalFees = Coin.ZERO;
            Coin coinbaseValue = null;

            // Parse every transaction sequentially as they can depend on one another within the same block
            for (final Transaction tx : block.getTransactions()) {
                final List<Script> prevOutScripts = new LinkedList<Script>();
                final Set<VerifyFlag> verifyFlags = params.getTransactionVerificationFlags(block, tx, getVersionTally(), height);
                final boolean isCoinBase = tx.isCoinBase();
                Coin valueIn = Coin.ZERO;
                Coin valueOut = Coin.ZERO;

                // Don't need to verify that the coinbase is a UTXO...
                if (!isCoinBase) {
                    // For each input, check it exists in a shard and remove it
                    for (TransactionInput input : tx.getInputs()) {
                        TransactionOutPoint outpoint = input.getOutpoint();
                        UTXOShard utxoShard = utxoShards.get(UTXOShard.getKeyFor(outpoint));
                        UTXO prevOut = utxoShard.getUtxos().get(outpoint);

                        // If input not in shard (input never existed or already spent)
                        if (prevOut == null) {
                            throw new VerificationException("Attempted to spend a non-existent or already spent output!");
                        }
                        // Coinbases can only be spent after a certain time (100 blocks in Bitcoin)
                        if (prevOut.isCoinbase() && (height - prevOut.getHeight() < params.getSpendableCoinbaseDepth())) {
                            throw new VerificationException("Tried to spend coinbase at depth " + (height - prevOut.getHeight()));
                        }
                        // TODO: Check we're not spending the genesis transaction here. Bitcoin Core won't allow it.
                        valueIn = valueIn.add(prevOut.getValue());
                        if (verifyFlags.contains(VerifyFlag.P2SH)) {
                            if (prevOut.getScript().isPayToScriptHash())
                                sigOps += Script.getP2SHSigOpCount(input.getScriptBytes());
                            if (sigOps > Block.MAX_BLOCK_SIGOPS)
                                throw new VerificationException("Too many P2SH SigOps in block");
                        }

                        prevOutScripts.add(prevOut.getScript());
                        utxosSpent.add(prevOut);
                        // Update shard by removing the spent UTXO
                        utxoShard.getUtxos().remove(outpoint);
                    }
                }

                // For each output, add it to its respective shard so it can be consumed in future
                for (TransactionOutput output : tx.getOutputs()) {
                    valueOut = valueOut.add(output.getValue());
                    Script script = getScript(output.getScriptBytes());
                    UTXO newUtxo = new UTXO(tx.getHash(),
                            output.getIndex(),
                            output.getValue(),
                            height,
                            isCoinBase,
                            script,
                            getScriptAddress(script));
                    utxosCreated.add(newUtxo);

                    TransactionOutPoint outpoint = new TransactionOutPoint(params, output);
                    UTXOShard utxoShard = utxoShards.get(UTXOShard.getKeyFor(tx));
                    utxoShard.getUtxos().put(outpoint, newUtxo);
                }

                // Double check the values, transactions with zero output value are OK
                if (valueOut.signum() < 0 || valueOut.compareTo(params.getMaxMoney()) > 0) {
                    throw new VerificationException("Transaction output value out of range");
                }
                if (isCoinBase) {
                    coinbaseValue = valueOut;
                } else {
                    if (valueIn.compareTo(valueOut) < 0 || valueIn.compareTo(params.getMaxMoney()) > 0)
                        throw new VerificationException("Transaction input value out of range");
                    totalFees = totalFees.add(valueIn.subtract(valueOut));
                }

                // Start verifying the tx scripts
                if (!isCoinBase) {
                    // Because correctlySpends modifies transactions, this must come after we are done with tx
                    FutureTask<VerificationException> future = new FutureTask<VerificationException>(new Verifier(tx, prevOutScripts, verifyFlags));
                    scriptVerificationExecutor.execute(future);
                    listScriptVerificationResults.add(future);
                }
            }

            if (totalFees.compareTo(params.getMaxMoney()) > 0 || block.getBlockInflation(height).add(totalFees).compareTo(coinbaseValue) < 0) {
                throw new VerificationException("Transaction fees out of range");
            }

            // Wait for script verification to finish
            for (Future<VerificationException> future : listScriptVerificationResults) {
                VerificationException e;
                try {
                    e = future.get();
                } catch (InterruptedException thrownE) {
                    throw new RuntimeException(thrownE); // Shouldn't happen
                } catch (ExecutionException thrownE) {
                    log.error("Script.correctlySpends threw a non-normal exception: " + thrownE.getCause());
                    throw new VerificationException("Bug in Script.correctlySpends, likely script malformed in some new and interesting way.", thrownE);
                }
                if (e != null)
                    throw e;
            }
        } catch (VerificationException e) {
            scriptVerificationExecutor.shutdownNow();
            throw new RuntimeException(e);
        } catch (BlockStoreException e) {
            scriptVerificationExecutor.shutdownNow();
            throw new RuntimeException(e);
        }

        // Let's not do that again
        if (sBlock != null) {
            sBlock.setFullyVerified(true);
        }
    }


    /**
     * Get the {@link Script} from the script bytes or return Script of empty byte array.
     */
    private Script getScript(byte[] scriptBytes) {
        try {
            return new Script(scriptBytes);
        } catch (Exception e) {
            return new Script(new byte[0]);
        }
    }

    /**
     * Get the address from the {@link Script} if it exists otherwise return empty string "".
     *
     * @param script The script.
     * @return The address.
     */
    private String getScriptAddress(@Nullable Script script) {
        String address = "";
        try {
            if (script != null) {
                address = script.getToAddress(params, true).toString();
            }
        } catch (Exception e) {
        }
        return address;
    }

    private static class Verifier implements Callable<VerificationException> {
        final Transaction tx;
        final List<Script> prevOutScripts;
        final Set<VerifyFlag> verifyFlags;

        public Verifier(final Transaction tx, final List<Script> prevOutScripts, final Set<VerifyFlag> verifyFlags) {
            this.tx = tx;
            this.prevOutScripts = prevOutScripts;
            this.verifyFlags = verifyFlags;
        }

        @Nullable
        @Override
        public VerificationException call() throws Exception {
            try {
                ListIterator<Script> prevOutIt = prevOutScripts.listIterator();
                for (int index = 0; index < tx.getInputs().size(); index++) {
                    tx.getInputs().get(index).getScriptSig().correctlySpends(tx, index, prevOutIt.next(), verifyFlags);
                }
            } catch (VerificationException e) {
                return e;
            }
            return null;
        }
    }
}
