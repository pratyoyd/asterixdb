package org.apache.asterix.runtime.operators.plaque;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import org.apache.asterix.common.messaging.api.INCMessageBroker;
import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.message.PlaqueDistinctUpdateMessage;
import org.apache.asterix.runtime.message.PlaqueHelperUpdateMessage;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdCCState.ByteArrayWrapper;
import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.api.comm.IFrameTupleAccessor;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.data.std.primitive.LongPointable;
import org.apache.hyracks.dataflow.std.join.IHashJoinHelper;
import org.apache.hyracks.dataflow.std.join.IHashJoinHelperFactory;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

/**
 * PLAQUE helper structure for a hash join R (build) with S (probe) under SELECT DISTINCT R.a or MAX / MIN (R.a).
 * An R row is dead when it can no longer change the answer: R.a does not beat the best value so far (MAX / MIN) or
 * is already in the answer (DISTINCT). A join key is dead when every R row with it is dead. The helper keeps the set
 * of dead keys of its node, which the scan of S uses to drop rows (the set is a {@link PlaqueDistinctState}, read by
 * the DISTINCT tuple filter and scan tests).
 * <p>
 * Steps, each including the ones before: {@code j} a Bloom filter of R's keys, so that S rows without partner are
 * dropped; {@code b} dead R rows are left out of the join result and, once every R row is dead, the set drops
 * everything; {@code c1} the key of every joined S row goes into the set, and a walk over the in-memory R rows adds
 * the keys that died without being seen; {@code c2} as c1, with a list built while R is read in place of the walk.
 * <p>
 * The best value and the DISTINCT seen-set are learned by the operators above the join; the helper only reads them.
 */
public class PlaqueJoinHelperFactory implements IHashJoinHelperFactory {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = Logger.getLogger(PlaqueJoinHelperFactory.class.getName());

    public static final int MAX = 0;
    public static final int MIN = 1;
    public static final int DISTINCT = 2;

    /** Default of the list limit: more entries than the limit in one copy and the list of step c2 is dropped. */
    static final int LIST_MAX = 4_000_000;
    /** What one list entry costs on the heap besides its bytes; an estimate, for the statistics line only. */
    static final int LIST_ENTRY_OVERHEAD = 64;
    /** The largest Bloom filter of one copy, in 64-bit words (128 MB). */
    static final int BLOOM_WORDS_MAX = 1 << 24;
    static final int BLOOM_BITS_PER_KEY_MAX = 64;
    /** The build keys of a copy are handed on as a bitmap only if it takes at most this many bytes. */
    static final long KEY_BYTES_BASE = 1 << 16;
    static final long KEY_BYTES_PER_KEY_MAX = 8;
    /** More distinct values of R.a than this in one copy and a DISTINCT join is never declared over. */
    static final int STOP_VALUES_MAX = 100_000;

    private static final ScheduledExecutorService TICKER = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "plaque-join-helper");
        t.setDaemon(true);
        return t;
    });

    /** What the query asked for; everything is serializable configuration. */
    public static final class Config implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        public String step = "c1";
        public int kind;
        /** handle of the best value (MAX / MIN) or of the seen-set (DISTINCT); null when PLAQUE itself is off */
        public String answerHandle;
        public String answerSetKind;
        public int answerIdx = -1;
        public int buildKeyIdx;
        public int probeKeyIdx;
        public String deadHandle;
        public String deadSetKind;
        public boolean leftOuter;
        public int walkEvery;
        public long maxKeys;
        /** step c2: the largest number of list entries of one copy; with more the list is dropped */
        public int maxList = LIST_MAX;
        /** Bloom filter bits per build key; 0 for no Bloom filter */
        public int bloomBits;
        public boolean propagation;
        public int propagationInterval;
        /**
         * One of several MIN / MAX of one aggregate (multi-MIN): the join drops no build row itself (a row dead for
         * this MIN may still improve another), and keys die only as {@link #joinDeath} allows; the combined check on
         * the probe side reads the dead set.
         */
        public boolean multi;
        /** multi: whether a joined probe key dies (the join's output reaches the aggregate row by row, one key) */
        public boolean joinDeath = true;
        /**
         * multi: further MIN / MAX of the same aggregate whose column comes from this build side too (JOB: title and
         * production_year of title). A build row is dead only when it is dead for every one of them, so a key is
         * dead only when it is dead for all of them; null when there are none.
         */
        public int[] moreAnswerIdx;
        public String[] moreAnswerHandles;
        public boolean[] moreIsMax;

        @Override
        public String toString() {
            return step + ", " + (kind == MAX ? "MAX" : kind == MIN ? "MIN" : "DISTINCT") + ", " + deadHandle
                    + (multi ? ", multi, joinDeath=" + joinDeath : "");
        }
    }

    /** Sends a report to the other nodes; null in unit tests. */
    interface Sender {
        void send(int what, boolean gated, long[] bits);

        void sendKeys(PlaqueDistinctState.Delta delta);

        /** The build keys of this copy; null if they are not all BIGINT. */
        void sendBuildKeys(boolean gated, Roaring64NavigableMap keys);
    }

    private final Config config;

    public PlaqueJoinHelperFactory(Config config) {
        this.config = config;
    }

    @Override
    public IHashJoinHelper create(IHyracksTaskContext ctx, int partition, int nPartitions) throws HyracksDataException {
        JobId jobId = ctx.getJobletContext().getJobId();
        String nodeId = ctx.getJobletContext().getServiceContext().getNodeId();
        PlaqueThresholdRegistry reg = PlaqueThresholdRegistry.INSTANCE;
        PlaqueDistinctState dead = reg.getOrCreateDistinctState(jobId, config.deadHandle, nodeId, config.deadSetKind);
        dead.setDeadKeys();
        PlaqueThresholdState best = config.answerHandle == null || config.kind == DISTINCT ? null
                : reg.getOrCreate(jobId, config.answerHandle, config.kind == MAX);
        PlaqueDistinctState seen = config.answerHandle == null || config.kind != DISTINCT ? null
                : reg.getOrCreateDistinctState(jobId, config.answerHandle, nodeId, config.answerSetKind);
        Sender sender = null;
        try {
            INCMessageBroker broker = !config.propagation ? null
                    : (INCMessageBroker) ((INCServiceContext) ctx.getJobletContext().getServiceContext())
                            .getMessageBroker();
            sender = broker == null ? null : new Sender() {
                @Override
                public void send(int what, boolean gated, long[] bits) {
                    try {
                        broker.sendMessageToPrimaryCC(new PlaqueHelperUpdateMessage(jobId, config.deadHandle,
                                config.deadSetKind, nodeId, what, partition, nPartitions, gated, bits));
                    } catch (Exception e) {
                        // a lost report costs filtering, not correctness
                    }
                }

                @Override
                public void sendBuildKeys(boolean gated, Roaring64NavigableMap keys) {
                    try {
                        broker.sendMessageToPrimaryCC(
                                new PlaqueHelperUpdateMessage(jobId, config.deadHandle, config.deadSetKind, nodeId,
                                        PlaqueHelperUpdateMessage.KEYS, partition, nPartitions, gated, null, keys));
                    } catch (Exception e) {
                        // as above
                    }
                }

                @Override
                public void sendKeys(PlaqueDistinctState.Delta delta) {
                    try {
                        broker.sendMessageToPrimaryCC(
                                new PlaqueDistinctUpdateMessage(jobId, config.deadHandle, nodeId, delta));
                    } catch (Exception e) {
                        // as above
                    }
                }
            };
        } catch (ClassCastException e) {
            // Test environment without AsterixDB messaging
        }
        Helper helper = new Helper(config, best, seen, dead, sender, partition, nPartitions,
                "job=" + jobId + ", handle=" + config.deadHandle + ", task=" + ctx.getTaskAttemptId());
        if (config.moreAnswerHandles != null && best != null) {
            PlaqueThresholdState[] more = new PlaqueThresholdState[config.moreAnswerHandles.length];
            for (int i = 0; i < more.length; i++) {
                more[i] = reg.getOrCreate(jobId, config.moreAnswerHandles[i], config.moreIsMax[i]);
            }
            helper.setMore(more);
        }
        dead.observers.incrementAndGet();
        // a PLAQUE tuple filter that closes as the last one of its job drops the job's state on this process (the
        // filter on R's scan closes when R has been read); the helper counts as one so that the best value and the
        // sets it holds stay the ones the operators opened later will get
        reg.openFilter(jobId);
        helper.onClose = () -> {
            reg.releaseDistinctState(jobId, config.deadHandle, nodeId, dead);
            reg.releaseFilter(jobId);
        };
        // the best value can reach R's largest value, and the list can advance, while this copy gets no S rows
        helper.ticker = TICKER.scheduleWithFixedDelay(helper::tickQuietly, 50, 50, TimeUnit.MILLISECONDS);
        // the join closes the helper when probing ends; a query that fails or is cancelled before that never gets
        // there, so the job's end on this node closes it as well
        ctx.getJobletContext().registerDeallocatable(helper::close);
        return helper;
    }

    @Override
    public String toString() {
        return "plaque-join-helper [" + config + "]";
    }

    static final class Helper implements IHashJoinHelper {
        private final Config c;
        private final PlaqueThresholdState best;
        private final PlaqueDistinctState seen;
        private final PlaqueDistinctState dead;
        private final Sender sender;
        private final int partition;
        private final int nParts;
        private final String name;
        /** learns which build rows are dead (step b and later) */
        private final boolean learnsDead;
        /** leaves dead build rows out of the join result (not in a multi-MIN helper) */
        private final boolean checksDead;
        private final boolean sendsKeys;
        private final boolean gated;
        private final IBinaryComparator cmp =
                new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();
        // the ticker thread compares too; a comparator is not shared between threads
        private final IBinaryComparator tickCmp =
                new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();
        Runnable onClose;
        ScheduledFuture<?> ticker;

        // while R is read
        private long[] keyHashes; // the Bloom filter is sized from their number once R has been read
        private int nKeyHashes;
        private long bloomBytes;
        private long bloomBitsSet;
        private boolean bloomOff;
        private Roaring64NavigableMap buildKeys; // steps c1, c2: the copy's keys, null once one is not a BIGINT
        private long buildKeyBytes;
        private byte keyTag;
        private boolean typeGuard;
        private byte[] bestOfCopy; // MAX / MIN: the copy's best R.a
        // multi: the further MIN / MAX of this build side (Config.moreAnswerIdx), null when there are none
        private PlaqueThresholdState[] more;
        private byte[][] moreBestOfCopy;
        private HashMap<ByteArrayWrapper, byte[][]> moreBestOfKey;
        /** per further column, the list's key ids (positions in listKeys) from the worst best value to the best */
        private int[][] moreOrder;
        private byte[][][] moreBestOfId;
        private int[] morePos;
        /** per key id, how many columns call it dead so far; the key dies when all do */
        private int[] deadColumns;
        private HashSet<ByteArrayWrapper> valuesOfCopy; // DISTINCT: the copy's values of R.a
        private boolean stopOff;
        private boolean built;
        private boolean buildOnDisk;

        // step c2: the list. MAX / MIN: per key its best R.a. DISTINCT: per value its keys, per key its unseen values.
        private boolean listOn;
        private boolean listDropped;
        private HashMap<ByteArrayWrapper, byte[]> bestOfKey;
        private byte[][] listKeys;
        private byte[][] listBest;
        private int listPos;
        private HashMap<ByteArrayWrapper, Integer> keyIds;
        private HashMap<ByteArrayWrapper, ArrayList<Integer>> keysOfValue;
        private ArrayList<byte[]> keyOfId;
        private int[] unseenOfKey;
        private ArrayList<ByteArrayWrapper> pendingValues;
        private long listEntries;
        private long listBytes;
        private int listMax = LIST_MAX;
        private long listVersion = Long.MIN_VALUE;
        private int listCursor;

        // DISTINCT stop: values of the copy not yet in the answer
        private ArrayList<ByteArrayWrapper> stopPending;
        private boolean done;

        // while S is joined
        private long sinceWalk;
        private long sinceSend;
        private long walkVersion = Long.MIN_VALUE;
        private long versionAtWalk;
        private boolean unmatchedSent;
        private byte[] slotBuf = new byte[256];
        private int[] slotOff = new int[8];
        private int[] slotLen = new int[8];
        private boolean[] slotLive = new boolean[8];
        private int slotKeys;
        private boolean closed;

        // statistics
        private long buildRows;
        private long joinedRows;
        private long deadOnlyRows;
        private long deadSkipped;
        private boolean anyLiveForRow;
        private boolean anyMatchForRow;
        private long keysAdded;
        private long walks;
        private long walkRows;
        private long walkKeys;
        private long listKeysFound;
        private long doneAt = -1;

        Helper(Config c, PlaqueThresholdState best, PlaqueDistinctState seen, PlaqueDistinctState dead, Sender sender,
                int partition, int nParts, String name) {
            this.c = c;
            this.best = best;
            this.seen = seen;
            this.dead = dead;
            if (c.multi && dead != null) {
                dead.keepBuildKeys(); // the combined check drops rows whose key the build side does not have
            }
            this.sender = sender;
            this.partition = partition;
            this.nParts = nParts;
            this.name = name;
            boolean learns = best != null || seen != null;
            this.learnsDead = learns && !"j".equals(c.step);
            this.checksDead = learnsDead && !c.multi;
            this.sendsKeys = learns && ("c1".equals(c.step) || "c2".equals(c.step));
            this.gated = c.leftOuter && c.kind == DISTINCT;
            this.listOn = sendsKeys && "c2".equals(c.step);
            if (sendsKeys) {
                buildKeys = PlaqueDistinctState.newKeys();
            }
            if (c.bloomBits > 0) {
                keyHashes = new long[1024];
            }
            if (c.maxKeys > 0) {
                dead.setKeyLimit(c.maxKeys);
            }
            listMax = c.maxList;
            if (sender != null) {
                dead.trackNew();
            }
            if (learnsDead && c.kind == DISTINCT) {
                valuesOfCopy = new HashSet<>();
            }
            if (listOn) {
                if (c.kind == DISTINCT) {
                    keyIds = new HashMap<>();
                    keysOfValue = new HashMap<>();
                    keyOfId = new ArrayList<>();
                } else {
                    bestOfKey = new HashMap<>();
                }
            }
        }

        private static boolean isUnknown(byte[] b, int start, int len) {
            return len <= 0 || b[start] == ATypeTag.SERIALIZED_NULL_TYPE_TAG
                    || b[start] == ATypeTag.SERIALIZED_MISSING_TYPE_TAG
                    || b[start] == ATypeTag.SERIALIZED_SYSTEM_NULL_TYPE_TAG;
        }

        /** Whether a value of R.a is dead; a holds a serialized, tagged value. */
        private boolean valueDead(byte[] a, int start, int len, IBinaryComparator comparator)
                throws HyracksDataException {
            if (c.kind == DISTINCT) {
                // null and missing are never recorded in the seen-set, so such a row always counts as live
                return !isUnknown(a, start, len) && seen.contains(a, start, len);
            }
            // MAX and MIN ignore null and missing; strict: a value equal to the best so far changes nothing
            return isUnknown(a, start, len) || !best.passes(a, start, len, comparator, true);
        }

        /** Sets the further MIN / MAX of this build side; before the build side is read. */
        void setMore(PlaqueThresholdState[] more) {
            this.more = more;
            this.moreBestOfCopy = new byte[more.length][];
            if (listOn) {
                moreBestOfKey = new HashMap<>();
            }
        }

        /** Whether a value of the further column j is dead. */
        private boolean moreDead(int j, byte[] a, int start, int len, IBinaryComparator comparator)
                throws HyracksDataException {
            return isUnknown(a, start, len) || !more[j].passes(a, start, len, comparator, true);
        }

        private boolean moreBetter(int j, byte[] b, int start, int len, byte[] than) throws HyracksDataException {
            int r = cmp.compare(b, start, len, than, 0, than.length);
            return c.moreIsMax[j] ? r > 0 : r < 0;
        }

        /** Whether a build row is dead for every column; the first column's value is given. */
        private boolean rowDead(IFrameTupleAccessor acc, int t, byte[] b, IBinaryComparator comparator)
                throws HyracksDataException {
            if (!valueDead(b, acc.getAbsoluteFieldStartOffset(t, c.answerIdx), acc.getFieldLength(t, c.answerIdx),
                    comparator)) {
                return false;
            }
            for (int j = 0; more != null && j < more.length; j++) {
                int idx = c.moreAnswerIdx[j];
                if (!moreDead(j, b, acc.getAbsoluteFieldStartOffset(t, idx), acc.getFieldLength(t, idx), comparator)) {
                    return false;
                }
            }
            return true;
        }

        // ---------------------------------------------------------------- build

        @Override
        public void buildRow(IFrameTupleAccessor acc, int t) throws HyracksDataException {
            buildRows++;
            byte[] b = acc.getBuffer().array();
            int kStart = acc.getAbsoluteFieldStartOffset(t, c.buildKeyIdx);
            int kLen = acc.getFieldLength(t, c.buildKeyIdx);
            if (isUnknown(b, kStart, kLen)) {
                return; // joins with nothing
            }
            if (keyTag == 0) {
                keyTag = b[kStart];
            } else if (keyTag != b[kStart]) {
                // keys of two types can be equal for the join (5 and 5.0) and differ as bytes: grouping R rows by
                // key bytes would then call a key dead while an equal key of the other type is live
                typeGuard = true;
            }
            if (keyHashes != null) {
                if (PlaqueKeyHash.supported(b, kStart, kLen)) {
                    if (nKeyHashes == keyHashes.length) {
                        keyHashes = Arrays.copyOf(keyHashes, nKeyHashes * 2);
                    }
                    keyHashes[nKeyHashes++] = PlaqueKeyHash.hash(b, kStart, kLen);
                } else {
                    bloomOff = true;
                    keyHashes = null;
                }
            }
            if (buildKeys != null) {
                if (PlaqueDistinctState.isBigint(b, kStart, kLen)) {
                    buildKeys.addLong(LongPointable.getLong(b, kStart + 1));
                } else {
                    buildKeys = null;
                }
            }
            if (!learnsDead) {
                return;
            }
            int aStart = acc.getAbsoluteFieldStartOffset(t, c.answerIdx);
            int aLen = acc.getFieldLength(t, c.answerIdx);
            boolean aUnknown = isUnknown(b, aStart, aLen);
            if (c.kind == DISTINCT) {
                if (aUnknown) {
                    stopOff = true; // a null value is part of the answer and is never recorded as seen
                } else if (!stopOff && valuesOfCopy.add(new ByteArrayWrapper(b, aStart, aLen))
                        && valuesOfCopy.size() > STOP_VALUES_MAX) {
                    stopOff = true;
                    valuesOfCopy = new HashSet<>();
                }
            } else if (!aUnknown && (bestOfCopy == null || better(b, aStart, aLen, bestOfCopy))) {
                bestOfCopy = Arrays.copyOfRange(b, aStart, aStart + aLen);
            }
            for (int j = 0; more != null && j < more.length; j++) {
                int mStart = acc.getAbsoluteFieldStartOffset(t, c.moreAnswerIdx[j]);
                int mLen = acc.getFieldLength(t, c.moreAnswerIdx[j]);
                if (!isUnknown(b, mStart, mLen)
                        && (moreBestOfCopy[j] == null || moreBetter(j, b, mStart, mLen, moreBestOfCopy[j]))) {
                    moreBestOfCopy[j] = Arrays.copyOfRange(b, mStart, mStart + mLen);
                }
            }
            if (listOn) {
                listRow(b, kStart, kLen, aStart, aLen, aUnknown);
                if (listOn && moreBestOfKey != null) {
                    moreListRow(acc, t, b, kStart, kLen);
                }
            }
        }

        private boolean better(byte[] b, int start, int len, byte[] than) throws HyracksDataException {
            int r = cmp.compare(b, start, len, than, 0, than.length);
            return c.kind == MAX ? r > 0 : r < 0;
        }

        private void listRow(byte[] b, int kStart, int kLen, int aStart, int aLen, boolean aUnknown)
                throws HyracksDataException {
            ByteArrayWrapper key = new ByteArrayWrapper(b, kStart, kLen);
            if (c.kind == DISTINCT) {
                Integer id = keyIds.get(key);
                if (id == null) {
                    id = keyOfId.size();
                    keyIds.put(key, id);
                    keyOfId.add(key.getData());
                    listEntries++;
                    listBytes += kLen + LIST_ENTRY_OVERHEAD;
                }
                // a null value is never seen: its key gets a value nobody will ever tick off
                ByteArrayWrapper value =
                        aUnknown ? new ByteArrayWrapper(new byte[0], 0, 0) : new ByteArrayWrapper(b, aStart, aLen);
                ArrayList<Integer> keys = keysOfValue.get(value);
                if (keys == null) {
                    keys = new ArrayList<>();
                    keysOfValue.put(value, keys);
                    listBytes += value.getLength() + LIST_ENTRY_OVERHEAD;
                }
                // repeats that are not next to each other are removed in finishList()
                if (keys.isEmpty() || keys.get(keys.size() - 1) != id.intValue()) {
                    keys.add(id);
                    listEntries++;
                    listBytes += 16;
                }
            } else {
                byte[] old = bestOfKey.get(key);
                if (old == null && !bestOfKey.containsKey(key)) {
                    bestOfKey.put(key, aUnknown ? null : Arrays.copyOfRange(b, aStart, aStart + aLen));
                    listEntries++;
                    listBytes += kLen + aLen + LIST_ENTRY_OVERHEAD;
                } else if (!aUnknown && (old == null || better(b, aStart, aLen, old))) {
                    bestOfKey.put(key, Arrays.copyOfRange(b, aStart, aStart + aLen));
                }
            }
            if (listEntries > listMax) {
                dropList();
            }
        }

        /** The further columns' best value per key, for the list. */
        private void moreListRow(IFrameTupleAccessor acc, int t, byte[] b, int kStart, int kLen)
                throws HyracksDataException {
            ByteArrayWrapper key = new ByteArrayWrapper(b, kStart, kLen);
            byte[][] olds = moreBestOfKey.get(key);
            if (olds == null) {
                olds = new byte[more.length][];
                moreBestOfKey.put(key, olds);
                listBytes += 16L * more.length + LIST_ENTRY_OVERHEAD;
            }
            for (int j = 0; j < more.length; j++) {
                int mStart = acc.getAbsoluteFieldStartOffset(t, c.moreAnswerIdx[j]);
                int mLen = acc.getFieldLength(t, c.moreAnswerIdx[j]);
                if (!isUnknown(b, mStart, mLen) && (olds[j] == null || moreBetter(j, b, mStart, mLen, olds[j]))) {
                    if (olds[j] == null) {
                        listBytes += mLen;
                    }
                    olds[j] = Arrays.copyOfRange(b, mStart, mStart + mLen);
                }
            }
        }

        private void dropList() {
            listOn = false;
            listDropped = true;
            listBytes = 0;
            moreBestOfKey = null;
            bestOfKey = null;
            keyIds = null;
            keysOfValue = null;
            keyOfId = null;
        }

        @Override
        public synchronized void buildDone(boolean anyOnDisk) throws HyracksDataException {
            buildOnDisk = anyOnDisk;
            if (c.bloomBits > 0) {
                long[] part = bloomOff ? new long[0] : bloomOf(keyHashes, nKeyHashes);
                keyHashes = null;
                bloomBytes = part.length * 8L;
                for (long w : part) {
                    bloomBitsSet += Long.bitCount(w);
                }
                dead.setBloomPart(partition, nParts, part, gated);
                if (sender != null) {
                    sender.send(PlaqueHelperUpdateMessage.BLOOM, gated, part);
                }
            }
            if (sendsKeys) {
                if (buildKeys != null) {
                    buildKeys.runOptimize();
                    buildKeyBytes = buildKeys.serializedSizeInBytes();
                    if (buildKeyBytes > KEY_BYTES_BASE + KEY_BYTES_PER_KEY_MAX * buildKeys.getLongCardinality()) {
                        buildKeys = null; // keys scattered over the 64 bits: the bitmap costs more than a list
                    }
                }
                // the set takes the keys over, the message gets its own copy
                Roaring64NavigableMap forOthers = sender == null || buildKeys == null ? null : copyOf(buildKeys);
                dead.setKeysPart(partition, nParts, buildKeys, gated);
                buildKeys = null;
                if (sender != null) {
                    sender.sendBuildKeys(gated, forOthers);
                }
            }
            if (typeGuard && listOn) {
                dropList();
            }
            if (listOn) {
                finishList();
            }
            if (learnsDead && c.kind == DISTINCT && !stopOff) {
                stopPending = new ArrayList<>(valuesOfCopy);
            }
            valuesOfCopy = null;
            if (sendsKeys) {
                // a walk before the answer has changed would find nothing
                walkVersion = answerVersion();
            }
            built = true;
            tick(cmp);
        }

        /**
         * The copy's part of the Bloom filter. All parts are merged into one filter, so each is sized for the keys
         * of all copies, taking this copy's share as typical: c.bloomBits bits per key, rounded up to a power of two
         * so that parts of different sizes can be folded onto the smallest.
         */
        /** A copy for the message to the other nodes. */
        private static Roaring64NavigableMap copyOf(Roaring64NavigableMap keys) {
            Roaring64NavigableMap copy = PlaqueDistinctState.newKeys();
            copy.or(keys);
            return copy;
        }

        private long[] bloomOf(long[] hashes, int n) {
            long words = Math.max(1L, (long) n * nParts * Math.min(c.bloomBits, BLOOM_BITS_PER_KEY_MAX) >>> 6);
            long pow = Long.highestOneBit(words);
            long[] bits = new long[(int) Math.min(BLOOM_WORDS_MAX, pow < words ? pow << 1 : pow)];
            for (int i = 0; i < n; i++) {
                PlaqueDistinctState.bloomSet(bits, hashes[i]);
                PlaqueDistinctState.bloomSet(bits, PlaqueKeyHash.second(hashes[i]));
            }
            return bits;
        }

        /** Turns what buildRow collected into the form tick() reads. */
        private void finishList() throws HyracksDataException {
            if (c.kind == DISTINCT) {
                // a key can be listed more than once under a value: count each (key, value) pair once
                unseenOfKey = new int[keyOfId.size()];
                pendingValues = new ArrayList<>(keysOfValue.size());
                for (java.util.Map.Entry<ByteArrayWrapper, ArrayList<Integer>> e : keysOfValue.entrySet()) {
                    ArrayList<Integer> keys = e.getValue();
                    java.util.Collections.sort(keys);
                    int w = 0;
                    for (int i = 0; i < keys.size(); i++) {
                        if (i == 0 || !keys.get(i).equals(keys.get(i - 1))) {
                            keys.set(w++, keys.get(i));
                        }
                    }
                    keys.subList(w, keys.size()).clear();
                    for (int id : keys) {
                        unseenOfKey[id]++;
                    }
                    if (e.getKey().getLength() > 0) {
                        pendingValues.add(e.getKey());
                    }
                }
                keyIds = null;
                return;
            }
            int n = bestOfKey.size();
            listKeys = new byte[n][];
            listBest = new byte[n][];
            Integer[] order = new Integer[n];
            int i = 0;
            for (java.util.Map.Entry<ByteArrayWrapper, byte[]> e : bestOfKey.entrySet()) {
                listKeys[i] = e.getKey().getData();
                listBest[i] = e.getValue();
                order[i] = i;
                i++;
            }
            bestOfKey = null;
            byte[][] bestRef = listBest;
            HyracksDataException[] failure = new HyracksDataException[1];
            // keys whose rows all have a null value first (dead at once), then from the worst value to the best
            Arrays.sort(order, (x, y) -> {
                byte[] a = bestRef[x];
                byte[] b = bestRef[y];
                if (a == null || b == null) {
                    return a == b ? 0 : a == null ? -1 : 1;
                }
                try {
                    int r = cmp.compare(a, 0, a.length, b, 0, b.length);
                    return c.kind == MAX ? r : -r;
                } catch (HyracksDataException ex) {
                    failure[0] = ex;
                    return 0;
                }
            });
            if (failure[0] != null) {
                throw failure[0];
            }
            byte[][] k = new byte[n][];
            byte[][] v = new byte[n][];
            for (i = 0; i < n; i++) {
                k[i] = listKeys[order[i]];
                v[i] = listBest[order[i]];
            }
            listKeys = k;
            listBest = v;
            if (moreBestOfKey != null) {
                finishMoreList(n);
            }
        }

        /** The further columns' orders over the list's key ids (positions in listKeys), worst best value first. */
        private void finishMoreList(int n) throws HyracksDataException {
            int m = more.length;
            moreBestOfId = new byte[m][n][];
            for (int id = 0; id < n; id++) {
                byte[][] bests = moreBestOfKey.get(new ByteArrayWrapper(listKeys[id], 0, listKeys[id].length));
                for (int j = 0; bests != null && j < m; j++) {
                    moreBestOfId[j][id] = bests[j];
                }
            }
            moreBestOfKey = null;
            moreOrder = new int[m][];
            morePos = new int[m];
            deadColumns = new int[n];
            HyracksDataException[] failure = new HyracksDataException[1];
            for (int j = 0; j < m; j++) {
                byte[][] bestRef = moreBestOfId[j];
                boolean isMax = c.moreIsMax[j];
                Integer[] order = new Integer[n];
                for (int i = 0; i < n; i++) {
                    order[i] = i;
                }
                Arrays.sort(order, (x, y) -> {
                    byte[] a = bestRef[x];
                    byte[] b = bestRef[y];
                    if (a == null || b == null) {
                        return a == b ? 0 : a == null ? -1 : 1;
                    }
                    try {
                        int r = cmp.compare(a, 0, a.length, b, 0, b.length);
                        return isMax ? r : -r;
                    } catch (HyracksDataException ex) {
                        failure[0] = ex;
                        return 0;
                    }
                });
                if (failure[0] != null) {
                    throw failure[0];
                }
                moreOrder[j] = new int[n];
                for (int i = 0; i < n; i++) {
                    moreOrder[j][i] = order[i];
                }
            }
        }

        /** One more column calls key id dead; the key dies when every column does. */
        private void columnDead(int id) {
            if (++deadColumns[id] == more.length + 1 && dead.addIfRoom(listKeys[id], 0, listKeys[id].length)) {
                listKeysFound++;
            }
        }

        // ---------------------------------------------------------------- probe

        @Override
        public boolean checksDead() {
            return checksDead;
        }

        @Override
        public boolean isDead(IFrameTupleAccessor acc, int t) throws HyracksDataException {
            boolean d = valueDead(acc.getBuffer().array(), acc.getAbsoluteFieldStartOffset(t, c.answerIdx),
                    acc.getFieldLength(t, c.answerIdx), cmp);
            if (d) {
                deadSkipped++;
            } else {
                anyLiveForRow = true;
            }
            anyMatchForRow = true;
            return d;
        }

        @Override
        public void joined(IFrameTupleAccessor acc, int t, boolean matched) throws HyracksDataException {
            joinedRows++;
            if (anyMatchForRow && !anyLiveForRow) {
                deadOnlyRows++;
            }
            anyMatchForRow = false;
            anyLiveForRow = false;
            if (gated && !matched && !unmatchedSent) {
                unmatchedSent = true;
                dead.setUnmatchedSeen();
                if (sender != null) {
                    sender.send(PlaqueHelperUpdateMessage.UNMATCHED, true, null);
                }
            }
            if (!sendsKeys) {
                return;
            }
            sinceWalk++;
            if (c.multi && !c.joinDeath) {
                // below the top join a joined row may still be dropped before the aggregate: keys die by τ only
                return;
            }
            // the row has met every R row with its key: all of them are dead now, or there are none
            byte[] b = acc.getBuffer().array();
            int kStart = acc.getAbsoluteFieldStartOffset(t, c.probeKeyIdx);
            int kLen = acc.getFieldLength(t, c.probeKeyIdx);
            if (!isUnknown(b, kStart, kLen) && dead.addIfRoom(b, kStart, kLen)) {
                keysAdded++;
            }
            if (++sinceSend >= c.propagationInterval) {
                sendKeys();
            }
        }

        private synchronized void sendKeys() {
            sinceSend = 0;
            PlaqueDistinctState.Delta delta = sender == null ? null : dead.takeDelta();
            if (delta != null) {
                sender.sendKeys(delta);
            }
        }

        private long answerVersion() {
            long v = best != null ? best.version() : seen.version();
            for (int j = 0; more != null && j < more.length; j++) {
                v += more[j].version();
            }
            return v;
        }

        @Override
        public boolean wantsWalk() {
            if (!sendsKeys || listOn || typeGuard || c.walkEvery <= 0 || sinceWalk < c.walkEvery) {
                return false;
            }
            long v = answerVersion();
            if (v == walkVersion) {
                return false; // nothing has become dead since the last walk
            }
            versionAtWalk = v;
            return true;
        }

        @Override
        public void walkSlotBegin() {
            slotKeys = 0;
        }

        @Override
        public void walkRow(IFrameTupleAccessor acc, int t) throws HyracksDataException {
            walkRows++;
            byte[] b = acc.getBuffer().array();
            int kStart = acc.getAbsoluteFieldStartOffset(t, c.buildKeyIdx);
            int kLen = acc.getFieldLength(t, c.buildKeyIdx);
            if (isUnknown(b, kStart, kLen)) {
                return;
            }
            boolean live = !rowDead(acc, t, b, cmp);
            for (int i = 0; i < slotKeys; i++) {
                if (slotLen[i] == kLen
                        && Arrays.equals(slotBuf, slotOff[i], slotOff[i] + kLen, b, kStart, kStart + kLen)) {
                    slotLive[i] |= live;
                    return;
                }
            }
            int off = slotKeys == 0 ? 0 : slotOff[slotKeys - 1] + slotLen[slotKeys - 1];
            if (off + kLen > slotBuf.length) {
                slotBuf = Arrays.copyOf(slotBuf, Math.max(slotBuf.length * 2, off + kLen));
            }
            if (slotKeys == slotOff.length) {
                slotOff = Arrays.copyOf(slotOff, slotKeys * 2);
                slotLen = Arrays.copyOf(slotLen, slotKeys * 2);
                slotLive = Arrays.copyOf(slotLive, slotKeys * 2);
            }
            System.arraycopy(b, kStart, slotBuf, off, kLen);
            slotOff[slotKeys] = off;
            slotLen[slotKeys] = kLen;
            slotLive[slotKeys] = live;
            slotKeys++;
        }

        @Override
        public void walkSlotEnd() {
            for (int i = 0; i < slotKeys; i++) {
                // a later walk meets mostly keys it has already called dead: ask without the set's lock first
                if (!slotLive[i] && !dead.contains(slotBuf, slotOff[i], slotLen[i])
                        && dead.addIfRoom(slotBuf, slotOff[i], slotLen[i])) {
                    walkKeys++;
                }
            }
        }

        @Override
        public void walkDone() {
            walks++;
            walkVersion = versionAtWalk;
            sinceWalk = 0;
        }

        @Override
        public void frameDone() throws HyracksDataException {
            tick(cmp);
        }

        void tickQuietly() {
            try {
                tick(tickCmp);
            } catch (Throwable e) {
                // the next call from the join's own thread reports it
            }
        }

        /**
         * Advances the list (step c2) and checks whether every R row of this copy is dead. Called after each probe
         * frame and from a timer, because both can become true while the copy receives no S rows.
         */
        synchronized void tick(IBinaryComparator comparator) throws HyracksDataException {
            if (!built || closed || !learnsDead) {
                return;
            }
            if (listOn) {
                if (c.kind == DISTINCT) {
                    // every waiting value is looked at once after each change of the seen-set, 4,096 per call
                    long v = seen.version();
                    if (v != listVersion) {
                        listVersion = v;
                        listCursor = pendingValues.size();
                    }
                    // from the end down, so that the value moved into a freed place is one already looked at
                    for (int budget = 4096; listCursor > 0 && budget > 0; budget--) {
                        int pos = --listCursor;
                        ByteArrayWrapper value = pendingValues.get(pos);
                        if (!seen.containsExact(value.getData(), 0, value.getLength())) {
                            continue;
                        }
                        for (int id : keysOfValue.get(value)) {
                            if (--unseenOfKey[id] == 0) {
                                byte[] k = keyOfId.get(id);
                                if (dead.addIfRoom(k, 0, k.length)) {
                                    listKeysFound++;
                                }
                            }
                        }
                        int last = pendingValues.size() - 1;
                        pendingValues.set(pos, pendingValues.get(last));
                        pendingValues.remove(last);
                    }
                } else if (moreOrder != null) {
                    while (listPos < listKeys.length && (listBest[listPos] == null
                            || valueDead(listBest[listPos], 0, listBest[listPos].length, comparator))) {
                        columnDead(listPos);
                        listPos++;
                    }
                    for (int j = 0; j < moreOrder.length; j++) {
                        int[] order = moreOrder[j];
                        byte[][] bests = moreBestOfId[j];
                        while (morePos[j] < order.length && (bests[order[morePos[j]]] == null || moreDead(j,
                                bests[order[morePos[j]]], 0, bests[order[morePos[j]]].length, comparator))) {
                            columnDead(order[morePos[j]]);
                            morePos[j]++;
                        }
                    }
                } else {
                    while (listPos < listKeys.length && (listBest[listPos] == null
                            || valueDead(listBest[listPos], 0, listBest[listPos].length, comparator))) {
                        if (dead.addIfRoom(listKeys[listPos], 0, listKeys[listPos].length)) {
                            listKeysFound++;
                        }
                        listPos++;
                    }
                }
                if (sender != null) {
                    PlaqueDistinctState.Delta delta = dead.takeDelta();
                    if (delta != null) {
                        sender.sendKeys(delta);
                    }
                }
            }
            if (done) {
                return;
            }
            boolean allDead;
            if (c.kind == DISTINCT) {
                if (stopOff) {
                    return;
                }
                for (int i = stopPending.size() - 1; i >= 0; i--) {
                    ByteArrayWrapper v = stopPending.get(i);
                    if (!seen.containsExact(v.getData(), 0, v.getLength())) {
                        break;
                    }
                    stopPending.remove(i);
                }
                allDead = stopPending.isEmpty();
            } else {
                allDead = bestOfCopy == null || valueDead(bestOfCopy, 0, bestOfCopy.length, comparator);
                for (int j = 0; allDead && more != null && j < more.length; j++) {
                    allDead = moreBestOfCopy[j] == null
                            || moreDead(j, moreBestOfCopy[j], 0, moreBestOfCopy[j].length, comparator);
                }
            }
            if (allDead) {
                done = true;
                doneAt = joinedRows;
                dead.setPartDone(partition, nParts, gated);
                if (sender != null) {
                    sender.send(PlaqueHelperUpdateMessage.DONE, gated, null);
                }
            }
        }

        @Override
        public void close() {
            synchronized (this) {
                if (closed) {
                    return;
                }
                closed = true;
            }
            if (ticker != null) {
                ticker.cancel(false);
            }
            if (sendsKeys) {
                sendKeys();
            }
            LOGGER.warning(String.format(
                    "PLAQUE_HELPER_STATS [%s, copy=%d/%d] step=%s, buildRows=%d, joinedRows=%d, deadOnlyRows=%d, "
                            + "deadSkipped=%d, keysAdded=%d, walks=%d, walkRows=%d, walkKeys=%d, listKeys=%d, "
                            + "listEntries=%d, listBytes=%d, buildKeyBytes=%d, bloomBytes=%d, bloomBitsSet=%d, doneAt=%d, typeGuard=%b, bloomOff=%b, stopOff=%b, listDropped=%b, "
                            + "buildOnDisk=%b, %s, set=%s",
                    name, partition, nParts, c.step, buildRows, joinedRows, deadOnlyRows, deadSkipped, keysAdded, walks,
                    walkRows, walkKeys, listKeysFound, listDropped ? 0 : listEntries, listBytes, buildKeyBytes,
                    bloomBytes, bloomBitsSet, doneAt, typeGuard, bloomOff, stopOff, listDropped, buildOnDisk,
                    dead.joinStateString(), dead));
            // the job's resources keep the helper until the job ends
            bestOfKey = null;
            keysOfValue = null;
            keyOfId = null;
            listKeys = null;
            listBest = null;
            moreBestOfKey = null;
            moreBestOfId = null;
            moreOrder = null;
            pendingValues = null;
            stopPending = null;
            if (onClose != null) {
                onClose.run();
            }
        }

        // for tests
        boolean isDone() {
            return done;
        }

        boolean typeGuard() {
            return typeGuard;
        }

        boolean listDropped() {
            return listDropped;
        }

        long keysAdded() {
            return keysAdded + walkKeys + listKeysFound;
        }

        long listBytes() {
            return listBytes;
        }

        int bloomWords() {
            return (int) (bloomBytes / 8);
        }
    }
}
