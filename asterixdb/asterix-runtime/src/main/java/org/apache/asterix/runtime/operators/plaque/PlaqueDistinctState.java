package org.apache.asterix.runtime.operators.plaque;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;

import org.apache.asterix.om.types.ATypeTag;
import org.apache.hyracks.data.std.primitive.LongPointable;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

/**
 * The seen-set of a PLAQUE DISTINCT filter: the values of the DISTINCT column that have already passed the observer
 * and are therefore certain to be in the answer. A row whose value is in the set cannot change the answer.
 * <p>
 * Every implementation may hold fewer values than were added (a cap, a range it does not cover, a snapshot that lags)
 * but never a value that was not added: a missing value only lets a duplicate through, a wrong one would lose a row.
 * Values are the serialized field bytes including the type tag.
 */
public abstract class PlaqueDistinctState {

    public static final String HASH = "hash";
    public static final String FLAT = "flat";
    public static final String ROARING = "roaring";

    static PlaqueDistinctState create(String kind) {
        switch (kind) {
            case FLAT:
                return new Flat();
            case ROARING:
                return new Roaring();
            default:
                return new Hash();
        }
    }

    /**
     * Values recorded on one node, on their way to the other nodes: BIGINTs as a bitmap, anything else as its
     * serialized bytes.
     */
    public static final class Delta implements Serializable {
        private static final long serialVersionUID = 1L;
        public final Roaring64NavigableMap longs = new Roaring64NavigableMap();
        public final ArrayList<byte[]> others = new ArrayList<>();

        public boolean isEmpty() {
            return longs.isEmpty() && others.isEmpty();
        }

        @Override
        public String toString() {
            return "delta{longs=" + longs.getLongCardinality() + ", others=" + others.size() + "}";
        }
    }

    private final Object freshLock = new Object();
    private Delta fresh = new Delta();
    private volatile boolean tracking;

    /** Number of deltas, and of values in them, received through {@link #merge}. For the statistics line. */
    final java.util.concurrent.atomic.AtomicLong mergedDeltas = new java.util.concurrent.atomic.AtomicLong();
    final java.util.concurrent.atomic.AtomicLong mergedValues = new java.util.concurrent.atomic.AtomicLong();
    /** Native columnar scans on this node: leaves tested, leaves not read, rows dropped inside the reader. */
    public final java.util.concurrent.atomic.LongAdder scanLeaves = new java.util.concurrent.atomic.LongAdder();
    public final java.util.concurrent.atomic.LongAdder scanLeavesSkipped = new java.util.concurrent.atomic.LongAdder();
    public final java.util.concurrent.atomic.LongAdder scanRowsDropped = new java.util.concurrent.atomic.LongAdder();
    /** Number of open observers on this node; see {@link PlaqueThresholdRegistry#releaseDistinctState}. */
    final java.util.concurrent.atomic.AtomicInteger observers = new java.util.concurrent.atomic.AtomicInteger();

    /** From now on the values recorded by {@link #add} are also kept for {@link #takeDelta}. */
    public void trackNew() {
        tracking = true;
    }

    /** The values recorded by {@link #add} since the last call, or {@code null} if there are none. */
    public Delta takeDelta() {
        synchronized (freshLock) {
            if (fresh.isEmpty()) {
                return null;
            }
            Delta d = fresh;
            fresh = new Delta();
            return d;
        }
    }

    /** Records values that the observer of another node has passed. {@link #takeDelta} does not hand them out. */
    public void merge(Delta d) {
        mergedDeltas.incrementAndGet();
        mergedValues.addAndGet(d.longs.getLongCardinality() + d.others.size());
        byte[] b = new byte[9];
        b[0] = ATypeTag.SERIALIZED_INT64_TYPE_TAG;
        d.longs.forEach(v -> {
            LongPointable.setLong(b, 1, v);
            take(b, 0, 9, false);
        });
        for (byte[] o : d.others) {
            take(o, 0, o.length, false);
        }
    }

    /** Called by an implementation for a value its own node has just recorded. */
    void noteNew(byte[] b, int start, int len) {
        if (!tracking) {
            return;
        }
        synchronized (freshLock) {
            if (isBigint(b, start, len)) {
                fresh.longs.addLong(LongPointable.getLong(b, start + 1));
            } else {
                fresh.others.add(Arrays.copyOfRange(b, start, start + len));
            }
        }
    }

    /** Records a value. @return false if it was already recorded, so the caller may drop the row */
    public boolean add(byte[] b, int start, int len) {
        return take(b, start, len, true);
    }

    /** {@link #record}, unless the key limit is reached: the value is then not recorded and counts as new. */
    private boolean take(byte[] b, int start, int len, boolean own) {
        boolean added = full(b, start, len) || recordCounted(b, start, len, own);
        if (added) {
            noLongerAlive(b, start, len);
        }
        return added;
    }

    /** {@link #add} for a caller that counts what the set took: false also when the key limit refused the value. */
    public boolean addIfRoom(byte[] b, int start, int len) {
        if (full(b, start, len)) {
            noLongerAlive(b, start, len);
            return false;
        }
        boolean added = recordCounted(b, start, len, true);
        if (added) {
            noLongerAlive(b, start, len);
        }
        return added && !atCapacity();
    }

    private boolean full(byte[] b, int start, int len) {
        long limit = keyLimit;
        if (limit > 0 && taken.sum() >= limit) {
            if (!containsExact(b, start, len)) {
                refused.increment();
            }
            return true;
        }
        return false;
    }

    private boolean recordCounted(byte[] b, int start, int len, boolean own) {
        boolean added = record(b, start, len, own);
        // a set at its own capacity answers "new" without storing the value: that is not a change of the set
        if (added && !atCapacity()) {
            taken.increment();
        }
        return added;
    }

    /** Whether the implementation has stopped storing new values (the hash set's fixed capacity). */
    boolean atCapacity() {
        return false;
    }

    // ---- What a join adds when the set holds dead join keys (helper structure). A plain DISTINCT set never sets
    // ---- any of it, so drops() is contains() and dropsRange() is containsRange() there.

    private volatile long keyLimit;
    private final java.util.concurrent.atomic.LongAdder taken = new java.util.concurrent.atomic.LongAdder();
    /** Values not recorded because of the key limit. */
    public final java.util.concurrent.atomic.LongAdder refused = new java.util.concurrent.atomic.LongAdder();
    private final Object joinLock = new Object();
    private boolean[] bloomPartSeen;
    private long[] bloomMerged; // the parts that have arrived so far, as one filter of the longest part's length
    private boolean bloomUnusable;
    private boolean[] doneParts;
    private boolean gated;
    private boolean unmatchedSeen;
    private volatile long[] bloom;
    private boolean[] keyPartSeen;
    private Roaring64NavigableMap keysMerged; // the build keys of the copies that have reported so far
    private boolean keysUnusable;
    private final Object aliveLock = new Object();
    /** The build keys of the join that are not dead; null until every copy's keys are here. The reference is read
     *  without a lock (it is set once), the bitmap only under aliveLock. */
    private volatile Roaring64NavigableMap alive;
    /** All build keys of the join (BIGINT), published with alive and never changed after; null until then. */
    private volatile Roaring64NavigableMap buildKeys;
    /** whether a multi-MIN check reads the build keys, so they are kept apart from the alive keys */
    private volatile boolean keepBuildKeys;

    /** Called by a multi-MIN helper or check before the build keys are complete: keep a copy of them. */
    public void keepBuildKeys() {
        keepBuildKeys = true;
    }

    private volatile boolean allDead;
    private volatile boolean deadKeys;
    private volatile boolean scanTestsRows;

    /** The set holds the dead keys of a join (set by the join's helper before the probe side is read). */
    public void setDeadKeys() {
        deadKeys = true;
    }

    /** The scan below tests the rows of its on-disk components against this set itself (native columnar row test).
     *  Rows of the in-memory component are not tested there. */
    public void setScanTestsRows() {
        scanTestsRows = true;
    }

    /** Whether a tuple filter above the scan would only repeat the scan's own test of the same row. */
    public boolean testedInScan() {
        return deadKeys && scanTestsRows;
    }

    /** The largest number of values the set takes; 0 for no limit. */
    public void setKeyLimit(long limit) {
        this.keyLimit = limit;
    }

    /** Grows whenever a value is newly recorded, here or on another node. */
    public long version() {
        return taken.sum();
    }

    /** Whether a row with this value can be dropped: it is recorded, or the join can no longer use any row, or
     *  the join's build side certainly has no such key. */
    public boolean drops(byte[] b, int start, int len) {
        if (allDead || contains(b, start, len)) {
            return true;
        }
        long[] f = bloom;
        if (f == null || !PlaqueKeyHash.supported(b, start, len)) {
            return false;
        }
        long h = PlaqueKeyHash.hash(b, start, len);
        return !bloomGet(f, h) || !bloomGet(f, PlaqueKeyHash.second(h));
    }

    /** Whether every row with a BIGINT value from lo to hi can be dropped. */
    public boolean dropsRange(long lo, long hi) {
        if (allDead) {
            return true;
        }
        Roaring64NavigableMap a = alive;
        if (a == null) {
            return containsRange(lo, hi);
        }
        if (lo > hi) {
            return false;
        }
        // covers the test above: a range whose every number is recorded has no alive key
        synchronized (aliveLock) {
            return a.rankLong(hi) == (lo == Long.MIN_VALUE ? 0 : a.rankLong(lo - 1));
        }
    }

    public boolean allDead() {
        return allDead;
    }

    /**
     * Whether the join's build side certainly has no row with this key: by the build keys once every copy's keys
     * are here (BIGINT keys), else by the Bloom filter. Unlike {@link #drops}, not true for keys that are only dead.
     */
    public boolean absent(byte[] b, int start, int len) {
        Roaring64NavigableMap k = buildKeys;
        if (k != null && isBigint(b, start, len)) {
            return !k.contains(LongPointable.getLong(b, start + 1));
        }
        long[] f = bloom;
        if (f == null || !PlaqueKeyHash.supported(b, start, len)) {
            return false;
        }
        long h = PlaqueKeyHash.hash(b, start, len);
        return !bloomGet(f, h) || !bloomGet(f, PlaqueKeyHash.second(h));
    }

    /** Whether the join's build side certainly has no BIGINT key from lo to hi; false while the keys are not known. */
    public boolean noBuildKeyInRange(long lo, long hi) {
        Roaring64NavigableMap k = buildKeys;
        if (k == null || lo > hi) {
            return false;
        }
        // rankLong fills a cache inside the bitmap on first use, so range queries take a lock; contains does not
        synchronized (k) {
            return k.rankLong(hi) == (lo == Long.MIN_VALUE ? 0 : k.rankLong(lo - 1));
        }
    }

    public static void bloomSet(long[] bits, long h) {
        long i = Long.remainderUnsigned(h, (long) bits.length << 6);
        bits[(int) (i >>> 6)] |= 1L << (i & 63);
    }

    private static boolean bloomGet(long[] bits, long h) {
        long i = Long.remainderUnsigned(h, (long) bits.length << 6);
        return (bits[(int) (i >>> 6)] & (1L << (i & 63))) != 0;
    }

    /**
     * The Bloom filter of the build keys of one copy of the join. The filter is used once every copy's part is
     * here; a part of length 0 stands for a copy whose keys could not be hashed, and the filter then stays off.
     * Parts may differ in length as long as one length divides the other: a shorter one is repeated to the length
     * of the longest, which keeps every bit of every key (a bit's place in a shorter filter is its place in a
     * longer one modulo the shorter length). Parts are merged as they arrive and not kept.
     * @param gated the join is a left outer join under a DISTINCT: nothing may be dropped for having no partner,
     *        and the join is not over, before a row without partner has been output
     */
    public void setBloomPart(int part, int nParts, long[] bits, boolean gated) {
        synchronized (joinLock) {
            if (bloomPartSeen == null) {
                bloomPartSeen = new boolean[nParts];
            }
            this.gated |= gated;
            if (!bloomPartSeen[part]) {
                bloomPartSeen[part] = true;
                mergeBloomPart(bits);
            }
            refreshJoinState();
        }
    }

    /**
     * The build keys of one copy of the join, all BIGINT; {@code null} for a copy with a key of another type (a key
     * 5.0 joins a BIGINT 5 and would be missing here). Once every copy's keys are here, the alive keys are these
     * minus the dead keys, and {@link #dropsRange} is true for a range without an alive key: a key the build side
     * never had is as dead as one whose build rows are all dead. The keys are taken over, not copied.
     */
    public void setKeysPart(int part, int nParts, Roaring64NavigableMap keys, boolean gated) {
        synchronized (joinLock) {
            if (keyPartSeen == null) {
                keyPartSeen = new boolean[nParts];
            }
            this.gated |= gated;
            if (!keyPartSeen[part]) {
                keyPartSeen[part] = true;
                if (keys == null) {
                    keysUnusable = true;
                    keysMerged = null;
                } else if (!keysUnusable) {
                    if (keysMerged == null) {
                        keysMerged = keys;
                    } else {
                        keysMerged.or(keys);
                    }
                }
            }
            refreshJoinState();
        }
    }

    /** A newly created set of BIGINT keys in the form {@link #setKeysPart} takes. */
    public static Roaring64NavigableMap newKeys() {
        return new Roaring64NavigableMap(true); // signed, so that ranks follow the order of the keys
    }

    /** Called after the key has been recorded (or refused): whichever of this and the publication in
     *  refreshJoinState comes second removes the key. */
    private void noLongerAlive(byte[] b, int start, int len) {
        if (alive != null && isBigint(b, start, len)) {
            synchronized (aliveLock) {
                alive.removeLong(LongPointable.getLong(b, start + 1));
            }
        }
    }

    /** The number of alive keys, or -1 while they are not known. */
    public long aliveKeys() {
        Roaring64NavigableMap a = alive;
        if (a == null) {
            return -1;
        }
        synchronized (aliveLock) {
            return a.getLongCardinality();
        }
    }

    /** The alive keys from lo to hi as Long, or {@code null} if they are not known or there are more than limit. */
    public List<Object> aliveValues(long lo, long hi, int limit) {
        Roaring64NavigableMap a = alive;
        if (a == null) {
            return null;
        }
        synchronized (aliveLock) {
            long first = lo == Long.MIN_VALUE ? 0 : a.rankLong(lo - 1);
            long end = lo > hi ? first : a.rankLong(hi);
            if (end - first > limit) {
                return null;
            }
            List<Object> out = new ArrayList<>();
            for (long i = first; i < end; i++) {
                out.add(a.select(i));
            }
            return out;
        }
    }

    /** Every build row of one copy of the join is dead. */
    public void setPartDone(int part, int nParts, boolean gated) {
        synchronized (joinLock) {
            if (doneParts == null) {
                doneParts = new boolean[nParts];
            }
            doneParts[part] = true;
            this.gated |= gated;
            refreshJoinState();
        }
    }

    /** A left outer join has output a row without partner. */
    public void setUnmatchedSeen() {
        synchronized (joinLock) {
            unmatchedSeen = true;
            refreshJoinState();
        }
    }

    private void mergeBloomPart(long[] part) {
        if (bloomUnusable) {
            return;
        }
        long[] longer = bloomMerged == null || part.length > bloomMerged.length ? part : bloomMerged;
        long[] shorter = longer == part ? bloomMerged : part;
        if (part.length == 0 || shorter != null && longer.length % shorter.length != 0) {
            bloomUnusable = true;
            bloomMerged = null;
            return;
        }
        long[] merged = longer == part ? part.clone() : longer;
        for (int i = 0; shorter != null && i < merged.length; i++) {
            merged[i] |= shorter[i % shorter.length];
        }
        bloomMerged = merged;
    }

    private void refreshJoinState() {
        if (gated && !unmatchedSeen) {
            return;
        }
        if (doneParts != null && !allDead) {
            boolean all = true;
            for (boolean d : doneParts) {
                all &= d;
            }
            allDead = all;
        }
        if (bloomPartSeen != null && bloom == null && !bloomUnusable && all(bloomPartSeen)) {
            bloom = bloomMerged;
        }
        if (keyPartSeen != null && alive == null && !keysUnusable && all(keyPartSeen)) {
            Roaring64NavigableMap keys = keysMerged;
            keysMerged = null;
            if (keepBuildKeys) {
                // the build keys themselves, for the multi-MIN check; never changed after this
                Roaring64NavigableMap copy = newKeys();
                copy.or(keys);
                copy.rankLong(Long.MAX_VALUE); // fills the rank cache before other threads read the bitmap
                buildKeys = copy;
            }
            synchronized (aliveLock) {
                // a key recorded before this line is removed by the walk below, a later one by noLongerAlive
                alive = keys;
                forEachBigint(keys::removeLong);
            }
        }
    }

    private static boolean all(boolean[] parts) {
        return count(parts) == parts.length;
    }

    private static int count(boolean[] parts) {
        int n = 0;
        for (boolean p : parts) {
            if (p) {
                n++;
            }
        }
        return n;
    }

    /** For the statistics line. */
    public String joinStateString() {
        synchronized (joinLock) {
            return "testedInScan=" + testedInScan() + ", allDead=" + allDead + ", bloomBytes="
                    + (bloom == null ? 0 : bloom.length * 8L) + ", gated=" + gated + ", unmatchedSeen=" + unmatchedSeen
                    + ", aliveKeys=" + (keysUnusable ? "off" : aliveKeys()) + ", keyParts="
                    + (keyPartSeen == null ? "none" : count(keyPartSeen) + "/" + keyPartSeen.length) + ", refused="
                    + refused.sum();
        }
    }

    /** @param own whether this node's observer saw the value (true) or another node sent it (false) */
    abstract boolean record(byte[] b, int start, int len, boolean own);

    public abstract boolean contains(byte[] b, int start, int len);

    /** {@link #contains} without the lag a published copy may have; takes the set's lock where there is one. */
    public boolean containsExact(byte[] b, int start, int len) {
        return contains(b, start, len);
    }

    /** Whether every BIGINT from lo to hi (inclusive) is recorded. */
    public abstract boolean containsRange(long lo, long hi);

    /** The recorded values as Long or String, or {@code null} if there are more than limit or other types. */
    public abstract List<Object> values(int limit);

    /** Every recorded BIGINT. */
    abstract void forEachBigint(java.util.function.LongConsumer action);

    /** The smallest and largest BIGINT the scan can produce, when known. Only the flat bitmap needs it. */
    public void initRange(long min, long max) {
    }

    static boolean isBigint(byte[] b, int start, int len) {
        return len == 9 && b[start] == ATypeTag.SERIALIZED_INT64_TYPE_TAG;
    }

    /** Exact set of serialized values; any type. Stops recording at MAX_VALUES. */
    private static final class Hash extends PlaqueDistinctState {
        private static final int MAX_VALUES = 1_000_000;
        private final Set<Key> seen = ConcurrentHashMap.newKeySet();
        private final AtomicInteger size = new AtomicInteger();

        @Override
        boolean record(byte[] b, int start, int len, boolean own) {
            if (seen.contains(new Key(b, start, len))) {
                return false;
            }
            if (atCapacity()) {
                return true;
            }
            if (seen.add(new Key(Arrays.copyOfRange(b, start, start + len), 0, len))) {
                size.incrementAndGet();
                if (own) {
                    noteNew(b, start, len);
                }
                return true;
            }
            return false;
        }

        @Override
        boolean atCapacity() {
            return size.get() >= MAX_VALUES;
        }

        @Override
        public boolean contains(byte[] b, int start, int len) {
            return size.get() != 0 && seen.contains(new Key(b, start, len));
        }

        @Override
        public boolean containsRange(long lo, long hi) {
            if (lo != hi) {
                return false;
            }
            byte[] b = new byte[9];
            b[0] = ATypeTag.SERIALIZED_INT64_TYPE_TAG;
            LongPointable.setLong(b, 1, lo);
            return seen.contains(new Key(b, 0, 9));
        }

        @Override
        public List<Object> values(int limit) {
            if (size.get() > limit) {
                return null;
            }
            List<Object> out = new ArrayList<>();
            for (Key k : seen) {
                if (isBigint(k.b, 0, k.len)) {
                    out.add(LongPointable.getLong(k.b, 1));
                } else if (k.b[0] == ATypeTag.SERIALIZED_STRING_TYPE_TAG) {
                    out.add(UTF8StringUtil.toString(k.b, 1));
                } else {
                    return null;
                }
            }
            return out;
        }

        @Override
        void forEachBigint(java.util.function.LongConsumer action) {
            for (Key k : seen) {
                if (isBigint(k.b, 0, k.len)) {
                    action.accept(LongPointable.getLong(k.b, 1));
                }
            }
        }

        @Override
        public String toString() {
            return "hash{" + size.get() + "}";
        }
    }

    private static final class Key {
        private final byte[] b;
        private final int start;
        private final int len;
        private final int hash;

        Key(byte[] b, int start, int len) {
            this.b = b;
            this.start = start;
            this.len = len;
            int h = 1;
            for (int i = start; i < start + len; i++) {
                h = 31 * h + b[i];
            }
            this.hash = h;
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object o) {
            Key k = (Key) o;
            return Arrays.equals(b, start, start + len, k.b, k.start, k.start + k.len);
        }
    }

    /**
     * One bit per BIGINT in [min, max], bit set = seen. Values the bitmap does not cover (the range is not known yet
     * or is wider than MAX_BITS, the value is outside it or is not a BIGINT) go to a hash set.
     */
    private static final class Flat extends PlaqueDistinctState {
        private static final long MAX_BITS = 16_000_000;
        private final Hash other = new Hash();
        private volatile long min;
        private volatile AtomicLongArray words;

        @Override
        public synchronized void initRange(long min, long max) {
            long bits = max - min + 1;
            if (words == null && bits > 0 && bits <= MAX_BITS) {
                this.min = min;
                words = new AtomicLongArray((int) ((bits + 63) >>> 6));
            }
        }

        /** The bit index of a value, or -1 if it is not covered. */
        private long index(AtomicLongArray w, byte[] b, int start, int len) {
            if (w == null || !isBigint(b, start, len)) {
                return -1;
            }
            long i = LongPointable.getLong(b, start + 1) - min;
            return i >= 0 && i < (long) w.length() << 6 ? i : -1;
        }

        @Override
        boolean record(byte[] b, int start, int len, boolean own) {
            AtomicLongArray w = words;
            long i = index(w, b, start, len);
            long bit = 1L << (i & 63);
            boolean added = i < 0 ? other.record(b, start, len, false)
                    : (w.getAndUpdate((int) (i >>> 6), x -> x | bit) & bit) == 0;
            if (added && own) {
                noteNew(b, start, len);
            }
            return added;
        }

        @Override
        public boolean contains(byte[] b, int start, int len) {
            AtomicLongArray w = words;
            long i = index(w, b, start, len);
            return i < 0 ? other.contains(b, start, len) : (w.get((int) (i >>> 6)) & (1L << (i & 63))) != 0;
        }

        @Override
        public boolean containsRange(long lo, long hi) {
            AtomicLongArray w = words;
            if (w == null || lo > hi || lo < min || hi - min >= (long) w.length() << 6) {
                return false;
            }
            for (long i = lo - min; i <= hi - min; i++) {
                if ((w.get((int) (i >>> 6)) & (1L << (i & 63))) == 0) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public List<Object> values(int limit) {
            AtomicLongArray w = words;
            List<Object> out = other.values(limit);
            for (int n = 0; out != null && w != null && n < w.length(); n++) {
                for (long x = w.get(n); x != 0; x &= x - 1) {
                    if (out.size() == limit) {
                        return null;
                    }
                    out.add(min + ((long) n << 6) + Long.numberOfTrailingZeros(x));
                }
            }
            return out;
        }

        @Override
        void forEachBigint(java.util.function.LongConsumer action) {
            other.forEachBigint(action);
            AtomicLongArray w = words;
            for (int n = 0; w != null && n < w.length(); n++) {
                for (long x = w.get(n); x != 0; x &= x - 1) {
                    action.accept(min + ((long) n << 6) + Long.numberOfTrailingZeros(x));
                }
            }
        }

        @Override
        public String toString() {
            AtomicLongArray w = words;
            long set = 0;
            for (int n = 0; w != null && n < w.length(); n++) {
                set += Long.bitCount(w.get(n));
            }
            return "flat{bits=" + (w == null ? 0 : (long) w.length() << 6) + ", set=" + set + ", other=" + other + "}";
        }
    }

    /**
     * Roaring bitmap over BIGINTs within 2^31 of the first value recorded; other values go to a hash set.
     * RoaringBitmap is not thread-safe: writers and the two rare whole-set reads lock the master copy, the per-row
     * test reads an immutable copy that is republished as the set grows.
     */
    private static final class Roaring extends PlaqueDistinctState {
        private final Hash other = new Hash();
        private static final long REPUBLISH_NANOS = 20_000_000L;
        private final RoaringBitmap master = new RoaringBitmap();
        private volatile RoaringBitmap published = new RoaringBitmap();
        private volatile boolean hasBase;
        private volatile long base;
        private int unpublished;
        private int size; // of master; asking the bitmap costs a pass over its containers
        private long publishedAt;

        /** The value's offset from base as an unsigned int held in a long, or -1 if it is not covered. */
        private long offset(byte[] b, int start, int len) {
            if (!hasBase || !isBigint(b, start, len)) {
                return -1;
            }
            long off = LongPointable.getLong(b, start + 1) - base;
            return off >= 0 && off <= 0xFFFFFFFFL ? off : -1;
        }

        @Override
        synchronized boolean record(byte[] b, int start, int len, boolean own) {
            if (!hasBase && isBigint(b, start, len)) {
                base = LongPointable.getLong(b, start + 1) - (1L << 31);
                hasBase = true;
            }
            long off = offset(b, start, len);
            if (off < 0 ? !other.record(b, start, len, false) : !master.checkedAdd((int) off)) {
                return false;
            }
            if (own) {
                noteNew(b, start, len);
            }
            if (off < 0) {
                return true;
            }
            size++;
            long now = System.nanoTime();
            if (++unpublished >= Math.max(1, size >> 6) || now - publishedAt >= REPUBLISH_NANOS) {
                published = master.clone();
                unpublished = 0;
                publishedAt = now;
            }
            return true;
        }

        @Override
        public boolean contains(byte[] b, int start, int len) {
            long off = offset(b, start, len);
            return off < 0 ? other.contains(b, start, len) : published.contains((int) off);
        }

        @Override
        public synchronized boolean containsExact(byte[] b, int start, int len) {
            long off = offset(b, start, len);
            return off < 0 ? other.contains(b, start, len) : master.contains((int) off);
        }

        @Override
        public synchronized boolean containsRange(long lo, long hi) {
            if (!hasBase || lo > hi || lo - base < 0 || hi - base > 0xFFFFFFFFL) {
                return false;
            }
            return master.contains(lo - base, hi - base + 1);
        }

        @Override
        public synchronized List<Object> values(int limit) {
            List<Object> out = other.values(limit);
            if (out == null || out.size() + master.getLongCardinality() > limit) {
                return null;
            }
            master.forEach((int v) -> out.add(base + (v & 0xFFFFFFFFL)));
            return out;
        }

        @Override
        synchronized void forEachBigint(java.util.function.LongConsumer action) {
            other.forEachBigint(action);
            master.forEach((int v) -> action.accept(base + (v & 0xFFFFFFFFL)));
        }

        @Override
        public synchronized String toString() {
            return "roaring{" + master.getLongCardinality() + ", base=" + base + ", other=" + other + "}";
        }
    }
}
