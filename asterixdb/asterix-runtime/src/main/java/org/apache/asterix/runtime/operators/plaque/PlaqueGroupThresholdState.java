package org.apache.asterix.runtime.operators.plaque;

import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.util.string.UTF8StringUtil;

/**
 * Best value per group for the PLAQUE GROUP BY MIN/MAX filter: one store per query and node, written by the
 * group-aware aggregate, read by the row filter (every row) and the page filter (every leaf).
 *
 * Two forms. Slots while every key is a whole number of one type, every best value has one number type
 * ({@link PlaqueGroupSlots}) or is a string ({@link PlaqueGroupStringSlots}), and the slots fit the memory limit;
 * otherwise a table of key bytes to best-value bytes.
 * The store starts as slots if the first key and value allow it and moves to the table when a later key or value
 * does not; the move keeps the bounds that fit the table's memory limit. The table, and the string slots, store
 * new groups only while within the memory limit; groups they hold keep their bounds and keep filtering. The store
 * never switches the filter off.
 *
 * A bound is always a value its group really has and it only gets better, so a reader that sees an older bound, or
 * misses one, drops fewer rows but never a wrong one.
 */
public class PlaqueGroupThresholdState {

    /** Default of {@code compiler.plaque.groupby.memory}, used until a creator passes the query's limit. */
    public static final long DEFAULT_MEMORY_LIMIT = 256L * 1024 * 1024;
    /** Estimated bytes per table entry besides key and value: map nodes, wrappers, the page filter's maps. */
    static final int TABLE_ENTRY_OVERHEAD = 96;
    private static final int FIRST_SLOTS = 1024;

    /** Results of {@link #test}. */
    public static final int DROP = 0;
    public static final int PASS_BETTER = 1;
    public static final int PASS_NO_BOUND = 2;

    private final boolean isMax;
    private final IBinaryComparator comparator;
    private volatile long memoryLimit = DEFAULT_MEMORY_LIMIT;

    // slot form: keyTag and valueTag are written before slots is published and do not change while it is set
    private volatile PlaqueGroupSlots slots;
    // slot form for string best values (valueTag is STRING); never set together with slots
    private volatile PlaqueGroupStringSlots stringSlots;
    private ATypeTag keyTag;
    private ATypeTag valueTag;

    // table form
    private volatile boolean table;
    private final ConcurrentHashMap<ByteArrayWrapper, byte[]> groupThresholds = new ConcurrentHashMap<>();
    private long tableBytes;
    // page filter view of the table: normalized key -> normalized best value
    private final ConcurrentHashMap<Long, Long> normalizedMap = new ConcurrentHashMap<>();
    private final Set<Long> poisonedNormalizedKeys = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<Long, ByteArrayWrapper> normalizedKeyOwners = new ConcurrentHashMap<>();
    // types of the table's keys and best values for the page filter; off once one has no stored form or two types
    private volatile ATypeTag pageFilterKeyType;
    private volatile ATypeTag pageFilterAggType;
    private volatile boolean pageFilterOff;

    private volatile boolean initialized;
    // a store handed out after the node's state of the query was dropped: keeps nothing, filters nothing
    private final boolean discard;

    // counters, printed by statsLine
    private final LongAdder updates = new LongAdder();
    private final LongAdder refusedOffers = new LongAdder();
    private final LongAdder pagesEvaluated = new LongAdder();
    private final LongAdder pagesMixed = new LongAdder();
    private final LongAdder pagesSkipped = new LongAdder();
    private final LongAdder pagesSkippedByRange = new LongAdder();
    private final LongAdder scanRowsTested = new LongAdder();
    private final LongAdder scanRowsDropped = new LongAdder();
    private final LongAdder scanTestDeclines = new LongAdder();
    private volatile String moveReason = "";

    public PlaqueGroupThresholdState(boolean isMax) {
        this(isMax, false);
    }

    private PlaqueGroupThresholdState(boolean isMax, boolean discard) {
        this.isMax = isMax;
        this.discard = discard;
        this.comparator =
                new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();
    }

    /** A store that keeps nothing: every row passes and every page is kept. */
    static PlaqueGroupThresholdState discarding(boolean isMax) {
        return new PlaqueGroupThresholdState(isMax, true);
    }

    /** Sets the query's memory limit (bytes); a value of 0 or less keeps the current one (default 256 MB). */
    public void setMemoryLimit(long limit) {
        if (limit > 0) {
            memoryLimit = limit;
        }
    }

    /**
     * Offers a group's new best value. Called by the group-aware aggregate when the MAX / MIN of a group improves in
     * its partition.
     */
    public void update(byte[] groupKey, int gStart, int gLen, byte[] aggValue, int aStart, int aLen)
            throws HyracksDataException {
        if (discard || isNullOrMissing(groupKey, gStart, gLen)) {
            return; // the null / missing group keeps no bound: its rows pass
        }
        updates.increment();
        if (!initialized) {
            initialized = true;
        }
        PlaqueGroupSlots s = slots;
        if (s != null && typeOf(groupKey, gStart, gLen) == keyTag && typeOf(aggValue, aStart, aLen) == valueTag) {
            int i = s.index(normalize(groupKey, gStart, gLen));
            if (i >= 0) {
                s.offer(i, normalize(aggValue, aStart, aLen));
                return;
            }
        }
        PlaqueGroupStringSlots ss = stringSlots;
        if (ss != null && typeOf(groupKey, gStart, gLen) == keyTag
                && typeOf(aggValue, aStart, aLen) == ATypeTag.STRING) {
            int i = ss.index(normalize(groupKey, gStart, gLen));
            if (i >= 0) {
                if (!ss.offer(i, aggValue, aStart, aLen, memoryLimit)) {
                    refusedOffers.increment(); // at the memory limit: stored groups keep their bounds
                }
                return;
            }
        }
        synchronized (this) {
            updateLocked(groupKey, gStart, gLen, aggValue, aStart, aLen);
        }
    }

    private void updateLocked(byte[] groupKey, int gStart, int gLen, byte[] aggValue, int aStart, int aLen)
            throws HyracksDataException {
        if (!table) {
            ATypeTag kTag = typeOf(groupKey, gStart, gLen);
            ATypeTag vTag = typeOf(aggValue, aStart, aLen);
            long key = normalize(groupKey, gStart, gLen);
            if (slots == null && stringSlots == null) {
                // first bound of the query
                boolean strings = vTag == ATypeTag.STRING;
                int first = (int) Math.min(FIRST_SLOTS, strings ? maxStringSlots() : maxSlots());
                if (!isWholeNumber(kTag) || normalizableType(groupKey, gStart, gLen) == null) {
                    moveToTable("key type " + kTag);
                } else if (strings && first >= 1) {
                    keyTag = kTag;
                    valueTag = vTag;
                    stringSlots = new PlaqueGroupStringSlots(clampBase(key, first), first, isMax);
                } else if (!strings && (!isSlotValue(vTag) || normalizableType(aggValue, aStart, aLen) == null)) {
                    moveToTable("value type " + vTag);
                } else if (first < 1) {
                    moveToTable("memory limit");
                } else {
                    keyTag = kTag;
                    valueTag = vTag;
                    slots = new PlaqueGroupSlots(clampBase(key, first), first, isMax, vTag == ATypeTag.DOUBLE);
                }
            } else if (kTag != keyTag) {
                moveToTable("second key type " + kTag);
            } else if (vTag != valueTag) {
                moveToTable("second value type " + vTag);
            } else if (slots != null ? slots.index(key) < 0 && !grow(key)
                    : stringSlots.index(key) < 0 && !growStrings(key)) {
                moveToTable("key range");
            }
            if (!table && slots != null) {
                PlaqueGroupSlots s = slots;
                s.offer(s.index(key), normalize(aggValue, aStart, aLen));
                return;
            }
            if (!table) {
                PlaqueGroupStringSlots ss = stringSlots;
                if (!ss.offer(ss.index(key), aggValue, aStart, aLen, memoryLimit)) {
                    refusedOffers.increment();
                }
                return;
            }
        }
        tableUpdate(groupKey, gStart, gLen, aggValue, aStart, aLen);
    }

    /** {@code lo}, or lower if {@code size} slots from {@code lo} would pass Long.MAX_VALUE. */
    private static long clampBase(long lo, int size) {
        return lo > Long.MAX_VALUE - (size - 1) ? Long.MAX_VALUE - (size - 1) : lo;
    }

    private long maxSlots() {
        // 8 bytes per bound, one bit per slot, and about one more bit per slot for the block summaries
        return Math.min(memoryLimit * 8 / 66, Integer.MAX_VALUE - 64);
    }

    private long maxStringSlots() {
        // a reference per slot and its share of the summaries; half the limit is left for the strings themselves
        return Math.min(memoryLimit / 18, Integer.MAX_VALUE - 64);
    }

    /** Widens the slot range to hold {@code key}; false if the range would exceed the memory limit. */
    private boolean grow(long key) {
        PlaqueGroupSlots old = slots;
        long[] range = grownRange(old.base, old.size, key, maxSlots());
        if (range == null) {
            return false;
        }
        PlaqueGroupSlots grown = new PlaqueGroupSlots(range[0], (int) range[1], isMax, valueTag == ATypeTag.DOUBLE);
        old.copyTo(grown);
        slots = grown;
        return true;
    }

    /** {@link #grow} for the string slots. */
    private boolean growStrings(long key) {
        PlaqueGroupStringSlots old = stringSlots;
        long[] range = grownRange(old.base, old.size, key, maxStringSlots());
        if (range == null) {
            return false;
        }
        PlaqueGroupStringSlots grown = new PlaqueGroupStringSlots(range[0], (int) range[1], isMax);
        old.copyTo(grown);
        stringSlots = grown;
        return true;
    }

    /** Base and size of a slot range widened to hold {@code key}, or null if it would exceed {@code max} slots. */
    private static long[] grownRange(long oldBase, int oldSize, long key, long max) {
        long lo = Math.min(oldBase, key);
        long hi = Math.max(oldBase + oldSize - 1, key);
        long needed = hi - lo + 1;
        if (needed <= 0 || needed > max) {
            return null; // overflowed or too wide
        }
        int size = (int) Math.min(Math.max(needed, 2L * oldSize), max);
        // the free slots go to the side the range grew towards
        long below = hi - size + 1;
        return new long[] { key < oldBase && below <= lo ? below : clampBase(lo, size), size };
    }

    /** Writes every slot's bound into the table and switches to it. Under the lock. */
    private void moveToTable(String reason) throws HyracksDataException {
        moveReason = reason;
        PlaqueGroupSlots s = slots;
        PlaqueGroupStringSlots ss = stringSlots;
        table = true;
        slots = null;
        stringSlots = null;
        for (int i = 0; s != null && i < s.size; i++) {
            if (s.has(i)) {
                byte[] k = encode(keyTag, s.base + i);
                byte[] v = encode(valueTag, s.bound(i));
                tableUpdate(k, 0, k.length, v, 0, v.length);
            }
        }
        for (int i = 0; ss != null && i < ss.size; i++) {
            byte[] v = ss.bound(i);
            if (v != null) {
                byte[] k = encode(keyTag, ss.base + i);
                tableUpdate(k, 0, k.length, v, 0, v.length);
            }
        }
    }

    private void tableUpdate(byte[] groupKey, int gStart, int gLen, byte[] aggValue, int aStart, int aLen)
            throws HyracksDataException {
        ByteArrayWrapper gk = new ByteArrayWrapper(groupKey, gStart, gLen);
        byte[] current = groupThresholds.get(gk);
        if (current == null) {
            long cost = gLen + aLen + TABLE_ENTRY_OVERHEAD;
            if (tableBytes + cost > memoryLimit) {
                refusedOffers.increment();
                return;
            }
            tableBytes += cost;
        } else {
            if (!comparable(typeOf(aggValue, aStart, aLen), typeOf(current, 0, current.length))) {
                return;
            }
            int cmp = comparator.compare(aggValue, aStart, aLen, current, 0, current.length);
            if (isMax ? cmp <= 0 : cmp >= 0) {
                return;
            }
            tableBytes += aLen - current.length;
        }
        groupThresholds.put(gk, Arrays.copyOfRange(aggValue, aStart, aStart + aLen));
        updateNormalizedMap(gk, groupKey, gStart, gLen, aggValue, aStart, aLen);
    }

    private void updateNormalizedMap(ByteArrayWrapper gk, byte[] groupKey, int gStart, int gLen, byte[] aggValue,
            int aStart, int aLen) {
        ATypeTag aggType = normalizableType(aggValue, aStart, aLen);
        ATypeTag keyType = normalizableType(groupKey, gStart, gLen);
        if (aggType == null || (pageFilterAggType != null && pageFilterAggType != aggType) || keyType == null
                || (pageFilterKeyType != null && pageFilterKeyType != keyType)) {
            pageFilterOff = true;
            return;
        }
        pageFilterAggType = aggType;
        pageFilterKeyType = keyType;
        long normGK = normalize(groupKey, gStart, gLen);
        long normThreshold = normalize(aggValue, aStart, aLen);

        if (!storedFormIdentifiesGroup(groupKey, gStart, gLen)) {
            poisonedNormalizedKeys.add(normGK);
            normalizedMap.remove(normGK);
            return;
        }
        ByteArrayWrapper existingOwner = normalizedKeyOwners.get(normGK);
        if (existingOwner != null && !existingOwner.equals(gk)) {
            // two keys with one stored form
            poisonedNormalizedKeys.add(normGK);
            normalizedMap.remove(normGK);
            return;
        }
        if (poisonedNormalizedKeys.contains(normGK)) {
            return;
        }
        normalizedKeyOwners.put(normGK, gk);
        normalizedMap.put(normGK, normThreshold);
    }

    /**
     * Whether a row may change its group's MAX / MIN: {@link #DROP} only if its group has a bound and the value is
     * not better than it; else {@link #PASS_BETTER} or {@link #PASS_NO_BOUND}. Used by the row filter.
     */
    public int test(byte[] groupKey, int gStart, int gLen, byte[] aggValue, int aStart, int aLen,
            IBinaryComparator threadLocalComparator) throws HyracksDataException {
        PlaqueGroupSlots s = slots;
        if (s != null) {
            if (typeOf(groupKey, gStart, gLen) != keyTag) {
                return PASS_NO_BOUND;
            }
            int i = s.index(normalize(groupKey, gStart, gLen));
            if (i < 0 || !s.has(i)) {
                return PASS_NO_BOUND;
            }
            if (typeOf(aggValue, aStart, aLen) != valueTag) {
                return PASS_BETTER; // not comparable as a stored form; the aggregate moves the store to the table
            }
            return s.better(normalize(aggValue, aStart, aLen), s.bound(i)) ? PASS_BETTER : DROP;
        }
        PlaqueGroupStringSlots ss = stringSlots;
        if (ss != null) {
            if (typeOf(groupKey, gStart, gLen) != keyTag) {
                return PASS_NO_BOUND;
            }
            int i = ss.index(normalize(groupKey, gStart, gLen));
            byte[] bound = i < 0 ? null : ss.bound(i);
            if (bound == null) {
                return PASS_NO_BOUND;
            }
            if (typeOf(aggValue, aStart, aLen) != ATypeTag.STRING) {
                return PASS_BETTER; // not comparable with a string; the aggregate moves the store to the table
            }
            return ss.better(aggValue, aStart, bound) ? PASS_BETTER : DROP;
        }
        if (!table) {
            return PASS_NO_BOUND;
        }
        byte[] threshold = groupThresholds.get(new ByteArrayWrapper(groupKey, gStart, gLen));
        if (threshold == null) {
            return PASS_NO_BOUND;
        }
        if (!comparable(typeOf(aggValue, aStart, aLen), typeOf(threshold, 0, threshold.length))) {
            return PASS_BETTER; // MAX / MIN of incompatible values is decided by the aggregate, not here
        }
        int cmp = threadLocalComparator.compare(aggValue, aStart, aLen, threshold, 0, threshold.length);
        // a value equal to the threshold of its group cannot change the MAX/MIN of that group
        return (isMax ? cmp > 0 : cmp < 0) ? PASS_BETTER : DROP;
    }

    /**
     * The normalized best value of the group whose key has this stored form, or null if there is none or the
     * stored form does not identify one group. Used by the page filter, which first checks
     * {@link #getPageFilterKeyType} and {@link #getPageFilterAggType}.
     */
    public Long getNormalizedThreshold(long normalizedGroupKey) {
        PlaqueGroupSlots s = slots;
        if (s != null) {
            int i = s.index(normalizedGroupKey);
            return i >= 0 && s.has(i) ? s.bound(i) : null;
        }
        if (!table || pageFilterOff || poisonedNormalizedKeys.contains(normalizedGroupKey)) {
            return null;
        }
        return normalizedMap.get(normalizedGroupKey);
    }

    /** The type of the keys the page filter may look up, or null when it must keep every leaf. */
    public ATypeTag getPageFilterKeyType() {
        if (slots != null) {
            return keyTag;
        }
        return table && !pageFilterOff ? pageFilterKeyType : null;
    }

    /** The type of the best values the page filter may compare, or null when it must keep every leaf. */
    public ATypeTag getPageFilterAggType() {
        if (slots != null) {
            return valueTag;
        }
        return table && !pageFilterOff ? pageFilterAggType : null;
    }

    public boolean isInitialized() {
        return initialized;
    }

    public boolean isMax() {
        return isMax;
    }

    /** "slots", "string-slots", "table", "empty" or "discard". */
    public String form() {
        return discard ? "discard"
                : slots != null ? "slots" : stringSlots != null ? "string-slots" : table ? "table" : "empty";
    }

    public long refusedOffers() {
        return refusedOffers.sum();
    }

    /**
     * The weakest bound (MAX: the lowest) over all groups whose keys lie in [loKey, hiKey], in normalized form, if
     * the store is in slot form, the range lies inside its slots and every key in it has a bound; else null. Never
     * stronger than the true weakest bound. Used by the page and file tests by key range.
     */
    public Long weakestInRange(long loKey, long hiKey) {
        PlaqueGroupSlots s = slots;
        if (s == null || loKey > hiKey) {
            return null;
        }
        int lo = s.index(loKey);
        int hi = s.index(hiKey);
        long[] out = new long[1];
        return lo < 0 || hi < 0 || !s.weakest(lo, hi, out) ? null : out[0];
    }

    /**
     * {@link #weakestInRange} for string best values: the weakest bound as a serialized string value (type tag, then
     * the string), if the store is in string slot form, the range lies inside its slots and every key in it has a
     * bound; else null. Used by the file test by key range.
     */
    public byte[] weakestStringInRange(long loKey, long hiKey) {
        PlaqueGroupStringSlots ss = stringSlots;
        if (ss == null || loKey > hiKey) {
            return null;
        }
        int lo = ss.index(loKey);
        int hi = ss.index(hiKey);
        return lo < 0 || hi < 0 ? null : ss.weakest(lo, hi);
    }

    /** Called by the page filter for every leaf it is asked about. */
    public void countPage(boolean mixed, boolean skipped) {
        pagesEvaluated.increment();
        if (mixed) {
            pagesMixed.increment();
            if (skipped) {
                pagesSkippedByRange.increment();
            }
        }
        if (skipped) {
            pagesSkipped.increment();
        }
    }

    /** A row test inside a scan that could not be used on a component (a column holds arrays there). */
    public void countScanTestDecline() {
        scanTestDeclines.increment();
    }

    /** Rows tested and dropped by a row test inside a scan (native or Iceberg). */
    public void countScanRows(long tested, long dropped) {
        scanRowsTested.add(tested);
        scanRowsDropped.add(dropped);
    }

    /** One line of counters, printed when the store is dropped. */
    public synchronized String statsLine() {
        PlaqueGroupSlots s = slots;
        PlaqueGroupStringSlots ss = stringSlots;
        int groups = s != null ? s.count() : ss != null ? ss.count() : groupThresholds.size();
        String range = s != null ? "[" + s.base + "," + (s.base + s.size - 1) + "]"
                : ss != null ? "[" + ss.base + "," + (ss.base + ss.size - 1) + "]" : "-";
        long bytes = s != null ? s.bytes() : ss != null ? ss.bytes() : tableBytes;
        return "form=" + form() + ", moveReason=" + (moveReason.isEmpty() ? "-" : moveReason) + ", slotsRange=" + range
                + ", groupsWithBound=" + groups + ", bytesUsed=" + bytes + ", memoryLimit=" + memoryLimit
                + ", refusedOffers=" + refusedOffers.sum() + ", updates=" + updates.sum() + ", pagesEvaluated="
                + pagesEvaluated.sum() + ", pagesMixed=" + pagesMixed.sum() + ", pagesSkipped=" + pagesSkipped.sum()
                + ", pagesSkippedByRange=" + pagesSkippedByRange.sum() + ", scanRowsTested=" + scanRowsTested.sum()
                + ", scanRowsDropped=" + scanRowsDropped.sum() + ", scanTestDeclines=" + scanTestDeclines.sum();
    }

    // ---- types and stored forms ----

    private static ATypeTag typeOf(byte[] data, int start, int len) {
        return len < 1 ? null : ATypeTag.VALUE_TYPE_MAPPING[data[start] & 0xFF];
    }

    private static boolean isNullOrMissing(byte[] data, int start, int len) {
        ATypeTag t = typeOf(data, start, len);
        return t == null || t == ATypeTag.NULL || t == ATypeTag.MISSING || t == ATypeTag.SYSTEM_NULL;
    }

    /** Whether two values can be ordered for MAX / MIN: same type, or both numbers. */
    private static boolean comparable(ATypeTag a, ATypeTag b) {
        return a == b || (isNumber(a) && isNumber(b));
    }

    private static boolean isNumber(ATypeTag t) {
        return isWholeNumber(t) || t == ATypeTag.DOUBLE || t == ATypeTag.FLOAT;
    }

    private static boolean isWholeNumber(ATypeTag t) {
        return t == ATypeTag.TINYINT || t == ATypeTag.SMALLINT || t == ATypeTag.INTEGER || t == ATypeTag.BIGINT;
    }

    private static boolean isSlotValue(ATypeTag t) {
        return isWholeNumber(t) || t == ATypeTag.DOUBLE;
    }

    /** The serialized value of type {@code tag} whose {@link #normalize} is {@code v}; inverse of normalize. */
    static byte[] encode(ATypeTag tag, long v) {
        int n;
        switch (tag) {
            case TINYINT:
                n = 1;
                break;
            case SMALLINT:
                n = 2;
                break;
            case INTEGER:
                n = 4;
                break;
            case BIGINT:
            case DOUBLE:
                n = 8;
                break;
            default:
                throw new IllegalArgumentException(String.valueOf(tag));
        }
        byte[] b = new byte[1 + n];
        b[0] = tag.serialize();
        for (int i = n; i >= 1; i--) {
            b[i] = (byte) v;
            v >>= 8;
        }
        return b;
    }

    /**
     * Whether a leaf whose stored min and max both equal the stored form of this group key holds only this group.
     * Not for a string: it is stored as its first 4 characters with the last bit dropped, so "Brand#11" and
     * "Brand#55" have the same stored form.
     */
    static boolean storedFormIdentifiesGroup(byte[] groupKey, int gStart, int gLen) {
        return gLen < 1 || ATypeTag.VALUE_TYPE_MAPPING[groupKey[gStart] & 0xFF] != ATypeTag.STRING;
    }

    /** The type of a value that {@link #normalize} turns into the stored min/max form, or null if it cannot. */
    static ATypeTag normalizableType(byte[] data, int start, int len) {
        if (len < 2) {
            return null;
        }
        ATypeTag typeTag = ATypeTag.VALUE_TYPE_MAPPING[data[start] & 0xFF];
        if (typeTag == null) {
            return null;
        }
        switch (typeTag) {
            case DOUBLE:
            case BIGINT:
                return len >= 9 ? typeTag : null;
            case INTEGER:
                return len >= 5 ? typeTag : null;
            case SMALLINT:
                return len >= 3 ? typeTag : null;
            case TINYINT:
            case STRING:
                return typeTag;
            default:
                return null;
        }
    }

    /**
     * Normalize AsterixDB typed bytes to a long matching the column filter normalization scheme.
     * Reuses the same logic as PlaqueColumnFilterEvaluator.normalizeThreshold().
     */
    public static long normalize(byte[] data, int start, int len) {
        if (len < 2) {
            return Long.MIN_VALUE;
        }
        ATypeTag typeTag = ATypeTag.VALUE_TYPE_MAPPING[data[start] & 0xFF];
        if (typeTag == null) {
            return Long.MIN_VALUE;
        }
        switch (typeTag) {
            case DOUBLE:
                if (len < 9) {
                    return Long.MIN_VALUE;
                }
                long bits = 0;
                for (int i = start + 1; i <= start + 8; i++) {
                    bits = (bits << 8) | (data[i] & 0xFF);
                }
                return Double.doubleToLongBits(Double.longBitsToDouble(bits));
            case BIGINT:
                if (len < 9) {
                    return Long.MIN_VALUE;
                }
                long val = 0;
                for (int i = start + 1; i <= start + 8; i++) {
                    val = (val << 8) | (data[i] & 0xFF);
                }
                return val;
            case INTEGER:
                if (len < 5) {
                    return Long.MIN_VALUE;
                }
                int intVal = 0;
                for (int i = start + 1; i <= start + 4; i++) {
                    intVal = (intVal << 8) | (data[i] & 0xFF);
                }
                return intVal;
            case SMALLINT:
                if (len < 3) {
                    return Long.MIN_VALUE;
                }
                return (short) (((data[start + 1] & 0xFF) << 8) | (data[start + 2] & 0xFF));
            case TINYINT:
                if (len < 2) {
                    return Long.MIN_VALUE;
                }
                return data[start + 1];
            case STRING:
                // Normalize first 4 chars to match zone map normalization in StringColumnFilterWriter
                long nk = 0;
                int strOffset = start + 1; // skip type tag
                int utfLen = UTF8StringUtil.getUTFLength(data, strOffset);
                strOffset += UTF8StringUtil.getNumBytesToStoreLength(utfLen);
                int strEnd = start + len;
                for (int i = 0; i < 4; i++) {
                    nk <<= 16;
                    if (strOffset < strEnd) {
                        nk += UTF8StringUtil.charAt(data, strOffset) & 0xFFFF;
                        strOffset += UTF8StringUtil.charSize(data, strOffset);
                    }
                }
                return nk >>> 1;
            default:
                return Long.MIN_VALUE;
        }
    }

    // ---- ByteArrayWrapper ----

    /**
     * Wraps a byte[] range with proper equals()/hashCode() for use as HashMap keys.
     */
    public static final class ByteArrayWrapper {
        private final byte[] data;
        private final int hashCode;

        public ByteArrayWrapper(byte[] source, int start, int len) {
            this.data = new byte[len];
            System.arraycopy(source, start, this.data, 0, len);
            this.hashCode = Arrays.hashCode(this.data);
        }

        public byte[] getBytes() {
            return data;
        }

        public int getLength() {
            return data.length;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o)
                return true;
            if (!(o instanceof ByteArrayWrapper))
                return false;
            return Arrays.equals(data, ((ByteArrayWrapper) o).data);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }
}
