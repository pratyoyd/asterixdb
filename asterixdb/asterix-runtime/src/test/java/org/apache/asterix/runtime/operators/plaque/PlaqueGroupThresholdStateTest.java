/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.asterix.runtime.operators.plaque;

import static org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState.DROP;
import static org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState.PASS_BETTER;
import static org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState.PASS_NO_BOUND;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.junit.Assert;
import org.junit.Test;

public class PlaqueGroupThresholdStateTest {

    private static final IBinaryComparator CMP =
            new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();

    // ---- slots ----

    @Test
    public void slotsKeepABoundPerGroup() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(7), big(100));
        update(s, big(8), big(5));
        Assert.assertEquals("slots", s.form());
        Assert.assertEquals(DROP, test(s, big(7), big(100))); // equal
        Assert.assertEquals(DROP, test(s, big(7), big(99)));
        Assert.assertEquals(PASS_BETTER, test(s, big(7), big(101)));
        Assert.assertEquals(PASS_BETTER, test(s, big(8), big(6)));
        Assert.assertEquals(PASS_NO_BOUND, test(s, big(9), big(-1000))); // in range, no bound
        Assert.assertEquals(PASS_NO_BOUND, test(s, big(1_000_000), big(-1000))); // out of range
        update(s, big(7), big(50)); // not better: bound stays
        Assert.assertEquals(DROP, test(s, big(7), big(99)));
    }

    @Test
    public void slotsMin() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(false);
        update(s, big(1), big(-5));
        Assert.assertEquals(DROP, test(s, big(1), big(-5)));
        Assert.assertEquals(DROP, test(s, big(1), big(3)));
        Assert.assertEquals(PASS_BETTER, test(s, big(1), big(-6)));
    }

    /** An unwritten slot holds 0, which is above every negative MAX: it must never be used. */
    @Test
    public void emptySlotIsNotZero() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(10), big(-50));
        Assert.assertEquals(PASS_NO_BOUND, test(s, big(11), big(-60)));
        Assert.assertNull(s.getNormalizedThreshold(11));
    }

    @Test
    public void rangeGrowsBothWaysAndKeepsBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        Map<Long, Long> ref = new HashMap<>();
        long[] keys = { 500, 499, 2000, -3000, 1_000_000, -1_000_000, 0, 7 };
        long v = 1;
        for (long k : keys) {
            update(s, big(k), big(v));
            ref.put(k, v++);
        }
        Assert.assertEquals("slots", s.form());
        check(s, ref);
    }

    @Test
    public void doublesInTheSqlOrder() throws Exception {
        Random r = new Random(1);
        double[] specials = { -0.0, 0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, -1.5, 1e300 };
        for (boolean isMax : new boolean[] { true, false }) {
            for (int t = 0; t < 2000; t++) {
                double a = t < 49 ? specials[t % 7] : r.nextGaussian() * 100;
                double b = t < 49 ? specials[t / 7] : r.nextGaussian() * 100;
                PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(isMax);
                update(s, big(1), dbl(a));
                int c = CMP.compare(dbl(b), 0, 9, dbl(a), 0, 9);
                int expected = (isMax ? c > 0 : c < 0) ? PASS_BETTER : DROP;
                Assert.assertEquals(a + " vs " + b, expected, test(s, big(1), dbl(b)));
            }
        }
    }

    @Test
    public void otherKeyWidthsUseSlots() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, integer(3), big(10));
        Assert.assertEquals("slots", s.form());
        Assert.assertEquals(DROP, test(s, integer(3), big(10)));
        // a BIGINT 3 is another type: passes, not looked up in INTEGER 3's slot
        Assert.assertEquals(PASS_NO_BOUND, test(s, big(3), big(1)));
    }

    // ---- moves to the table ----

    @Test
    public void stringKeyStartsInTheTable() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, str("AIR"), big(10));
        Assert.assertEquals("table", s.form());
        Assert.assertEquals(DROP, test(s, str("AIR"), big(9)));
        Assert.assertEquals(PASS_BETTER, test(s, str("AIR"), big(11)));
        Assert.assertEquals(PASS_NO_BOUND, test(s, str("RAIL"), big(1)));
    }

    @Test
    public void stringValueStartsInStringSlots() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(1), str("m"));
        Assert.assertEquals("string-slots", s.form());
        Assert.assertEquals(DROP, test(s, big(1), str("a")));
    }

    @Test
    public void secondKeyTypeMovesAndKeepsBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        Map<Long, Long> ref = fill(s, 300, 7);
        update(s, integer(5), big(1));
        Assert.assertEquals("table", s.form());
        check(s, ref);
        Assert.assertEquals(DROP, test(s, integer(5), big(1)));
    }

    @Test
    public void secondValueTypeMovesAndKeepsBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        Map<Long, Long> ref = fill(s, 300, 8);
        update(s, big(1_000_000_000L), dbl(2.5));
        Assert.assertEquals("table", s.form());
        check(s, ref);
    }

    @Test
    public void wideRangeMovesAndKeepsBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        s.setMemoryLimit(1_000_000); // about 123,000 slots
        Map<Long, Long> ref = fill(s, 300, 9);
        update(s, big(Long.MAX_VALUE), big(1));
        ref.put(Long.MAX_VALUE, 1L);
        update(s, big(Long.MIN_VALUE), big(2));
        ref.put(Long.MIN_VALUE, 2L);
        Assert.assertEquals("table", s.form());
        check(s, ref);
    }

    @Test
    public void tableAtTheLimitKeepsStoredGroups() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        s.setMemoryLimit(10 * (PlaqueGroupThresholdState.TABLE_ENTRY_OVERHEAD + 20));
        for (int i = 0; i < 100; i++) {
            update(s, str("group" + i), big(i));
        }
        Assert.assertEquals("table", s.form());
        Assert.assertTrue(s.refusedOffers() > 0);
        Assert.assertEquals(DROP, test(s, str("group0"), big(0)));
        update(s, str("group0"), big(500)); // stored groups still tighten
        Assert.assertEquals(DROP, test(s, str("group0"), big(499)));
        Assert.assertEquals(PASS_NO_BOUND, test(s, str("group99"), big(-1)));
    }

    /** Keys at the ends of the BIGINT range: no overflow of the slot range, every bound kept (review B1). */
    @Test
    public void keysNearTheEndsOfTheRange() throws Exception {
        for (long[] keys : new long[][] { { Long.MAX_VALUE - 10, Long.MAX_VALUE - 2000, Long.MAX_VALUE },
                { Long.MIN_VALUE + 10, Long.MIN_VALUE, Long.MIN_VALUE + 5000 } }) {
            PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
            Map<Long, Long> ref = new HashMap<>();
            long v = 1;
            for (long k : keys) {
                update(s, big(k), big(v));
                ref.put(k, v++);
            }
            Assert.assertEquals("slots", s.form());
            check(s, ref);
        }
    }

    /** The null / missing group keeps no bound and does not move the store to the table (review D1). */
    @Test
    public void nullKeyKeepsNoBound() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        byte[] nul = { ATypeTag.SERIALIZED_NULL_TYPE_TAG };
        byte[] missing = { ATypeTag.SERIALIZED_MISSING_TYPE_TAG };
        update(s, nul, big(100));
        update(s, big(1), big(100));
        update(s, missing, big(100));
        Assert.assertEquals("slots", s.form());
        Assert.assertEquals(PASS_NO_BOUND, test(s, nul, big(1)));
        Assert.assertEquals(PASS_NO_BOUND, test(s, missing, big(1)));
        Assert.assertEquals(DROP, test(s, big(1), big(1)));
    }

    /** In the table, a value that cannot be ordered against the bound passes (review B4). */
    @Test
    public void incomparableValuePassesInTheTable() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, str("g"), big(100));
        Assert.assertEquals(PASS_BETTER, test(s, str("g"), str("abc")));
        Assert.assertEquals(DROP, test(s, str("g"), dbl(99.5))); // numbers of another type still compare
        update(s, str("g"), str("zzz")); // not stored over a number
        Assert.assertEquals(DROP, test(s, str("g"), big(100)));
    }

    // ---- weakest bound over a key range ----

    /** Against a brute force: random keys with gaps, both directions, ranges inside and across blocks. */
    @Test
    public void weakestInRangeMatchesBruteForce() throws Exception {
        for (boolean isMax : new boolean[] { true, false }) {
            Random r = new Random(isMax ? 5 : 6);
            PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(isMax);
            Map<Long, Long> ref = new HashMap<>();
            for (int i = 0; i < 200_000; i++) {
                long k = 1 + r.nextInt(20_000);
                if (k % 997 == 0) {
                    continue; // a few keys never get a bound
                }
                long v = r.nextInt(1_000_000) - 500_000;
                update(s, big(k), big(v));
                ref.merge(k, v, isMax ? Math::max : Math::min);
            }
            for (int q = 0; q < 3000; q++) {
                long lo = 1 + r.nextInt(20_000);
                long hi = lo + (q % 3 == 0 ? r.nextInt(10) : q % 3 == 1 ? r.nextInt(300) : r.nextInt(20_000));
                Long expected = null;
                for (long k = lo; k <= hi; k++) {
                    Long b = ref.get(k);
                    if (b == null) {
                        expected = null;
                        break;
                    }
                    expected = expected == null ? b : isMax ? Math.min(expected, b) : Math.max(expected, b);
                }
                Assert.assertEquals(lo + ".." + hi, expected, s.weakestInRange(lo, hi));
            }
        }
    }

    @Test
    public void weakestInRangeOfDoubles() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        for (int k = 0; k < 200; k++) {
            update(s, big(k), dbl(k == 77 ? -3.5 : k));
        }
        Assert.assertEquals(Long.valueOf(Double.doubleToLongBits(-3.5)), s.weakestInRange(0, 199));
        Assert.assertEquals(Long.valueOf(Double.doubleToLongBits(78.0)), s.weakestInRange(78, 199));
        Assert.assertNull(s.weakestInRange(0, 200)); // key 200 has no bound
    }

    @Test
    public void noWeakestFromTheTable() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, str("a"), big(1));
        Assert.assertNull(s.weakestInRange(0, 10));
    }

    /**
     * Writers keep raising bounds; a reader asks for the weakest bound over ranges meanwhile. What it gets must never
     * be stronger than the true weakest bound at the end (bounds only rise), and at the end it must be exact.
     */
    @Test
    public void weakestInRangeUnderConcurrentWriters() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        int keys = 10_000;
        for (int k = 0; k < keys; k++) {
            update(s, big(k), big(0)); // every key has a bound from the start
        }
        AtomicReference<Throwable> failure = new AtomicReference<>();
        long[][] seen = new long[4][];
        Thread[] writers = new Thread[4];
        for (int w = 0; w < writers.length; w++) {
            long seed = w;
            writers[w] = new Thread(() -> {
                Random r = new Random(seed);
                try {
                    for (int i = 0; i < 300_000; i++) {
                        update(s, big(r.nextInt(keys)), big(r.nextInt(1_000_000)));
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
        }
        long[] observed = new long[1000];
        Thread reader = new Thread(() -> {
            for (int i = 0; i < observed.length; i++) {
                Long w = s.weakestInRange(0, keys - 1);
                observed[i] = w == null ? Long.MIN_VALUE : w;
            }
        });
        for (Thread t : writers) {
            t.start();
        }
        reader.start();
        for (Thread t : writers) {
            t.join();
        }
        reader.join();
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        long trueWeakest = Long.MAX_VALUE;
        for (int k = 0; k < keys; k++) {
            // the exact bound of k: the largest value with DROP and the next one passing
            long lo = 0, hi = 1_000_000;
            while (lo < hi) {
                long mid = (lo + hi + 1) / 2;
                if (test(s, big(k), big(mid)) == DROP) {
                    lo = mid;
                } else {
                    hi = mid - 1;
                }
            }
            trueWeakest = Math.min(trueWeakest, lo);
        }
        for (long o : observed) {
            Assert.assertTrue(o + " > " + trueWeakest, o <= trueWeakest);
        }
        Assert.assertEquals(Long.valueOf(trueWeakest), s.weakestInRange(0, keys - 1));
    }

    /**
     * Many writers on few slots (much contention on the block summaries): once they stop, the weakest bound over the
     * whole range must be exact, not a value left behind by a refresh that raced with a write (review B2).
     */
    @Test
    public void blockSummariesCatchUpUnderContention() throws Exception {
        for (int trial = 0; trial < 100; trial++) {
            PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
            int keys = 256;
            Thread[] writers = new Thread[4];
            AtomicReference<Throwable> failure = new AtomicReference<>();
            long[][] best = new long[writers.length][keys];
            for (int w = 0; w < writers.length; w++) {
                int me = w;
                long seed = 1000L * trial + w;
                writers[w] = new Thread(() -> {
                    Random r = new Random(seed);
                    try {
                        for (int k = 0; k < keys; k++) {
                            best[me][k] = Long.MIN_VALUE;
                        }
                        for (int i = 0; i < 20_000; i++) {
                            int k = r.nextInt(keys);
                            long v = i + r.nextInt(50); // rising, so the weakest keeps moving
                            best[me][k] = Math.max(best[me][k], v);
                            update(s, big(k), big(v));
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                });
            }
            for (Thread t : writers) {
                t.start();
            }
            for (Thread t : writers) {
                t.join();
            }
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
            // a raced first write may leave a slot below the true MAX (safe); compare with the slots' own bounds
            long weakest = Long.MAX_VALUE;
            for (int k = 0; k < keys; k++) {
                long lo = Long.MIN_VALUE / 2, hi = 1_000_000;
                while (lo < hi) {
                    long mid = lo + (hi - lo + 1) / 2;
                    if (test(s, big(k), big(mid)) == DROP) {
                        lo = mid;
                    } else {
                        hi = mid - 1;
                    }
                }
                weakest = Math.min(weakest, lo);
            }
            Assert.assertEquals("trial " + trial, Long.valueOf(weakest), s.weakestInRange(0, keys - 1));
        }
    }

    // ---- page filter lookups ----

    @Test
    public void pageLookupFromSlots() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(42), dbl(3.5));
        Assert.assertEquals(ATypeTag.BIGINT, s.getPageFilterKeyType());
        Assert.assertEquals(ATypeTag.DOUBLE, s.getPageFilterAggType());
        Assert.assertEquals(Long.valueOf(Double.doubleToLongBits(3.5)), s.getNormalizedThreshold(42));
        Assert.assertNull(s.getNormalizedThreshold(43));
    }

    @Test
    public void stringKeysNeverReachThePageFilter() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, str("AIR"), big(1));
        byte[] k = str("AIR");
        Assert.assertNull(s.getNormalizedThreshold(PlaqueGroupThresholdState.normalize(k, 0, k.length)));
    }

    @Test
    public void encodeIsTheInverseOfNormalize() {
        long[] values = { 0, 1, -1, 127, -128, 32767, -32768, Integer.MAX_VALUE, Integer.MIN_VALUE };
        for (ATypeTag t : new ATypeTag[] { ATypeTag.TINYINT, ATypeTag.SMALLINT, ATypeTag.INTEGER, ATypeTag.BIGINT }) {
            for (long v : values) {
                byte[] b = PlaqueGroupThresholdState.encode(t, v);
                long fits = t == ATypeTag.TINYINT ? (byte) v
                        : t == ATypeTag.SMALLINT ? (short) v : t == ATypeTag.INTEGER ? (int) v : v;
                Assert.assertEquals(fits, PlaqueGroupThresholdState.normalize(b, 0, b.length));
            }
        }
        byte[] b = PlaqueGroupThresholdState.encode(ATypeTag.DOUBLE, Double.doubleToLongBits(-2.25));
        Assert.assertArrayEquals(dbl(-2.25), b);
    }

    // ---- several writers ----

    /**
     * 4 writers offer random values to random groups, with ranges that make the slots grow and, in one run, a move
     * to the table. A reader checks meanwhile that no value better than everything written for its group is dropped;
     * at the end every bound is the true MAX.
     */
    @Test
    public void concurrentWritersNeverLoseCorrectness() throws Exception {
        for (boolean move : new boolean[] { false, true }) {
            PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
            ConcurrentHashMap<Long, Long> truth = new ConcurrentHashMap<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread[] writers = new Thread[4];
            for (int w = 0; w < writers.length; w++) {
                long seed = w;
                writers[w] = new Thread(() -> {
                    Random r = new Random(seed);
                    try {
                        for (int i = 0; i < 200_000; i++) {
                            long k = r.nextInt(50_000) - 25_000;
                            long v = r.nextInt(1_000_000) - 500_000;
                            truth.merge(k, v, Math::max); // before the store, so the truth is never behind it
                            update(s, big(k), big(v));
                            if (move && i == 100_000 && seed == 0) {
                                update(s, str("x"), big(0));
                            }
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                });
            }
            Thread reader = new Thread(() -> {
                Random r = new Random(99);
                try {
                    for (int i = 0; i < 400_000; i++) {
                        long k = r.nextInt(50_000) - 25_000;
                        Long max = truth.get(k);
                        long v = max == null ? Long.MIN_VALUE + 1 : max + 1;
                        if (test(s, big(k), big(v)) == DROP && truth.get(k) != null && truth.get(k) < v) {
                            throw new AssertionError("dropped " + v + " of group " + k);
                        }
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
            for (Thread t : writers) {
                t.start();
            }
            reader.start();
            for (Thread t : writers) {
                t.join();
            }
            reader.join();
            if (failure.get() != null) {
                throw new AssertionError(failure.get());
            }
            // a write that loses a race during growth or the move may leave a group weaker or without a bound (safe);
            // what must hold: nothing better than a group's MAX is dropped, and almost every group has a bound
            int withBound = 0;
            for (Map.Entry<Long, Long> e : truth.entrySet()) {
                long k = e.getKey();
                long max = e.getValue();
                Assert.assertNotEquals(DROP, test(s, big(k), big(max + 1)));
                if (test(s, big(k), big(max)) != PASS_NO_BOUND) {
                    withBound++;
                }
            }
            Assert.assertTrue(withBound + " of " + truth.size(), withBound > 0.99 * truth.size());
        }
    }

    // ---- helpers ----

    /** Random bounds for keys 0..n-1 in slot form; returns the true MAX per key. */
    private static Map<Long, Long> fill(PlaqueGroupThresholdState s, int n, long seed) throws Exception {
        Random r = new Random(seed);
        Map<Long, Long> ref = new HashMap<>();
        for (int i = 0; i < 20 * n; i++) {
            long k = r.nextInt(n);
            long v = r.nextInt(100_000) - 50_000;
            update(s, big(k), big(v));
            ref.merge(k, v, Math::max);
        }
        Assert.assertEquals("slots", s.form());
        return ref;
    }

    /** Every bound in {@code ref} (MAX) is in the store: its value is dropped, one above passes. */
    private static void check(PlaqueGroupThresholdState s, Map<Long, Long> ref) throws Exception {
        for (Map.Entry<Long, Long> e : ref.entrySet()) {
            Assert.assertEquals("key " + e.getKey(), DROP, test(s, big(e.getKey()), big(e.getValue())));
            Assert.assertEquals("key " + e.getKey(), PASS_BETTER, test(s, big(e.getKey()), big(e.getValue() + 1)));
        }
    }

    private static void update(PlaqueGroupThresholdState s, byte[] k, byte[] v) throws Exception {
        s.update(k, 0, k.length, v, 0, v.length);
    }

    private static int test(PlaqueGroupThresholdState s, byte[] k, byte[] v) throws Exception {
        return s.test(k, 0, k.length, v, 0, v.length,
                new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator());
    }

    static byte[] big(long n) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(n).array();
    }

    static byte[] integer(int n) {
        return ByteBuffer.allocate(5).put(ATypeTag.SERIALIZED_INT32_TYPE_TAG).putInt(n).array();
    }

    static byte[] dbl(double d) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG).putDouble(d).array();
    }

    static byte[] str(String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.US_ASCII);
        return ByteBuffer.allocate(2 + utf8.length).put(ATypeTag.SERIALIZED_STRING_TYPE_TAG).put((byte) utf8.length)
                .put(utf8).array();
    }
}
