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
import static org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdStateTest.big;
import static org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdStateTest.dbl;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.junit.Assert;
import org.junit.Test;

/** The per-group bound store with whole-number keys and string best values (string slot form). */
public class PlaqueGroupStringSlotsTest {

    @Test
    public void keepsABoundPerGroup() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(7), str("1995-03-10"));
        update(s, big(8), str("1992-01-02"));
        Assert.assertEquals("string-slots", s.form());
        Assert.assertEquals(DROP, test(s, big(7), str("1995-03-10"))); // equal
        Assert.assertEquals(DROP, test(s, big(7), str("1995-03-09")));
        Assert.assertEquals(DROP, test(s, big(7), str("1995-03"))); // a prefix is lower
        Assert.assertEquals(PASS_BETTER, test(s, big(7), str("1995-03-11")));
        Assert.assertEquals(PASS_BETTER, test(s, big(8), str("1992-01-03")));
        Assert.assertEquals(PASS_NO_BOUND, test(s, big(9), str(""))); // in range, no bound
        Assert.assertEquals(PASS_NO_BOUND, test(s, big(1_000_000), str(""))); // out of range
        update(s, big(7), str("1990-01-01")); // not better: bound stays
        Assert.assertEquals(DROP, test(s, big(7), str("1995-03-09")));
        update(s, big(7), str("1998-12-01")); // better
        Assert.assertEquals(DROP, test(s, big(7), str("1995-03-11")));
    }

    @Test
    public void min() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(false);
        update(s, big(1), str("m"));
        Assert.assertEquals(DROP, test(s, big(1), str("m")));
        Assert.assertEquals(DROP, test(s, big(1), str("z")));
        Assert.assertEquals(PASS_BETTER, test(s, big(1), str("a")));
        Assert.assertEquals(PASS_BETTER, test(s, big(1), str("")));
    }

    /** AsterixDB orders an emoji (two units from U+D83D) below a full-width letter (U+FF21); the store must too. */
    @Test
    public void ordersStringsAsAsterixDoes() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(false);
        update(s, big(1), str("ＡＢＣ"));
        Assert.assertEquals(PASS_BETTER, test(s, big(1), str("😀 Movie")));
        Assert.assertEquals(DROP, test(s, big(1), str("ＡＢＣＤ")));
        byte[] a = str("😀 Movie");
        byte[] b = str("ＡＢＣ");
        Assert.assertTrue(new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY)
                .createBinaryComparator().compare(a, 0, a.length, b, 0, b.length) < 0);
    }

    @Test
    public void rangeGrowsBothWaysAndKeepsBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        long[] keys = { 500, 499, 2000, -3000, 1_000_000, -1_000_000, 0, 7 };
        for (long k : keys) {
            update(s, big(k), str("v" + (k + 2_000_000)));
        }
        Assert.assertEquals("string-slots", s.form());
        for (long k : keys) {
            Assert.assertEquals(DROP, test(s, big(k), str("v" + (k + 2_000_000))));
            Assert.assertEquals(PASS_BETTER, test(s, big(k), str("v" + (k + 2_000_001))));
        }
    }

    @Test
    public void weakestInRangeMatchesBruteForce() throws Exception {
        for (boolean isMax : new boolean[] { true, false }) {
            Random r = new Random(isMax ? 5 : 6);
            PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(isMax);
            Map<Long, String> ref = new HashMap<>();
            for (int i = 0; i < 200_000; i++) {
                long k = 1 + r.nextInt(20_000);
                if (k % 997 == 0) {
                    continue; // a few keys never get a bound
                }
                String v = word(r);
                update(s, big(k), str(v));
                ref.merge(k, v, (x, y) -> (x.compareTo(y) > 0) == isMax ? x : y);
            }
            Assert.assertEquals("string-slots", s.form());
            for (int q = 0; q < 3000; q++) {
                long lo = 1 + r.nextInt(20_000);
                long hi = lo + (q % 3 == 0 ? r.nextInt(10) : q % 3 == 1 ? r.nextInt(300) : r.nextInt(20_000));
                String expected = null;
                for (long k = lo; k <= hi; k++) {
                    String b = ref.get(k);
                    if (b == null) {
                        expected = null;
                        break;
                    }
                    expected = expected == null || (b.compareTo(expected) < 0) == isMax ? b : expected;
                }
                byte[] got = s.weakestStringInRange(lo, hi);
                Assert.assertEquals(lo + ".." + hi, expected, got == null ? null : text(got));
            }
        }
    }

    /**
     * Writers keep raising bounds; a reader asks for the weakest bound over the whole range meanwhile. What it gets
     * must never be stronger than the true weakest bound at the end, and at the end it must be exact.
     */
    @Test
    public void weakestInRangeUnderConcurrentWriters() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        int keys = 10_000;
        for (int k = 0; k < keys; k++) {
            update(s, big(k), str("000000")); // every key has a bound from the start
        }
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread[] writers = new Thread[4];
        String[][] best = new String[writers.length][keys];
        for (int w = 0; w < writers.length; w++) {
            int id = w;
            writers[w] = new Thread(() -> {
                Random r = new Random(id);
                try {
                    for (int i = 0; i < 300_000; i++) {
                        int k = r.nextInt(keys);
                        String v = String.format("%06d", r.nextInt(1_000_000));
                        update(s, big(k), str(v));
                        if (best[id][k] == null || v.compareTo(best[id][k]) > 0) {
                            best[id][k] = v;
                        }
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
        }
        String[] observed = new String[1000];
        Thread reader = new Thread(() -> {
            for (int i = 0; i < observed.length; i++) {
                byte[] w = s.weakestStringInRange(0, keys - 1);
                observed[i] = w == null ? null : text(w);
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
        String trueWeakest = null;
        for (int k = 0; k < keys; k++) {
            String b = "000000";
            for (String[] w : best) {
                b = w[k] != null && w[k].compareTo(b) > 0 ? w[k] : b;
            }
            Assert.assertEquals(DROP, test(s, big(k), str(b)));
            trueWeakest = trueWeakest == null || b.compareTo(trueWeakest) < 0 ? b : trueWeakest;
        }
        for (String o : observed) {
            Assert.assertNotNull(o);
            Assert.assertTrue(o + " > " + trueWeakest, o.compareTo(trueWeakest) <= 0);
        }
        Assert.assertEquals(trueWeakest, text(s.weakestStringInRange(0, keys - 1)));
    }

    @Test
    public void noStringAnswerFromOtherForms() throws Exception {
        PlaqueGroupThresholdState numbers = new PlaqueGroupThresholdState(true);
        update(numbers, big(1), big(5));
        Assert.assertNull(numbers.weakestStringInRange(1, 1));
        PlaqueGroupThresholdState table = new PlaqueGroupThresholdState(true);
        update(table, str("a"), str("b"));
        Assert.assertEquals("table", table.form());
        Assert.assertNull(table.weakestStringInRange(0, 10));
        PlaqueGroupThresholdState strings = new PlaqueGroupThresholdState(true);
        update(strings, big(1), str("b"));
        Assert.assertNull(strings.weakestInRange(1, 1)); // the number answer is for number slots only
        Assert.assertNull(strings.weakestStringInRange(1, 2)); // key 2 has no bound
        Assert.assertNull(strings.weakestStringInRange(2, 1));
    }

    /** Native leaf skipping must stay off for string best values: the store shows it no stored form. */
    @Test
    public void nativePageFilterSeesNothing() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(1), str("b"));
        Assert.assertNull(s.getPageFilterKeyType());
        Assert.assertNull(s.getPageFilterAggType());
        Assert.assertNull(s.getNormalizedThreshold(1));
    }

    @Test
    public void secondValueTypeMovesToTheTableAndKeepsBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(1), str("m"));
        update(s, big(2), str("q"));
        Assert.assertEquals(PASS_BETTER, test(s, big(1), dbl(1.0))); // not comparable: left to the aggregate
        update(s, big(3), dbl(2.5));
        Assert.assertEquals("table", s.form());
        Assert.assertEquals(DROP, test(s, big(1), str("a")));
        Assert.assertEquals(PASS_BETTER, test(s, big(2), str("r")));
        Assert.assertEquals(DROP, test(s, big(3), dbl(2.0)));
    }

    @Test
    public void secondKeyTypeMovesToTheTableAndKeepsBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        update(s, big(1), str("m"));
        update(s, str("k"), str("q"));
        Assert.assertEquals("table", s.form());
        Assert.assertEquals(DROP, test(s, big(1), str("a")));
        Assert.assertEquals(DROP, test(s, str("k"), str("p")));
    }

    /** At the memory limit the store moves to the table; groups it could keep still filter, the others pass. */
    @Test
    public void atTheMemoryLimitStoredGroupsKeepTheirBounds() throws Exception {
        PlaqueGroupThresholdState s = new PlaqueGroupThresholdState(true);
        s.setMemoryLimit(64 * 1024);
        char[] long100 = new char[100];
        Arrays.fill(long100, 'x');
        String v = new String(long100);
        for (int k = 0; k < 2000; k++) {
            update(s, big(k), str(v));
        }
        Assert.assertEquals("string-slots", s.form());
        // a stored bound costs 102 + 16 bytes on top of the slots themselves, so somewhat under 64 KB / 118 = 555
        // groups fit
        int dropped = 0;
        boolean refusedSeen = false;
        for (int k = 0; k < 2000; k++) {
            int t = test(s, big(k), str("a"));
            Assert.assertTrue(t == DROP || t == PASS_NO_BOUND);
            // groups are stored in arrival order: once one is refused, every later one is
            Assert.assertFalse("a group after a refused one is stored", refusedSeen && t == DROP);
            refusedSeen |= t == PASS_NO_BOUND;
            dropped += t == DROP ? 1 : 0;
        }
        Assert.assertTrue("stored " + dropped, dropped > 400 && dropped < 555);
        Assert.assertEquals(2000 - dropped, s.refusedOffers());
        // a stored group still takes a better bound that needs no more bytes
        update(s, big(0), str(v.replace('x', 'y')));
        Assert.assertEquals(DROP, test(s, big(0), str(v.substring(0, 99) + "z")));
        Assert.assertEquals(PASS_BETTER, test(s, big(0), str(v.replace('x', 'z'))));
    }

    @Test
    public void slotsCountTheirBytes() {
        PlaqueGroupStringSlots slots = new PlaqueGroupStringSlots(0, 128, true);
        long empty = slots.bytes();
        byte[] a = str("abc");
        slots.offer(3, a, 0, a.length);
        Assert.assertEquals(empty + a.length + PlaqueGroupStringSlots.BOUND_OVERHEAD, slots.bytes());
        byte[] b = str("abcdef");
        slots.offer(3, b, 0, b.length);
        Assert.assertEquals(empty + b.length + PlaqueGroupStringSlots.BOUND_OVERHEAD, slots.bytes());
        Assert.assertEquals(1, slots.count());
        Assert.assertNull(slots.weakest(0, 127));
        Assert.assertArrayEquals(b, slots.weakest(3, 3));
    }

    private static String word(Random r) {
        char[] c = new char[1 + r.nextInt(12)];
        for (int i = 0; i < c.length; i++) {
            c[i] = (char) ('a' + r.nextInt(6));
        }
        return new String(c);
    }

    private static void update(PlaqueGroupThresholdState s, byte[] k, byte[] v) throws Exception {
        s.update(k, 0, k.length, v, 0, v.length);
    }

    private static int test(PlaqueGroupThresholdState s, byte[] k, byte[] v) throws Exception {
        return s.test(k, 0, k.length, v, 0, v.length,
                new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator());
    }

    /** A serialized string value: type tag, then the string as AsterixDB writes it. */
    static byte[] str(String s) {
        byte[] utf8 = UTF8StringUtil.writeStringToBytes(s);
        byte[] b = new byte[1 + utf8.length];
        b[0] = ATypeTag.SERIALIZED_STRING_TYPE_TAG;
        System.arraycopy(utf8, 0, b, 1, utf8.length);
        return b;
    }

    private static String text(byte[] serialized) {
        return UTF8StringUtil.toString(new StringBuilder(), serialized, 1).toString();
    }
}
