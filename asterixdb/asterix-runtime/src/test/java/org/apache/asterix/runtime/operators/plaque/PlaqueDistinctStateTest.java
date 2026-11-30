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

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.asterix.om.types.ATypeTag;
import org.apache.hyracks.data.std.primitive.LongPointable;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * The contract of a seen-set: a value is reported as seen only if it was added. Reporting an unseen value as seen
 * would lose a row of the answer; the opposite only lets a duplicate through.
 */
@RunWith(Parameterized.class)
public class PlaqueDistinctStateTest {

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> kinds() {
        return Arrays.asList(new Object[][] { { PlaqueDistinctState.HASH }, { PlaqueDistinctState.FLAT },
                { PlaqueDistinctState.ROARING } });
    }

    private final String kind;

    public PlaqueDistinctStateTest(String kind) {
        this.kind = kind;
    }

    /** A new seen-set; the flat one is told the range [min, max] as the scan would. */
    private PlaqueDistinctState set(long min, long max) {
        PlaqueDistinctState s = PlaqueDistinctState.create(kind);
        s.initRange(min, max);
        return s;
    }

    static byte[] bigint(long v) {
        byte[] b = new byte[9];
        b[0] = ATypeTag.SERIALIZED_INT64_TYPE_TAG;
        LongPointable.setLong(b, 1, v);
        return b;
    }

    static byte[] string(String v) {
        byte[] utf8 = UTF8StringUtil.writeStringToBytes(v);
        byte[] b = new byte[utf8.length + 1];
        b[0] = ATypeTag.SERIALIZED_STRING_TYPE_TAG;
        System.arraycopy(utf8, 0, b, 1, utf8.length);
        return b;
    }

    private static byte[] dbl(double v) {
        byte[] b = bigint(Double.doubleToLongBits(v));
        b[0] = ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG;
        return b;
    }

    private static boolean add(PlaqueDistinctState s, byte[] b) {
        return s.add(b, 0, b.length);
    }

    private static boolean contains(PlaqueDistinctState s, byte[] b) {
        return s.contains(b, 0, b.length);
    }

    @Test
    public void aValueIsNewOnceAndADuplicateAfterwards() {
        PlaqueDistinctState s = set(-10, 10);
        for (byte[] v : Arrays.asList(bigint(5), bigint(-3), bigint(0), string("MAIL"), string(""), dbl(0.5))) {
            Assert.assertFalse(contains(s, v));
            Assert.assertTrue(add(s, v));
            Assert.assertFalse(add(s, v));
            Assert.assertTrue(contains(s, v));
        }
        Assert.assertFalse(contains(s, bigint(4)));
        Assert.assertFalse(contains(s, string("AIR")));
    }

    @Test
    public void aValueInsideALargerBufferIsReadAtItsOffset() {
        PlaqueDistinctState s = set(0, 100);
        byte[] v = bigint(42);
        byte[] buf = new byte[20];
        System.arraycopy(v, 0, buf, 7, v.length);
        Assert.assertTrue(s.add(buf, 7, v.length));
        Assert.assertTrue(contains(s, v));
        Assert.assertFalse(add(s, v));
    }

    @Test
    public void aBigintAndAStringAndADoubleWithTheSameBitsAreDifferentValues() {
        PlaqueDistinctState s = set(0, 100);
        Assert.assertTrue(add(s, bigint(7)));
        byte[] asDouble = bigint(7);
        asDouble[0] = ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG;
        Assert.assertFalse(contains(s, asDouble));
        Assert.assertTrue(add(s, asDouble));
    }

    @Test
    public void noValueIsSeenThatWasNotAdded() {
        PlaqueDistinctState s = set(0, 400_000);
        for (long v = 0; v < 400_000; v += 2) {
            Assert.assertTrue(add(s, bigint(v)));
        }
        for (long v = 1; v < 400_000; v += 2) {
            Assert.assertFalse(contains(s, bigint(v)));
        }
        for (long v = 0; v < 400_000; v += 2) {
            Assert.assertFalse(add(s, bigint(v)));
        }
    }

    @Test
    public void extremeBigintsAreKeptApart() {
        long[] values = { 0, 1, -1, Long.MAX_VALUE, Long.MIN_VALUE, Integer.MAX_VALUE, Integer.MIN_VALUE, 1L << 31,
                1L << 32, -(1L << 32), (1L << 32) + 1, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1 };
        // the roaring set places its window around the first value it sees: try each value as the first
        for (int first = 0; first < values.length; first++) {
            PlaqueDistinctState s = set(-5, 5);
            HashSet<Long> added = new HashSet<>();
            for (int i = 0; i < values.length; i++) {
                long v = values[(first + i) % values.length];
                for (long other : values) {
                    Assert.assertEquals(added.contains(other), contains(s, bigint(other)));
                }
                Assert.assertTrue(add(s, bigint(v)));
                Assert.assertFalse(add(s, bigint(v)));
                added.add(v);
            }
        }
    }

    @Test
    public void aRangeIsSeenOnlyWhenEveryValueInItIs() {
        PlaqueDistinctState s = set(0, 1000);
        Assert.assertFalse(s.containsRange(10, 20));
        for (long v = 10; v <= 20; v++) {
            add(s, bigint(v));
        }
        // the hash set answers for a single value only
        boolean ranges = !kind.equals(PlaqueDistinctState.HASH);
        Assert.assertEquals(ranges, s.containsRange(10, 20));
        Assert.assertEquals(ranges, s.containsRange(12, 13));
        Assert.assertTrue(s.containsRange(15, 15));
        Assert.assertFalse(s.containsRange(10, 21));
        Assert.assertFalse(s.containsRange(9, 20));
        Assert.assertFalse(s.containsRange(21, 21));
        Assert.assertFalse(s.containsRange(20, 10));
        add(s, bigint(21));
        Assert.assertEquals(ranges, s.containsRange(10, 21));
    }

    @Test
    public void aRangeIsNotSeenWhenOnlyItsEndsAre() {
        PlaqueDistinctState s = set(0, 1000);
        add(s, bigint(100));
        add(s, bigint(200));
        Assert.assertFalse(s.containsRange(100, 200));
    }

    @Test
    public void valuesOutsideTheAnnouncedRangeAreStillExact() {
        PlaqueDistinctState s = set(0, 100);
        for (long v : new long[] { -1, 101, 5_000_000_000L }) {
            Assert.assertFalse(contains(s, bigint(v)));
            Assert.assertTrue(add(s, bigint(v)));
            Assert.assertFalse(add(s, bigint(v)));
            Assert.assertTrue(contains(s, bigint(v)));
        }
        Assert.assertFalse(contains(s, bigint(50)));
    }

    @Test
    public void aRangeTooWideForTheFlatBitmapStillWorks() {
        PlaqueDistinctState s = set(0, 16_000_000); // one value more than the flat bitmap takes
        Assert.assertTrue(add(s, bigint(9)));
        Assert.assertFalse(add(s, bigint(9)));
        Assert.assertTrue(contains(s, bigint(9)));
        Assert.assertFalse(contains(s, bigint(8)));
    }

    @Test
    public void valuesAreListedUpToTheLimit() {
        PlaqueDistinctState s = set(0, 100);
        Assert.assertEquals(0, s.values(10).size());
        add(s, bigint(3));
        add(s, bigint(1));
        add(s, bigint(2));
        add(s, bigint(2));
        Assert.assertEquals(new HashSet<Object>(Arrays.asList(1L, 2L, 3L)), new HashSet<>(s.values(3)));
        Assert.assertEquals(3, s.values(3).size());
        Assert.assertNull(s.values(2));
    }

    @Test
    public void stringsAreListedAndOtherTypesAreNot() {
        PlaqueDistinctState s = set(0, 100);
        add(s, string("AIR"));
        add(s, string("MAIL"));
        Assert.assertEquals(new HashSet<Object>(Arrays.asList("AIR", "MAIL")), new HashSet<>(s.values(10)));
        add(s, dbl(0.5));
        Assert.assertNull(s.values(10));
    }

    @Test
    public void ownValuesAreHandedOutOnceAndReceivedValuesNever() {
        PlaqueDistinctState s = set(0, 100);
        add(s, bigint(50));
        Assert.assertNull("nothing is kept before trackNew", s.takeDelta());

        s.trackNew();
        add(s, bigint(1));
        add(s, bigint(2));
        add(s, bigint(2));
        add(s, bigint(50));
        add(s, string("x"));
        PlaqueDistinctState.Delta d = s.takeDelta();
        Assert.assertEquals(2, d.longs.getLongCardinality());
        Assert.assertTrue(d.longs.contains(1) && d.longs.contains(2));
        Assert.assertEquals(1, d.others.size());
        Assert.assertArrayEquals(string("x"), d.others.get(0));
        Assert.assertNull(s.takeDelta());

        PlaqueDistinctState.Delta received = new PlaqueDistinctState.Delta();
        received.longs.addLong(7);
        received.longs.addLong(1);
        received.others.add(string("y"));
        s.merge(received);
        Assert.assertTrue(contains(s, bigint(7)));
        Assert.assertTrue(contains(s, string("y")));
        Assert.assertFalse(add(s, bigint(7)));
        Assert.assertFalse(add(s, string("y")));
        Assert.assertNull("received values are not sent on", s.takeDelta());
    }

    @Test
    public void aDeltaReachesAnotherSetOfTheSameKind() {
        PlaqueDistinctState a = set(-10, 10);
        PlaqueDistinctState b = set(-10, 10);
        a.trackNew();
        for (long v : new long[] { -10, 0, 10, Long.MIN_VALUE, Long.MAX_VALUE }) {
            add(a, bigint(v));
        }
        add(a, string("s"));
        b.merge(a.takeDelta());
        for (long v : new long[] { -10, 0, 10, Long.MIN_VALUE, Long.MAX_VALUE }) {
            Assert.assertTrue(contains(b, bigint(v)));
        }
        Assert.assertTrue(contains(b, string("s")));
        Assert.assertFalse(contains(b, bigint(1)));
    }

    @Test
    public void concurrentAddsReportEachValueNewExactlyOnce() throws Exception {
        final int n = 100_000;
        PlaqueDistinctState s = set(0, n);
        AtomicLong news = new AtomicLong();
        Thread[] threads = new Thread[4];
        for (int t = 0; t < threads.length; t++) {
            threads[t] = new Thread(() -> {
                long mine = 0;
                for (long v = 0; v < n; v++) {
                    if (add(s, bigint(v))) {
                        mine++;
                    }
                }
                news.addAndGet(mine);
            });
            threads[t].start();
        }
        for (Thread t : threads) {
            t.join();
        }
        Assert.assertEquals(n, news.get());
        List<Object> none = s.values(n - 1);
        Assert.assertNull(none);
        Assert.assertEquals(n, s.values(n).size());
    }

    @Test
    public void theHashSetStopsRecordingAtItsCapWithoutCallingAnythingSeen() {
        if (!kind.equals(PlaqueDistinctState.HASH)) {
            return;
        }
        PlaqueDistinctState s = set(0, 0);
        for (long v = 0; v < 1_000_000; v++) {
            Assert.assertTrue(add(s, bigint(v)));
        }
        Assert.assertTrue(add(s, bigint(1_000_000)));
        Assert.assertTrue("past the cap a value stays new", add(s, bigint(1_000_000)));
        Assert.assertFalse(contains(s, bigint(1_000_000)));
        Assert.assertFalse(add(s, bigint(999_999)));
    }
}
