package org.apache.asterix.runtime.operators.plaque;

import static org.apache.asterix.runtime.operators.plaque.PlaqueKeyHashTest.bigint;

import org.junit.Assert;
import org.junit.Test;

/** What a join adds to a {@link PlaqueDistinctState} that holds dead join keys. */
public class PlaqueDeadKeySetTest {

    private static long[] bloomOf(long... keys) {
        long[] bits = new long[64];
        for (long k : keys) {
            byte[] b = bigint(k);
            long h = PlaqueKeyHash.hash(b, 0, b.length);
            PlaqueDistinctState.bloomSet(bits, h);
            PlaqueDistinctState.bloomSet(bits, PlaqueKeyHash.second(h));
        }
        return bits;
    }

    private static boolean drops(PlaqueDistinctState s, long key) {
        byte[] b = bigint(key);
        return s.drops(b, 0, b.length);
    }

    private static void add(PlaqueDistinctState s, long key) {
        byte[] b = bigint(key);
        s.add(b, 0, b.length);
    }

    @Test
    public void plainSetDropsOnlyRecordedValues() {
        for (String kind : new String[] { "hash", "flat", "roaring" }) {
            PlaqueDistinctState s = PlaqueDistinctState.create(kind);
            s.initRange(0, 1000);
            add(s, 9);
            Assert.assertTrue(kind, drops(s, 9));
            Assert.assertFalse(kind, drops(s, 12));
            Assert.assertFalse(kind, s.dropsRange(9, 12));
            Assert.assertFalse(kind, s.allDead());
        }
    }

    /** A key is dropped for having no partner only when the filters of all copies of the join are there. */
    @Test
    public void bloomFilterNeedsEveryPart() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setBloomPart(0, 2, bloomOf(7, 9), false);
        Assert.assertFalse(drops(s, 5));
        s.setBloomPart(1, 2, bloomOf(12), false);
        Assert.assertTrue(drops(s, 5));
        Assert.assertFalse(drops(s, 7));
        Assert.assertFalse(drops(s, 12));
    }

    /** A copy whose keys could not be hashed sends an empty part; the filter then never drops. */
    @Test
    public void emptyPartSwitchesTheFilterOff() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setBloomPart(0, 2, bloomOf(7), false);
        s.setBloomPart(1, 2, new long[0], false);
        Assert.assertFalse(drops(s, 5));
    }

    @Test
    public void allDeadNeedsEveryCopy() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setPartDone(1, 2, false);
        Assert.assertFalse(s.allDead());
        Assert.assertFalse(drops(s, 5));
        s.setPartDone(0, 2, false);
        Assert.assertTrue(s.allDead());
        Assert.assertTrue(drops(s, 5));
        Assert.assertTrue(s.dropsRange(1, 1_000_000));
    }

    /**
     * Left outer join under a DISTINCT: a row without partner is needed once, for the NULL it puts into the answer.
     * Until one has been output nothing is dropped for having no partner and the join is not over.
     */
    @Test
    public void gateHoldsBackFilterAndStop() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setBloomPart(0, 1, bloomOf(7), true);
        s.setPartDone(0, 1, true);
        add(s, 9);
        Assert.assertFalse(drops(s, 5));
        Assert.assertFalse(s.allDead());
        Assert.assertTrue("a dead key is dropped whatever the gate", drops(s, 9));
        s.setUnmatchedSeen();
        Assert.assertTrue(s.allDead());
        Assert.assertTrue(drops(s, 5));
    }

    /** At the key limit new keys are refused: their rows are kept, nothing wrong is dropped. */
    @Test
    public void keyLimitRefusesNewKeys() {
        for (String kind : new String[] { "hash", "roaring" }) {
            PlaqueDistinctState s = PlaqueDistinctState.create(kind);
            s.setKeyLimit(2);
            add(s, 1);
            add(s, 2);
            add(s, 3);
            Assert.assertTrue(kind, drops(s, 1));
            Assert.assertTrue(kind, drops(s, 2));
            Assert.assertFalse(kind, drops(s, 3));
            Assert.assertEquals(kind, 1, s.refused.sum());
            Assert.assertEquals(kind, 2, s.version());
        }
    }

    /** Parts of different power-of-two sizes are folded onto the smallest. */
    @Test
    public void bloomPartsOfDifferentSizesAreFolded() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        long[] small = new long[2];
        long[] large = new long[8];
        byte[] seven = PlaqueKeyHashTest.bigint(7);
        byte[] nine = PlaqueKeyHashTest.bigint(9);
        for (byte[] k : new byte[][] { seven }) {
            long h = PlaqueKeyHash.hash(k, 0, k.length);
            PlaqueDistinctState.bloomSet(small, h);
            PlaqueDistinctState.bloomSet(small, PlaqueKeyHash.second(h));
        }
        long h = PlaqueKeyHash.hash(nine, 0, nine.length);
        PlaqueDistinctState.bloomSet(large, h);
        PlaqueDistinctState.bloomSet(large, PlaqueKeyHash.second(h));
        s.setBloomPart(0, 2, small, false);
        s.setBloomPart(1, 2, large, false);
        Assert.assertFalse(s.drops(seven, 0, seven.length));
        Assert.assertFalse(s.drops(nine, 0, nine.length));
        int dropped = 0;
        for (long k = 100; k < 200; k++) {
            byte[] b = PlaqueKeyHashTest.bigint(k);
            if (s.drops(b, 0, b.length)) {
                dropped++;
            }
        }
        Assert.assertTrue("dropped: " + dropped, dropped > 80);
    }

    /** Whatever the sizes and the order of arrival, no key of any part is dropped. */
    @Test
    public void mergedBloomFilterKeepsEveryKey() {
        java.util.Random rnd = new java.util.Random(7);
        int[][] sizes = { { 1, 16, 4 }, { 64, 1, 8 }, { 8, 8, 8 }, { 2, 32, 32 } };
        for (int[] words : sizes) {
            PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
            java.util.List<byte[]> keys = new java.util.ArrayList<>();
            for (int part = 0; part < words.length; part++) {
                long[] bits = new long[words[part]];
                for (int i = 0; i < 20; i++) {
                    byte[] k = PlaqueKeyHashTest.bigint(rnd.nextLong());
                    keys.add(k);
                    long h = PlaqueKeyHash.hash(k, 0, k.length);
                    PlaqueDistinctState.bloomSet(bits, h);
                    PlaqueDistinctState.bloomSet(bits, PlaqueKeyHash.second(h));
                }
                s.setBloomPart(part, words.length, bits, false);
            }
            for (byte[] k : keys) {
                Assert.assertFalse(s.drops(k, 0, k.length));
            }
        }
    }

    /** A part whose length is not a multiple of the smallest leaves the filter off. */
    @Test
    public void bloomPartsThatDoNotFoldSwitchTheFilterOff() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setBloomPart(0, 2, new long[2], false);
        s.setBloomPart(1, 2, new long[3], false);
        byte[] five = PlaqueKeyHashTest.bigint(5);
        Assert.assertFalse(s.drops(five, 0, five.length));
    }

    @Test
    public void addIfRoomIsFalseAtTheLimit() {
        for (String kind : new String[] { "hash", "flat", "roaring" }) {
            PlaqueDistinctState s = PlaqueDistinctState.create(kind);
            s.setKeyLimit(1);
            byte[] one = PlaqueKeyHashTest.bigint(1);
            byte[] two = PlaqueKeyHashTest.bigint(2);
            Assert.assertTrue(kind, s.addIfRoom(one, 0, one.length));
            Assert.assertFalse(kind, s.addIfRoom(one, 0, one.length));
            Assert.assertFalse(kind, s.addIfRoom(two, 0, two.length));
            // key 1 is in the set: offering it again is not a refusal
            Assert.assertEquals(kind, 1, s.refused.sum());
        }
    }

    /** The tuple filter leaves its test out only for a join's dead keys whose scan tests the rows itself. */
    @Test
    public void testedInScanNeedsDeadKeysAndAScanRowTest() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        Assert.assertFalse(s.testedInScan());
        s.setScanTestsRows();
        Assert.assertFalse(s.testedInScan());
        s.setDeadKeys();
        Assert.assertTrue(s.testedInScan());
        PlaqueDistinctState t = PlaqueDistinctState.create("roaring");
        t.setDeadKeys();
        Assert.assertFalse(t.testedInScan());
    }

    /** No range announced: the keys go to the hash part, which answers for an empty set and after an add. */
    @Test
    public void setWithoutRangeFindsKeysAfterBeingEmpty() {
        for (String kind : new String[] { "hash", "roaring" }) {
            PlaqueDistinctState s = PlaqueDistinctState.create(kind);
            Assert.assertFalse(kind, drops(s, 9));
            add(s, 9);
            Assert.assertTrue(kind, drops(s, 9));
            Assert.assertFalse(kind, drops(s, 12));
        }
    }

    private static org.roaringbitmap.longlong.Roaring64NavigableMap keys(long... keys) {
        org.roaringbitmap.longlong.Roaring64NavigableMap m = PlaqueDistinctState.newKeys();
        for (long k : keys) {
            m.addLong(k);
        }
        return m;
    }

    /** A range is dropped when no build key in it is alive: a key the build side never had counts as dead. */
    @Test
    public void rangeWithoutAliveKeyIsDropped() {
        for (String kind : new String[] { "hash", "flat", "roaring" }) {
            PlaqueDistinctState s = PlaqueDistinctState.create(kind);
            s.initRange(0, 1000);
            s.setKeysPart(0, 2, keys(1, 5), false);
            Assert.assertFalse(kind + ": one copy's keys are missing", s.dropsRange(2, 4));
            Assert.assertEquals(kind, -1, s.aliveKeys());
            s.setKeysPart(1, 2, keys(40), false);
            Assert.assertEquals(kind, 3, s.aliveKeys());
            Assert.assertTrue(kind, s.dropsRange(2, 4));
            Assert.assertTrue(kind, s.dropsRange(6, 39));
            Assert.assertFalse(kind, s.dropsRange(1, 4));
            Assert.assertFalse(kind, s.dropsRange(5, 5));
            Assert.assertFalse(kind, s.dropsRange(6, 40));
            add(s, 5);
            Assert.assertTrue(kind, s.dropsRange(2, 39));
            Assert.assertFalse(kind, s.dropsRange(1, 39));
            Assert.assertEquals(kind, 2, s.aliveKeys());
        }
    }

    /** Keys that died before the last copy's keys arrived are not alive either. */
    @Test
    public void keysDeadBeforeTheLastPartAreNotAlive() {
        for (String kind : new String[] { "hash", "flat", "roaring" }) {
            PlaqueDistinctState s = PlaqueDistinctState.create(kind);
            s.initRange(0, 1000);
            add(s, 5);
            s.setKeysPart(0, 1, keys(1, 5, 40), false);
            Assert.assertTrue(kind, s.dropsRange(2, 39));
            Assert.assertEquals(kind, 2, s.aliveKeys());
        }
    }

    /** A copy with a key that is not a BIGINT reports no keys: ranges are then judged as before. */
    @Test
    public void copyWithoutKeysSwitchesAliveKeysOff() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setKeysPart(0, 2, keys(1), false);
        s.setKeysPart(1, 2, null, false);
        Assert.assertFalse(s.dropsRange(2, 4));
        Assert.assertEquals(-1, s.aliveKeys());
        Assert.assertNull(s.aliveValues(0, 100, 10));
        Assert.assertTrue(s.joinStateString(), s.joinStateString().contains("aliveKeys=off"));
    }

    /** Left outer join under a DISTINCT: no range is dropped for lack of a partner before the gate opens. */
    @Test
    public void gateHoldsBackAliveKeys() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setKeysPart(0, 1, keys(1, 40), true);
        Assert.assertFalse(s.dropsRange(2, 39));
        s.setUnmatchedSeen();
        Assert.assertTrue(s.dropsRange(2, 39));
    }

    /** A dead key that the set refuses at its key limit still leaves the alive keys. */
    @Test
    public void refusedDeadKeyIsNotAlive() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setKeyLimit(1);
        s.setKeysPart(0, 1, keys(1, 5, 40), false);
        add(s, 1);
        add(s, 5);
        Assert.assertFalse("the set did not take key 5", drops(s, 5));
        Assert.assertTrue(s.dropsRange(0, 39));
        byte[] forty = bigint(40);
        Assert.assertFalse(s.addIfRoom(forty, 0, forty.length));
        Assert.assertEquals(0, s.aliveKeys());
        Assert.assertTrue(s.dropsRange(Long.MIN_VALUE, Long.MAX_VALUE));
    }

    @Test
    public void aliveKeysFollowTheOrderOfNegativeAndLargeKeys() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setKeysPart(0, 1, keys(-10, 3, Long.MAX_VALUE, Long.MIN_VALUE), false);
        Assert.assertTrue(s.dropsRange(-9, 2));
        Assert.assertFalse(s.dropsRange(-10, 2));
        Assert.assertTrue(s.dropsRange(Long.MIN_VALUE + 1, -11));
        Assert.assertFalse(s.dropsRange(Long.MIN_VALUE, -11));
        Assert.assertTrue(s.dropsRange(4, Long.MAX_VALUE - 1));
        Assert.assertFalse(s.dropsRange(4, Long.MAX_VALUE));
        Assert.assertFalse("an empty range says nothing", s.dropsRange(5, 4));
    }

    /** A dead key learned on another node leaves the alive keys as well. */
    @Test
    public void deadKeyFromAnotherNodeIsNotAlive() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setKeysPart(0, 1, keys(1, 5, 40), false);
        PlaqueDistinctState.Delta d = new PlaqueDistinctState.Delta();
        d.longs.addLong(5);
        s.merge(d);
        Assert.assertTrue(s.dropsRange(2, 39));
    }

    @Test
    public void aliveValuesOnlyUpToTheLimit() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        Assert.assertNull("not known yet", s.aliveValues(-10, 100, 10));
        s.setKeysPart(0, 1, keys(-1, 5, 40, 900), false);
        Assert.assertNull(s.aliveValues(-10, 100, 2));
        Assert.assertEquals(java.util.Arrays.<Object> asList(-1L, 5L, 40L), s.aliveValues(-10, 100, 3));
        Assert.assertEquals(java.util.Arrays.<Object> asList(5L, 40L), s.aliveValues(0, 40, 3));
        add(s, 5);
        Assert.assertEquals(java.util.Arrays.<Object> asList(-1L, 40L), s.aliveValues(-10, 100, 2));
        Assert.assertTrue(s.aliveValues(41, 899, 2).isEmpty());
        Assert.assertEquals(java.util.Arrays.<Object> asList(-1L, 40L, 900L),
                s.aliveValues(Long.MIN_VALUE, Long.MAX_VALUE, 3));
    }

    /** A copy's keys that arrive a second time change nothing: a key that died in between stays dead. */
    @Test
    public void repeatedPartDoesNotBringADeadKeyBack() {
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        s.setKeysPart(0, 1, keys(1, 5, 40), false);
        add(s, 5);
        s.setKeysPart(0, 1, keys(1, 5, 40), false);
        Assert.assertTrue(s.dropsRange(2, 39));
        Assert.assertEquals(2, s.aliveKeys());
    }

    /** Dead keys recorded while the alive keys are published: afterwards none of them is alive, every other is. */
    @Test
    public void keysRecordedDuringPublicationAreNotAlive() throws Exception {
        for (int round = 0; round < 20; round++) {
            PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
            org.roaringbitmap.longlong.Roaring64NavigableMap all = PlaqueDistinctState.newKeys();
            for (long k = 0; k < 20_000; k++) {
                all.addLong(k);
            }
            Thread adder = new Thread(() -> {
                for (long k = 0; k < 20_000; k += 2) {
                    add(s, k);
                }
            });
            adder.start();
            s.setKeysPart(0, 1, all, false);
            adder.join();
            Assert.assertEquals(10_000, s.aliveKeys());
            Assert.assertTrue(s.dropsRange(4, 4));
            Assert.assertFalse(s.dropsRange(5, 5));
        }
    }

    /** The message that carries a copy's keys to another node survives serialization, negative keys included. */
    @Test
    public void keysMessageRoundTrip() throws Exception {
        org.apache.asterix.runtime.message.PlaqueHelperUpdateMessage m =
                new org.apache.asterix.runtime.message.PlaqueHelperUpdateMessage(
                        new org.apache.hyracks.api.job.JobId(1), "h", "roaring", "nc1",
                        org.apache.asterix.runtime.message.PlaqueHelperUpdateMessage.KEYS, 0, 1, false, null,
                        keys(-7, 3, 1L << 40));
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(bytes)) {
            out.writeObject(m);
        }
        Object copy;
        try (java.io.ObjectInputStream in =
                new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
            copy = in.readObject();
        }
        PlaqueDistinctState s = PlaqueDistinctState.create("roaring");
        ((org.apache.asterix.runtime.message.PlaqueHelperUpdateMessage) copy).apply(s);
        Assert.assertEquals(3, s.aliveKeys());
        Assert.assertTrue(s.dropsRange(-6, 2));
        Assert.assertFalse(s.dropsRange(-7, 2));
        Assert.assertTrue(s.dropsRange(4, (1L << 40) - 1));
    }
}
