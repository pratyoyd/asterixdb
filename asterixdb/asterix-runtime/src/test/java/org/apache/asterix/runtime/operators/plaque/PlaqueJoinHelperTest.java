package org.apache.asterix.runtime.operators.plaque;

import static org.apache.asterix.runtime.operators.plaque.PlaqueKeyHashTest.bigint;
import static org.apache.asterix.runtime.operators.plaque.PlaqueKeyHashTest.string;
import static org.apache.asterix.runtime.operators.plaque.PlaqueKeyHashTest.tagged;

import java.nio.ByteBuffer;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.operators.plaque.PlaqueJoinHelperFactory.Config;
import org.apache.asterix.runtime.operators.plaque.PlaqueJoinHelperFactory.Helper;
import org.apache.hyracks.api.comm.IFrameTupleAccessor;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.junit.Assert;
import org.junit.Test;

/** The join side of the helper structure, on R rows (key, a) and S rows (key). */
public class PlaqueJoinHelperTest {

    private static final byte[] NULL = { ATypeTag.SERIALIZED_NULL_TYPE_TAG };
    private final IBinaryComparator cmp =
            new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();

    /** One row; only what the helper reads of an accessor is implemented. */
    private static final class Row implements IFrameTupleAccessor {
        private final ByteBuffer buffer;
        private final int[] starts;

        Row(byte[]... fields) {
            int n = 0;
            starts = new int[fields.length + 1];
            for (int i = 0; i < fields.length; i++) {
                starts[i] = n;
                n += fields[i].length;
            }
            starts[fields.length] = n;
            buffer = ByteBuffer.allocate(n);
            for (byte[] f : fields) {
                buffer.put(f);
            }
        }

        @Override
        public int getAbsoluteFieldStartOffset(int tupleIndex, int fIdx) {
            return starts[fIdx];
        }

        @Override
        public int getFieldLength(int tupleIndex, int fIdx) {
            return starts[fIdx + 1] - starts[fIdx];
        }

        @Override
        public ByteBuffer getBuffer() {
            return buffer;
        }

        @Override
        public int getFieldCount() {
            return starts.length - 1;
        }

        @Override
        public int getFieldSlotsLength() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getFieldEndOffset(int tupleIndex, int fIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getFieldStartOffset(int tupleIndex, int fIdx) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getTupleLength(int tupleIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getTupleEndOffset(int tupleIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getTupleStartOffset(int tupleIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getTupleCount() {
            return 1;
        }

        @Override
        public void reset(ByteBuffer buffer) {
            throw new UnsupportedOperationException();
        }
    }

    private static Row r(long key, long a) {
        return new Row(bigint(key), bigint(a));
    }

    private static Row r(long key, String a) {
        return new Row(bigint(key), a == null ? NULL : string(a));
    }

    private static Row s(long key) {
        return new Row(bigint(key));
    }

    private static Config config(String step, int kind) {
        Config c = new Config();
        c.step = step;
        c.kind = kind;
        c.answerHandle = "h";
        c.answerIdx = 1;
        c.buildKeyIdx = 0;
        c.probeKeyIdx = 0;
        c.walkEvery = 1;
        c.propagationInterval = 1000;
        return c;
    }

    private final PlaqueDistinctState dead = PlaqueDistinctState.create("roaring");
    private final PlaqueThresholdState best = new PlaqueThresholdState(true);
    private final PlaqueDistinctState seen = PlaqueDistinctState.create("hash");

    private Helper max(String step, Row... build) throws Exception {
        return built(new Helper(config(step, PlaqueJoinHelperFactory.MAX), best, null, dead, null, 0, 1, "t"), build);
    }

    private Helper distinct(String step, Row... build) throws Exception {
        return built(new Helper(config(step, PlaqueJoinHelperFactory.DISTINCT), null, seen, dead, null, 0, 1, "t"),
                build);
    }

    private static Helper built(Helper h, Row... build) throws Exception {
        for (Row row : build) {
            h.buildRow(row, 0);
        }
        h.buildDone(false);
        return h;
    }

    private void bestIs(long v) throws Exception {
        byte[] b = bigint(v);
        best.update(b, 0, b.length);
    }

    private void seenIs(String v) {
        byte[] b = string(v);
        seen.add(b, 0, b.length);
    }

    private boolean deadKey(long key) {
        byte[] b = bigint(key);
        // the scan's read may lag by a few keys; the tests ask what the set holds
        return dead.containsExact(b, 0, b.length);
    }

    private static void walk(Helper h, Row... rowsOfOneSlot) throws Exception {
        h.walkSlotBegin();
        for (Row row : rowsOfOneSlot) {
            h.walkRow(row, 0);
        }
        h.walkSlotEnd();
        h.walkDone();
    }

    // ---- multi-MIN: helper in a mode where it drops nothing itself ----

    private final PlaqueThresholdState best2 = new PlaqueThresholdState(true);

    /** MAX(a), MAX(b) of one build side: rows (key, a, b). */
    private Helper multi(String step, boolean joinDeath, boolean twoColumns, Row... build) throws Exception {
        Config c = config(step, PlaqueJoinHelperFactory.MAX);
        c.multi = true;
        c.joinDeath = joinDeath;
        Helper h = new Helper(c, best, null, dead, null, 0, 1, "t");
        if (twoColumns) {
            c.moreAnswerIdx = new int[] { 2 };
            c.moreAnswerHandles = new String[] { "h2" };
            c.moreIsMax = new boolean[] { true };
            h.setMore(new PlaqueThresholdState[] { best2 });
        }
        return built(h, build);
    }

    private static Row r3(long key, long a, long b) {
        return new Row(bigint(key), bigint(a), bigint(b));
    }

    @Test
    public void multiDropsNothingAtTheJoin() throws Exception {
        Helper h = multi("c1", false, false, r(7, 90));
        Assert.assertFalse("the combined check decides, not the join", h.checksDead());
        bestIs(95);
        h.joined(s(7), 0, true);
        Assert.assertFalse("without join death a joined key is not recorded", deadKey(7));
        Helper j = multi("c1", true, false, r(8, 90));
        j.joined(s(8), 0, true);
        Assert.assertTrue("with join death it is", deadKey(8));
    }

    @Test
    public void multiKeyDiesOnlyWhenDeadForEveryColumnByList() throws Exception {
        Helper h = multi("c2", false, true, r3(7, 90, 5), r3(9, 40, 50));
        bestIs(95);
        best2.update(bigint(10), 0, 9);
        h.tick(cmp);
        Assert.assertTrue(deadKey(7));
        Assert.assertFalse("column b of key 9 can still beat 10", deadKey(9));
        Assert.assertFalse(h.isDone());
        best2.update(bigint(60), 0, 9);
        h.tick(cmp);
        Assert.assertTrue(deadKey(9));
        Assert.assertTrue(h.isDone());
    }

    @Test
    public void multiKeyDiesOnlyWhenDeadForEveryColumnByWalk() throws Exception {
        Row[] build = { r3(7, 90, 5), r3(9, 40, 50) };
        Helper h = multi("c1", false, true, build);
        bestIs(95);
        best2.update(bigint(10), 0, 9);
        walk(h, build);
        Assert.assertTrue(deadKey(7));
        Assert.assertFalse(deadKey(9));
        best2.update(bigint(60), 0, 9);
        walk(h, build);
        Assert.assertTrue(deadKey(9));
    }

    @Test
    public void maxRowIsDeadWhenItCannotBeatTheBest() throws Exception {
        Helper h = max("b", r(7, 90));
        Assert.assertFalse("nothing is dead before a best value exists", h.isDead(r(9, 40), 0));
        bestIs(40);
        Assert.assertTrue(h.isDead(r(12, 20), 0));
        Assert.assertTrue("a tie changes nothing", h.isDead(r(9, 40), 0));
        Assert.assertFalse(h.isDead(r(7, 90), 0));
        Assert.assertTrue("MAX ignores null", h.isDead(new Row(bigint(3), NULL), 0));
    }

    @Test
    public void distinctRowIsDeadWhenItsValueIsInTheAnswer() throws Exception {
        Helper h = distinct("b", r(7, "y"));
        seenIs("x");
        Assert.assertTrue(h.isDead(r(9, "x"), 0));
        Assert.assertFalse(h.isDead(r(7, "y"), 0));
        Assert.assertFalse("null is never recorded as seen", h.isDead(r(3, (String) null), 0));
    }

    @Test
    public void stepJNeitherChecksNorSendsKeys() throws Exception {
        Helper h = max("j", r(7, 90));
        Assert.assertFalse(h.checksDead());
        h.joined(s(7), 0, true);
        Assert.assertFalse(deadKey(7));
    }

    @Test
    public void stepBChecksButSendsNoKeys() throws Exception {
        Helper h = max("b", r(7, 90));
        Assert.assertTrue(h.checksDead());
        h.joined(s(7), 0, true);
        Assert.assertFalse(deadKey(7));
        Assert.assertFalse(h.wantsWalk());
    }

    /** Every joined S row has met all R rows of its key, so the key is dead; so is a key without partner. */
    @Test
    public void joinedKeyIsDead() throws Exception {
        Helper h = max("c1", r(7, 90));
        h.joined(s(7), 0, true);
        h.joined(s(5), 0, false);
        h.joined(new Row(NULL), 0, false);
        Assert.assertTrue(deadKey(7));
        Assert.assertTrue(deadKey(5));
    }

    /** R = (7,x), (7,y), (4,x): once x is in the answer, key 4 is dead and key 7 is not, until y is too. */
    @Test
    public void walkFindsKeysWithNoLiveRow() throws Exception {
        Row[] build = { r(7, "x"), r(7, "y"), r(4, "x") };
        Helper h = distinct("c1", build);
        h.joined(s(9), 0, false);
        Assert.assertFalse("nothing has changed yet", h.wantsWalk());
        seenIs("x");
        Assert.assertTrue(h.wantsWalk());
        walk(h, build);
        Assert.assertTrue(deadKey(4));
        Assert.assertFalse(deadKey(7));
        h.joined(s(9), 0, false);
        Assert.assertFalse("nothing has changed since the last walk", h.wantsWalk());
        seenIs("y");
        Assert.assertTrue(h.wantsWalk());
        walk(h, build);
        Assert.assertTrue(deadKey(7));
    }

    @Test
    public void walkWaitsForEnoughJoinedRows() throws Exception {
        Config c = config("c1", PlaqueJoinHelperFactory.MAX);
        c.walkEvery = 3;
        Helper h = built(new Helper(c, best, null, dead, null, 0, 1, "t"), r(7, 90));
        bestIs(40);
        h.joined(s(1), 0, false);
        h.joined(s(2), 0, false);
        Assert.assertFalse(h.wantsWalk());
        h.joined(s(3), 0, false);
        Assert.assertTrue(h.wantsWalk());
        c.walkEvery = 0;
        Assert.assertFalse("0 means never", h.wantsWalk());
    }

    /** Step c2, MAX: the keys die in the order of their best value as the best value so far rises. */
    @Test
    public void listForMax() throws Exception {
        Helper h = max("c2", r(7, 30), r(7, 90), r(9, 40), r(12, 20), new Row(bigint(3), NULL));
        Assert.assertTrue("a key whose values are all null is dead at once", deadKey(3));
        Assert.assertFalse(deadKey(12));
        bestIs(40);
        h.tick(cmp);
        Assert.assertTrue(deadKey(12));
        Assert.assertTrue(deadKey(9));
        Assert.assertFalse(deadKey(7));
        Assert.assertFalse(h.isDone());
        bestIs(90);
        h.tick(cmp);
        Assert.assertTrue(deadKey(7));
        Assert.assertTrue(h.isDone());
        Assert.assertTrue(dead.allDead());
        Assert.assertFalse("the list replaces the walk", h.wantsWalk());
    }

    /** Step c2, DISTINCT: a key dies when the last of its values is in the answer. */
    @Test
    public void listForDistinct() throws Exception {
        Helper h = distinct("c2", r(7, "x"), r(7, "y"), r(9, "x"), r(7, "x"));
        seenIs("x");
        h.tick(cmp);
        Assert.assertTrue(deadKey(9));
        Assert.assertFalse(deadKey(7));
        seenIs("y");
        h.tick(cmp);
        Assert.assertTrue(deadKey(7));
        Assert.assertTrue(h.isDone());
    }

    @Test
    public void copyIsDoneWhenTheBestReachesItsLargestValue() throws Exception {
        Helper h = max("b", r(7, 30), r(7, 90));
        bestIs(40);
        h.frameDone();
        Assert.assertFalse(h.isDone());
        bestIs(90);
        h.frameDone();
        Assert.assertTrue(h.isDone());
        Assert.assertTrue(dead.allDead());
    }

    @Test
    public void emptyCopyIsDoneAtOnce() throws Exception {
        Assert.assertTrue(max("b").isDone());
    }

    /** A null value is part of a DISTINCT answer and is never recorded as seen, so the copy is never done. */
    @Test
    public void distinctCopyWithNullValueIsNeverDone() throws Exception {
        Helper h = distinct("b", r(7, "x"), r(9, (String) null));
        seenIs("x");
        h.frameDone();
        Assert.assertFalse(h.isDone());
    }

    @Test
    public void distinctCopyIsDoneWhenAllItsValuesAreSeen() throws Exception {
        Helper h = distinct("b", r(7, "x"), r(9, "y"), r(4, "x"));
        seenIs("x");
        h.frameDone();
        Assert.assertFalse(h.isDone());
        seenIs("y");
        h.frameDone();
        Assert.assertTrue(h.isDone());
    }

    /** Keys 5 and 5.0 are one key for the join and two for a walk that groups by bytes: no walk, no list. */
    @Test
    public void keysOfTwoTypesSwitchWalkAndListOff() throws Exception {
        Row five = new Row(tagged(12, ByteBuffer.allocate(8).putDouble(5.0).array()), bigint(10));
        Helper walker = max("c1", r(5, 99), five);
        bestIs(40);
        walker.joined(s(1), 0, false);
        Assert.assertTrue(walker.typeGuard());
        Assert.assertFalse(walker.wantsWalk());
        Helper lister = max("c2", r(5, 99), five);
        Assert.assertTrue(lister.listDropped());
        lister.tick(cmp);
        Assert.assertFalse(deadKey(5));
    }

    /** The Bloom filter of R's keys reaches the set when R has been read. */
    @Test
    public void bloomFilterIsPublishedAfterTheBuild() throws Exception {
        Config c = config("j", PlaqueJoinHelperFactory.MAX);
        c.bloomBits = 4096;
        built(new Helper(c, best, null, dead, null, 0, 1, "t"), r(7, 90), r(9, 40));
        byte[] five = bigint(5);
        byte[] seven = bigint(7);
        Assert.assertTrue(dead.drops(five, 0, five.length));
        Assert.assertFalse(dead.drops(seven, 0, seven.length));
    }

    /** Left outer join under a DISTINCT: nothing is dropped for having no partner before such a row was output. */
    @Test
    public void leftOuterDistinctOpensTheGateOnTheFirstRowWithoutPartner() throws Exception {
        Config c = config("b", PlaqueJoinHelperFactory.DISTINCT);
        c.bloomBits = 4096;
        c.leftOuter = true;
        Helper h = built(new Helper(c, null, seen, dead, null, 0, 1, "t"), r(7, "x"));
        seenIs("x");
        h.frameDone();
        byte[] five = bigint(5);
        Assert.assertTrue(h.isDone());
        Assert.assertFalse(dead.allDead());
        Assert.assertFalse(dead.drops(five, 0, five.length));
        h.joined(s(5), 0, false);
        Assert.assertTrue(dead.allDead());
    }

    @Test
    public void keyLimitIsApplied() throws Exception {
        Config c = config("c1", PlaqueJoinHelperFactory.MAX);
        c.maxKeys = 1;
        Helper h = built(new Helper(c, best, null, dead, null, 0, 1, "t"), r(7, 90));
        h.joined(s(1), 0, false);
        h.joined(s(2), 0, false);
        Assert.assertTrue(deadKey(1));
        Assert.assertFalse(deadKey(2));
    }

    /** A key refused at the key limit is not counted as added. */
    @Test
    public void refusedKeyIsNotCounted() throws Exception {
        Config c = config("c1", PlaqueJoinHelperFactory.MAX);
        c.maxKeys = 1;
        Helper h = built(new Helper(c, best, null, dead, null, 0, 1, "t"), r(7, 90));
        h.joined(s(1), 0, false);
        h.joined(s(2), 0, false);
        h.joined(s(3), 0, false);
        Assert.assertEquals(1, h.keysAdded());
        Assert.assertEquals(2, dead.refused.sum());
    }

    /** The Bloom filter is sized from the number of R keys: bits per key, times the number of copies. */
    @Test
    public void bloomFilterIsSizedFromTheKeys() throws Exception {
        Config c = config("j", PlaqueJoinHelperFactory.MAX);
        c.bloomBits = 10;
        Row[] rows = new Row[1000];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = r(2 * i, 1);
        }
        // 1000 keys in this copy of 4: 40,000 bits, rounded up to 65,536 = 1,024 words
        Helper h = built(new Helper(c, best, null, dead, null, 0, 4, "t"), rows);
        Assert.assertEquals(1024, h.bloomWords());
        for (int part = 1; part < 4; part++) {
            dead.setBloomPart(part, 4, new long[64], false);
        }
        int wrong = 0;
        for (int i = 0; i < 1000; i++) {
            byte[] in = bigint(2 * i);
            byte[] out = bigint(2 * i + 1);
            Assert.assertFalse(dead.drops(in, 0, in.length));
            if (!dead.drops(out, 0, out.length)) {
                wrong++;
            }
        }
        // the shorter parts are repeated to the length of the longest: 65,536 bits for 1,000 keys
        Assert.assertTrue("let through: " + wrong, wrong < 50);
    }

    /** Step c2: the list has its own limit; over it the list is dropped and the copy walks. */
    @Test
    public void listHasItsOwnLimit() throws Exception {
        Config c = config("c2", PlaqueJoinHelperFactory.MAX);
        c.maxList = 2;
        c.maxKeys = 1; // the limit of the dead-key set does not touch the list
        Helper h = built(new Helper(c, best, null, dead, null, 0, 1, "t"), r(7, 90), r(8, 40), r(9, 30));
        Assert.assertTrue(h.listDropped());
        Assert.assertEquals(0, h.listBytes());
        Helper kept = built(new Helper(c, best, null, PlaqueDistinctState.create("roaring"), null, 0, 1, "t"), r(7, 90),
                r(8, 40));
        Assert.assertFalse(kept.listDropped());
        Assert.assertTrue(kept.listBytes() > 0);
    }

    /** Step c2, DISTINCT: more waiting values than one call looks at are all found over the following calls. */
    @Test
    public void listForDistinctWithManyValues() throws Exception {
        int n = 10_000;
        Row[] rows = new Row[n];
        for (int i = 0; i < n; i++) {
            rows[i] = r(i, "v" + i);
        }
        Helper h = distinct("c2", rows);
        for (int i = 0; i < n; i++) {
            seenIs("v" + i);
        }
        for (int call = 0; call < 3; call++) {
            h.tick(cmp);
        }
        for (int i = 0; i < n; i++) {
            Assert.assertTrue("key " + i, deadKey(i));
        }
        Assert.assertTrue(h.isDone());
    }

    /** Step c2, DISTINCT: values seen in any order are all found, with waiting values left between them. */
    @Test
    public void listForDistinctFindsValuesAmongWaitingOnes() throws Exception {
        Helper h = distinct("c2", r(1, "a"), r(2, "b"), r(3, "c"), r(4, "d"));
        seenIs("c");
        h.tick(cmp);
        Assert.assertTrue(deadKey(3));
        seenIs("a");
        seenIs("b");
        h.tick(cmp);
        Assert.assertTrue(deadKey(1));
        Assert.assertTrue(deadKey(2));
        Assert.assertFalse(deadKey(4));
        Assert.assertFalse(h.isDone());
    }

    /** Closing twice, and a timer call after the close, do nothing. */
    @Test
    public void closeTwiceIsHarmless() throws Exception {
        Helper h = max("c2", r(7, 90));
        int[] closes = new int[1];
        h.onClose = () -> closes[0]++;
        h.close();
        h.close();
        h.tickQuietly();
        Assert.assertEquals(1, closes[0]);
    }

    /** The stop for a DISTINCT with an integer answer column must not wait for the bitmap's published copy. */
    @Test
    public void distinctStopReadsTheExactSet() throws Exception {
        PlaqueDistinctState ints = PlaqueDistinctState.create("roaring");
        Row[] rows = new Row[300];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = r(i, i);
        }
        Helper h = built(new Helper(config("b", PlaqueJoinHelperFactory.DISTINCT), null, ints, dead, null, 0, 1, "t"),
                rows);
        for (int i = 0; i < rows.length; i++) {
            byte[] b = bigint(i);
            ints.add(b, 0, b.length);
        }
        h.tick(cmp);
        Assert.assertTrue(h.isDone());
    }

    /** Steps c1 and c2 hand the copy's build keys to the set; a walk that finds a key dead takes it out. */
    @Test
    public void buildKeysBecomeAliveKeysAndLeaveWhenDead() throws Exception {
        Helper h = max("c1", r(7, 90), r(40, 20), r(40, 10));
        Assert.assertEquals(2, dead.aliveKeys());
        Assert.assertTrue("no build key between 8 and 39", dead.dropsRange(8, 39));
        Assert.assertFalse(dead.dropsRange(8, 40));
        bestIs(50);
        walk(h, r(40, 20), r(40, 10));
        Assert.assertTrue(deadKey(40));
        Assert.assertEquals(1, dead.aliveKeys());
        Assert.assertTrue(dead.dropsRange(8, 1000));
        Assert.assertFalse(dead.dropsRange(7, 1000));
    }

    @Test
    public void stepBKeepsNoAliveKeys() throws Exception {
        max("b", r(7, 90));
        Assert.assertEquals(-1, dead.aliveKeys());
        Assert.assertFalse(dead.dropsRange(8, 39));
    }

    /** Keys scattered over the 64 bits would cost more as a bitmap than as a list: the alive keys stay off. */
    @Test
    public void scatteredBuildKeysSwitchAliveKeysOff() throws Exception {
        Row[] build = new Row[20_000];
        java.util.Random rnd = new java.util.Random(3);
        for (int i = 0; i < build.length; i++) {
            build[i] = r(rnd.nextLong(), 1);
        }
        max("c1", build);
        Assert.assertEquals(-1, dead.aliveKeys());
        Assert.assertTrue(dead.joinStateString().contains("aliveKeys=off"));
    }

    /** A build row with a NULL key joins nothing and does not switch the alive keys off. */
    @Test
    public void nullBuildKeyLeavesAliveKeysOn() throws Exception {
        max("c1", r(7, 90), new Row(NULL, bigint(5)));
        Assert.assertEquals(1, dead.aliveKeys());
    }

    /** A build key that is not a BIGINT (a 7.0 would join a BIGINT 7) switches the alive keys off for the join. */
    @Test
    public void buildKeyOfAnotherTypeSwitchesAliveKeysOff() throws Exception {
        max("c1", r(7, 90), new Row(string("x"), bigint(5)));
        Assert.assertEquals(-1, dead.aliveKeys());
        Assert.assertFalse(dead.dropsRange(8, 39));
        Assert.assertTrue(dead.joinStateString().contains("aliveKeys=off"));
    }
}
