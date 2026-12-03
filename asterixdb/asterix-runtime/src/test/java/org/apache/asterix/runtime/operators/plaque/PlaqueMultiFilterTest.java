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

import static org.apache.asterix.runtime.operators.plaque.PlaqueDistinctStateTest.bigint;
import static org.apache.asterix.runtime.operators.plaque.PlaqueDistinctStateTest.string;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.operators.plaque.PlaqueMultiFilterRuntimeFactory.Term;
import org.apache.asterix.runtime.operators.plaque.PlaqueMultiFilterRuntimeFactory.TermState;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.junit.Assert;
import org.junit.Test;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

/**
 * The combined rule of a multi-MIN aggregate. The running example is JOB 6a: MIN(k.keyword) judged by the movie key
 * (key term, the keyword join's dead set), MIN(n.name) by value.
 */
public class PlaqueMultiFilterTest {

    private final IBinaryComparator cmp =
            new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();

    private static Term valueTerm(boolean isMax, byte[] saturation) {
        Term t = new Term();
        t.byKey = false;
        t.isMax = isMax;
        t.saturation = saturation;
        return t;
    }

    private static Term keyTerm(byte[] saturation) {
        Term t = new Term();
        t.byKey = true;
        t.saturation = saturation;
        return t;
    }

    private static TermState tau(boolean isMax, byte[] best) throws Exception {
        TermState s = new TermState();
        s.tau = new PlaqueThresholdState(isMax, true);
        if (best != null) {
            s.tau.update(best, 0, best.length);
        }
        return s;
    }

    /** A dead set whose join's build side has the keys given (one copy). */
    private static TermState keys(byte[] best, long... buildKeys) throws Exception {
        TermState s = tau(false, best);
        s.dead = PlaqueDistinctState.create(PlaqueDistinctState.ROARING);
        s.dead.keepBuildKeys();
        Roaring64NavigableMap k = PlaqueDistinctState.newKeys();
        for (long v : buildKeys) {
            k.addLong(v);
        }
        s.dead.setKeysPart(0, 1, k, false);
        return s;
    }

    private int decide(Term[] terms, TermState[] states, byte[]... row) throws Exception {
        int[] start = new int[row.length];
        int[] len = new int[row.length];
        for (int i = 0; i < row.length; i++) {
            len[i] = row[i].length;
        }
        return PlaqueMultiFilterRuntimeFactory.decide(terms, states, row, start, len, cmp);
    }

    private static byte[] nul() {
        return new byte[] { ATypeTag.SERIALIZED_NULL_TYPE_TAG };
    }

    @Test
    public void oneLiveTermKeepsTheRow() throws Exception {
        Term[] terms = { keyTerm(null), valueTerm(false, null) };
        TermState[] states = { keys(string("a"), 1, 2, 3), tau(false, string("m")) };
        states[0].dead.add(bigint(2), 0, 9); // key 2 dead for the keyword
        // key dead, name "b" beats "m": kept
        Assert.assertEquals(0, decide(terms, states, bigint(2), string("b")));
        // key alive, name "z" cannot beat "m": kept
        Assert.assertEquals(0, decide(terms, states, bigint(3), string("z")));
    }

    @Test
    public void everyTermDeadDropsTheRow() throws Exception {
        Term[] terms = { keyTerm(null), valueTerm(false, null) };
        TermState[] states = { keys(string("a"), 1, 2, 3), tau(false, string("m")) };
        states[0].dead.add(bigint(2), 0, 9);
        Assert.assertEquals(2, decide(terms, states, bigint(2), string("z")));
        // equal to the best value cannot beat it (strict)
        Assert.assertEquals(2, decide(terms, states, bigint(2), string("m")));
    }

    @Test
    public void aKeyWithoutBuildRowDropsTheRowWhateverTheValues() throws Exception {
        Term[] terms = { keyTerm(null), valueTerm(false, null) };
        TermState[] states = { keys(string("a"), 1, 2, 3), tau(false, string("m")) };
        Assert.assertEquals(1, decide(terms, states, bigint(9), string("b")));
    }

    @Test
    public void aSaturatedTermCountsAsDead() throws Exception {
        // MIN(k.keyword) where the WHERE allows only 'a' or 'b': once its best is 'a', no keyword can change it
        Term[] terms = { keyTerm(string("a")), valueTerm(false, null) };
        TermState[] states = { keys(string("a"), 1, 2, 3), tau(false, string("m")) };
        Assert.assertEquals(2, decide(terms, states, bigint(3), string("z")));
        // not yet saturated: best 'b'
        TermState[] notYet = { keys(string("b"), 1, 2, 3), tau(false, string("m")) };
        Assert.assertEquals(0, decide(terms, notYet, bigint(3), string("z")));
    }

    @Test
    public void aNullKeyKeepsTheRowAndANullValueIsDead() throws Exception {
        Term[] terms = { keyTerm(null), valueTerm(false, null) };
        TermState[] states = { keys(string("a"), 1, 2, 3), tau(false, string("m")) };
        states[0].dead.add(bigint(2), 0, 9);
        Assert.assertEquals(0, decide(terms, states, nul(), string("z")));
        Assert.assertEquals(2, decide(terms, states, bigint(2), nul()));
    }

    @Test
    public void nothingIsDroppedBeforeAnythingIsKnown() throws Exception {
        Term[] terms = { keyTerm(null), valueTerm(true, null) };
        TermState k = tau(false, null);
        k.dead = PlaqueDistinctState.create(PlaqueDistinctState.ROARING);
        TermState[] states = { k, tau(true, null) };
        Assert.assertEquals(0, decide(terms, states, bigint(7), bigint(1)));
    }

    @Test
    public void absentAndRangeUseTheBuildKeys() {
        PlaqueDistinctState plain = PlaqueDistinctState.create(PlaqueDistinctState.ROARING);
        Roaring64NavigableMap k0 = PlaqueDistinctState.newKeys();
        k0.addLong(10);
        plain.setKeysPart(0, 1, k0, false);
        Assert.assertFalse("build keys are kept only when a multi-MIN check asked for them",
                plain.noBuildKeyInRange(11, 19));
        PlaqueDistinctState s = PlaqueDistinctState.create(PlaqueDistinctState.ROARING);
        s.keepBuildKeys();
        Assert.assertFalse(s.absent(bigint(5), 0, 9));
        Assert.assertFalse(s.noBuildKeyInRange(0, 100));
        Roaring64NavigableMap k = PlaqueDistinctState.newKeys();
        k.addLong(10);
        k.addLong(20);
        s.add(bigint(10), 0, 9); // dead keys do not change what the build side has
        s.setKeysPart(0, 1, k, false);
        Assert.assertTrue(s.absent(bigint(5), 0, 9));
        Assert.assertFalse(s.absent(bigint(10), 0, 9));
        Assert.assertTrue(s.noBuildKeyInRange(11, 19));
        Assert.assertFalse(s.noBuildKeyInRange(11, 20));
        Assert.assertFalse(s.noBuildKeyInRange(Long.MIN_VALUE, 10));
        Assert.assertTrue(s.noBuildKeyInRange(21, Long.MAX_VALUE));
    }

    @Test
    public void aMaxTermSaturatesAtItsLargestAllowedValue() throws Exception {
        Term[] terms = { valueTerm(true, bigint(2010)), valueTerm(false, null) };
        TermState[] states = { tau(true, bigint(2009)), tau(false, string("m")) };
        Assert.assertEquals("2010 can still beat 2009", 0, decide(terms, states, bigint(2010), string("z")));
        states[0].tau.update(bigint(2010), 0, 9);
        Assert.assertEquals(2, decide(terms, states, bigint(2010), string("z")));
        Assert.assertEquals(0, decide(terms, states, bigint(2010), string("a")));
    }

    @Test
    public void withoutBuildKeysOnlyTheBloomFilterSaysAbsent() throws Exception {
        Term[] terms = { keyTerm(null), valueTerm(false, null) };
        TermState k = tau(false, null);
        k.dead = PlaqueDistinctState.create(PlaqueDistinctState.ROARING);
        long[] bloom = new long[16];
        PlaqueDistinctState.bloomSet(bloom, PlaqueKeyHash.hash(bigint(4), 0, 9));
        PlaqueDistinctState.bloomSet(bloom, PlaqueKeyHash.second(PlaqueKeyHash.hash(bigint(4), 0, 9)));
        k.dead.setBloomPart(0, 1, bloom, false);
        TermState[] states = { k, tau(false, null) };
        Assert.assertEquals(0, decide(terms, states, bigint(4), string("z")));
        // a key whose bits are not all set is certainly not on the build side
        int absentKeys = 0;
        for (long v = 100; v < 200; v++) {
            absentKeys += decide(terms, states, bigint(v), string("z")) == 1 ? 1 : 0;
        }
        Assert.assertTrue(absentKeys > 0);
    }

    @Test
    public void anUnknownKeyKeepsTheRowEvenIfAnotherKeyIsAbsent() throws Exception {
        Term[] terms = { keyTerm(null), keyTerm(null) };
        TermState[] states = { keys(string("a"), 1, 2), keys(string("a"), 1, 2) };
        Assert.assertEquals(0, decide(terms, states, nul(), bigint(9)));
        Assert.assertEquals(1, decide(terms, states, bigint(1), bigint(9)));
    }

    @Test
    public void termsSurviveTheirScanEncoding() {
        Term a = keyTerm(string("x"));
        a.tauHandle = "plaque-1";
        a.deadHandle = "plaque-helper-2";
        a.deadSetKind = "roaring";
        Term b = valueTerm(true, null);
        b.tauHandle = "plaque-3";
        String s = Term.encode(new Term[] { a, b }, new String[] { "movie_id", null });
        String[] f = new String[Term.count(s)];
        Term[] back = Term.decode(s, f);
        Assert.assertArrayEquals(new String[] { "movie_id", null }, f);
        Assert.assertTrue(back[0].byKey);
        Assert.assertEquals("plaque-helper-2", back[0].deadHandle);
        Assert.assertEquals("roaring", back[0].deadSetKind);
        Assert.assertArrayEquals(string("x"), back[0].saturation);
        Assert.assertFalse(back[1].byKey);
        Assert.assertTrue(back[1].isMax);
        Assert.assertNull(back[1].saturation);
        Assert.assertNull(back[1].deadHandle);
    }
}
