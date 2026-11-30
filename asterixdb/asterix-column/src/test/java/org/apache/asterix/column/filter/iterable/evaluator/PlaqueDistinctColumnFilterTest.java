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
package org.apache.asterix.column.filter.iterable.evaluator;

import java.nio.ByteBuffer;

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.asterix.column.filter.IColumnFilterEvaluator;
import org.apache.asterix.column.filter.range.accessor.ColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.accessor.NoOpColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.evaluator.PlaqueDistinctColumnFilterEvaluatorFactory;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/** PLAQUE DISTINCT filter on a native columnar scan: the leaf skip and the row test of the reader. */
public class PlaqueDistinctColumnFilterTest {

    private static final ARecordType PATH =
            new ARecordType("p", new String[] { "k" }, new IAType[] { BuiltinType.ANY }, false);
    private static final String HANDLE = "h";
    private static final String NODE = "nc1";
    private static final JobId JOB = new JobId(987654324L);

    @After
    public void cleanUp() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
    }

    @Test
    public void aLeafIsSkippedOnlyWhenEveryValueBetweenItsBoundsIsSeen() throws Exception {
        ColumnRangeFilterValueAccessor min = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, true);
        ColumnRangeFilterValueAccessor max = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, false);
        IColumnFilterEvaluator leaf = leafFilter(min, max);
        PlaqueDistinctState state = state();
        min.setNormalizedValue(10);
        max.setNormalizedValue(20);
        Assert.assertTrue("nothing seen", leaf.evaluate());
        for (long v = 10; v <= 19; v++) {
            state.add(bigint(v), 0, 9);
        }
        Assert.assertTrue("20 not seen", leaf.evaluate());
        state.add(bigint(20), 0, 9);
        Assert.assertFalse("10 to 20 seen", leaf.evaluate());
        max.setNormalizedValue(21);
        Assert.assertTrue("21 not seen", leaf.evaluate());
        min.setNormalizedValue(15);
        max.setNormalizedValue(15);
        Assert.assertFalse("single seen value", leaf.evaluate());
        Assert.assertEquals(5, state.scanLeaves.sum());
        Assert.assertEquals(2, state.scanLeavesSkipped.sum());
    }

    @Test
    public void aLeafWithoutTheColumnIsRead() throws Exception {
        ColumnRangeFilterValueAccessor min = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, true);
        ColumnRangeFilterValueAccessor max = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, false);
        IColumnFilterEvaluator leaf = leafFilter(min, max);
        state().add(bigint(1), 0, 9);
        // what the scan sets for a leaf on which the column is absent or all null
        min.setNormalizedValue(Long.MAX_VALUE);
        max.setNormalizedValue(Long.MIN_VALUE);
        Assert.assertTrue(leaf.evaluate());
    }

    /**
     * Without a BIGINT range a leaf cannot be judged by its values. It is skipped only when the set drops every row,
     * which a plain DISTINCT set never does (helper structure: all build rows of the join are dead).
     */
    @Test
    public void aPrimaryKeyOrANonBigintColumnIsSkippedOnlyWhenEverythingIsDropped() throws Exception {
        PlaqueDistinctState state = state();
        state.add(bigint(7), 0, 9);
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(PATH, true))
                .thenReturn(NoOpColumnRangeFilterValueAccessor.INSTANCE);
        Mockito.when(provider.createRangeFilterValueAccessor(PATH, false))
                .thenReturn(NoOpColumnRangeFilterValueAccessor.INSTANCE);
        IColumnFilterEvaluator primaryKey =
                new PlaqueDistinctColumnFilterEvaluatorFactory(HANDLE, PlaqueDistinctState.ROARING, PATH)
                        .create(provider);
        IColumnFilterEvaluator stringColumn = leafFilter(new ColumnRangeFilterValueAccessor(3, ATypeTag.STRING, true),
                new ColumnRangeFilterValueAccessor(3, ATypeTag.STRING, false));
        Assert.assertTrue(primaryKey.evaluate());
        Assert.assertTrue(stringColumn.evaluate());
        state.setPartDone(0, 1, false);
        Assert.assertFalse(primaryKey.evaluate());
        Assert.assertFalse(stringColumn.evaluate());
    }

    @Test
    public void aRowIsDroppedOnlyWhenItsValueIsSeen() throws Exception {
        PlaqueDistinctState state = state();
        byte[][] current = new byte[1][];
        IScalarEvaluator value = (tuple, result) -> result.set(current[0], 0, current[0].length);
        IScalarEvaluator notSeen = PlaqueDistinctRowTest.notSeen(value, state);
        state.add(bigint(7), 0, 9);
        state.add(string("AIR"), 0, string("AIR").length);

        Assert.assertFalse(test(notSeen, current, bigint(7)));
        Assert.assertTrue(test(notSeen, current, bigint(8)));
        Assert.assertFalse(test(notSeen, current, string("AIR")));
        Assert.assertTrue(test(notSeen, current, string("MAIL")));
        Assert.assertTrue("null is kept", test(notSeen, current, new byte[] { ATypeTag.SERIALIZED_NULL_TYPE_TAG }));
        Assert.assertTrue("missing is kept",
                test(notSeen, current, new byte[] { ATypeTag.SERIALIZED_MISSING_TYPE_TAG }));
        Assert.assertEquals(2, state.scanRowsDropped.sum());

        state.add(bigint(8), 0, 9);
        Assert.assertFalse("seen later", test(notSeen, current, bigint(8)));
    }

    /** Dead keys of a join: a leaf is skipped when no alive build key lies between its bounds. */
    @Test
    public void aLeafWithoutAliveKeyIsSkipped() throws Exception {
        ColumnRangeFilterValueAccessor min = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, true);
        ColumnRangeFilterValueAccessor max = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, false);
        IColumnFilterEvaluator leaf = leafFilter(min, max);
        PlaqueDistinctState state = state();
        org.roaringbitmap.longlong.Roaring64NavigableMap keys = PlaqueDistinctState.newKeys();
        keys.addLong(1);
        keys.addLong(40);
        min.setNormalizedValue(2);
        max.setNormalizedValue(39);
        Assert.assertTrue("the build keys are not known yet", leaf.evaluate());
        state.setKeysPart(0, 1, keys, false);
        Assert.assertFalse("no build key from 2 to 39", leaf.evaluate());
        max.setNormalizedValue(40);
        Assert.assertTrue("40 is alive", leaf.evaluate());
        state.add(bigint(40), 0, 9);
        Assert.assertFalse("40 is dead", leaf.evaluate());
    }

    private static boolean test(IScalarEvaluator notSeen, byte[][] current, byte[] value) throws Exception {
        current[0] = value;
        IPointable result = new VoidPointable();
        notSeen.evaluate(null, result);
        Assert.assertEquals(ATypeTag.SERIALIZED_BOOLEAN_TYPE_TAG, result.getByteArray()[result.getStartOffset()]);
        return result.getByteArray()[result.getStartOffset() + 1] != 0;
    }

    private static IColumnFilterEvaluator leafFilter(ColumnRangeFilterValueAccessor min,
            ColumnRangeFilterValueAccessor max) throws Exception {
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(PATH, true)).thenReturn(min);
        Mockito.when(provider.createRangeFilterValueAccessor(PATH, false)).thenReturn(max);
        return new PlaqueDistinctColumnFilterEvaluatorFactory(HANDLE, PlaqueDistinctState.ROARING, PATH)
                .create(provider);
    }

    private static FilterAccessorProvider provider() {
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        Mockito.when(ctx.getJobletContext().getServiceContext().getNodeId()).thenReturn(NODE);
        FilterAccessorProvider provider = Mockito.mock(FilterAccessorProvider.class);
        Mockito.when(provider.getTaskContext()).thenReturn(ctx);
        return provider;
    }

    private static PlaqueDistinctState state() {
        return PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(JOB, HANDLE, NODE,
                PlaqueDistinctState.ROARING);
    }

    private static byte[] bigint(long v) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(v).array();
    }

    private static byte[] string(String v) {
        byte[] utf8 = UTF8StringUtil.writeStringToBytes(v);
        return ByteBuffer.allocate(utf8.length + 1).put(ATypeTag.SERIALIZED_STRING_TYPE_TAG).put(utf8).array();
    }
}
