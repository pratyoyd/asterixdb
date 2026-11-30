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
package org.apache.asterix.column.filter.range.evaluator;

import java.nio.ByteBuffer;

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.asterix.column.filter.IColumnFilterEvaluator;
import org.apache.asterix.column.filter.TrueColumnFilterEvaluator;
import org.apache.asterix.column.filter.range.accessor.ColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.accessor.MissingColumnRangeFilterValueAccessor;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.operators.plaque.PlaqueCrossExprExchangeFilterFactory.CombineOp;
import org.apache.asterix.runtime.operators.plaque.PlaqueCrossExprExchangeFilterFactory.FilterDirection;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * The min/max of a double column is stored as {@link Double#doubleToLongBits(double)}. Those longs sort like the
 * doubles only when both are positive, so the page filters must compare them as doubles.
 */
public class PlaquePageFilterDoubleOrderTest {

    private static final ARecordType AGG =
            new ARecordType("a", new String[] { "v" }, new IAType[] { BuiltinType.ANY }, false);
    private static final ARecordType GROUP =
            new ARecordType("g", new String[] { "k" }, new IAType[] { BuiltinType.ANY }, false);
    private static final String HANDLE = "h";
    private static final String BUILD_HANDLE = "b";
    // a dropped group store is not created again for the same job, so every fresh start takes a new job id
    private static long jobNumber = 987654325L;
    private static JobId JOB = new JobId(jobNumber);

    @After
    public void cleanUp() {
        nextJob();
    }

    private static void nextJob() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
        JOB = new JobId(++jobNumber);
    }

    @Test
    public void scalarMaxKeepsALeafWhoseMaxBeatsANegativeBest() throws Exception {
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, false);
        IColumnFilterEvaluator leaf = scalar(leafMax, true);
        best(true, dbl(-5.0));

        Assert.assertTrue("-1 beats -5", evaluate(leaf, leafMax, -1.0));
        Assert.assertTrue("-5 ties -5", evaluate(leaf, leafMax, -5.0));
        Assert.assertFalse("-9 cannot beat -5", evaluate(leaf, leafMax, -9.0));
        Assert.assertTrue("3 beats -5", evaluate(leaf, leafMax, 3.0));
        Assert.assertTrue("-0.0 beats -5", evaluate(leaf, leafMax, -0.0));
        Assert.assertTrue("NaN is above everything", evaluate(leaf, leafMax, Double.NaN));

        best(true, dbl(2.0));
        Assert.assertTrue("3 beats 2", evaluate(leaf, leafMax, 3.0));
        Assert.assertFalse("1 cannot beat 2", evaluate(leaf, leafMax, 1.0));
        Assert.assertFalse("-1 cannot beat 2", evaluate(leaf, leafMax, -1.0));
    }

    @Test
    public void scalarMinKeepsALeafWhoseMinBeatsANegativeBest() throws Exception {
        ColumnRangeFilterValueAccessor leafMin = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, true);
        IColumnFilterEvaluator leaf = scalar(leafMin, false);
        best(false, dbl(-5.0));

        Assert.assertTrue("-9 beats -5", evaluate(leaf, leafMin, -9.0));
        Assert.assertTrue("-5 ties -5", evaluate(leaf, leafMin, -5.0));
        Assert.assertFalse("-1 cannot beat -5", evaluate(leaf, leafMin, -1.0));
        Assert.assertFalse("3 cannot beat -5", evaluate(leaf, leafMin, 3.0));
    }

    @Test
    public void scalarKeepsALeafWhenTheBestValueIsNotOfTheColumnType() throws Exception {
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, false);
        IColumnFilterEvaluator leaf = scalar(leafMax, true);
        best(true, bigint(7));
        // the bits of 1.0 as a long are far above 7, the bits of -1.0 far below: neither says anything about 7
        Assert.assertTrue(evaluate(leaf, leafMax, -1.0));
        Assert.assertTrue(evaluate(leaf, leafMax, 1.0));
    }

    @Test
    public void groupByKeepsALeafWhoseMaxBeatsANegativeBestOfItsGroup() throws Exception {
        ColumnRangeFilterValueAccessor groupMin = new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, true);
        ColumnRangeFilterValueAccessor groupMax = new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, false);
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, false);
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, true)).thenReturn(groupMin);
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, false)).thenReturn(groupMax);
        Mockito.when(provider.createRangeFilterValueAccessor(AGG, false)).thenReturn(leafMax);
        IColumnFilterEvaluator leaf =
                new PlaqueGroupByColumnFilterEvaluatorFactory(HANDLE, true, AGG, GROUP).create(provider);
        PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(JOB, HANDLE, true, 0).update(bigint(4), 0, 9, dbl(-5.0),
                0, 9);
        groupMin.setNormalizedValue(4);
        groupMax.setNormalizedValue(4);

        Assert.assertTrue("-1 beats -5", evaluate(leaf, leafMax, -1.0));
        Assert.assertFalse("-9 cannot beat -5", evaluate(leaf, leafMax, -9.0));
        Assert.assertTrue("3 beats -5", evaluate(leaf, leafMax, 3.0));
    }

    @Test
    public void crossTableKeepsADoubleLeafAboveANegativeBound() throws Exception {
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, false);
        // bound = best + build side = -3 + 2 = -1; a leaf is kept when its max is above the bound
        IColumnFilterEvaluator leaf = cross(leafMax, FilterDirection.GREATER, -3.0, 2.0);

        Assert.assertTrue("-0.5 is above -1", evaluate(leaf, leafMax, -0.5));
        Assert.assertFalse("-1 is not above -1", evaluate(leaf, leafMax, -1.0));
        Assert.assertFalse("-4 is not above -1", evaluate(leaf, leafMax, -4.0));
        Assert.assertTrue("2 is above -1", evaluate(leaf, leafMax, 2.0));
    }

    @Test
    public void crossTableKeepsADoubleLeafBelowANegativeBound() throws Exception {
        ColumnRangeFilterValueAccessor leafMin = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, true);
        IColumnFilterEvaluator leaf = cross(leafMin, FilterDirection.LESS, -3.0, 2.0);

        Assert.assertTrue("-4 is below -1", evaluate(leaf, leafMin, -4.0));
        Assert.assertFalse("-0.5 is not below -1", evaluate(leaf, leafMin, -0.5));
        Assert.assertFalse("2 is not below -1", evaluate(leaf, leafMin, 2.0));
    }

    @Test
    public void crossTableDoesNotRoundAFractionalBoundOnAnIntegerColumn() throws Exception {
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, false);
        // bound = -7.5 + 2 = -5.5
        IColumnFilterEvaluator above = cross(leafMax, FilterDirection.GREATER, -7.5, 2.0);
        leafMax.setNormalizedValue(-5);
        Assert.assertTrue("-5 is above -5.5", above.evaluate());
        leafMax.setNormalizedValue(-6);
        Assert.assertFalse("-6 is not above -5.5", above.evaluate());

        nextJob();
        ColumnRangeFilterValueAccessor leafMin = new ColumnRangeFilterValueAccessor(3, ATypeTag.BIGINT, true);
        // bound = 3.5 + 2 = 5.5
        IColumnFilterEvaluator below = cross(leafMin, FilterDirection.LESS, 3.5, 2.0);
        leafMin.setNormalizedValue(5);
        Assert.assertTrue("5 is below 5.5", below.evaluate());
        leafMin.setNormalizedValue(6);
        Assert.assertFalse("6 is not below 5.5", below.evaluate());
    }

    @Test
    public void scalarKeepsEveryLeafOfAFloatColumn() throws Exception {
        // a float best value has no stored form in the scalar filter, so nothing may be skipped
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.FLOAT, false);
        IColumnFilterEvaluator max = scalar(leafMax, true);
        best(true, flt(-5.0f));
        Assert.assertTrue("-1 beats -5", evaluate(max, leafMax, -1.0));
        Assert.assertTrue(evaluate(max, leafMax, -9.0));

        nextJob();
        ColumnRangeFilterValueAccessor leafMin = new ColumnRangeFilterValueAccessor(3, ATypeTag.FLOAT, true);
        IColumnFilterEvaluator min = scalar(leafMin, false);
        best(false, flt(10.0f));
        Assert.assertTrue("5 beats 10", evaluate(min, leafMin, 5.0));
    }

    /** A leaf of many groups is skipped when its best value cannot beat the weakest bound of its key range. */
    @Test
    public void groupBySkipsALeafOfManyGroupsBelowTheWeakestBoundOfItsRange() throws Exception {
        ColumnRangeFilterValueAccessor groupMin = new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, true);
        ColumnRangeFilterValueAccessor groupMax = new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, false);
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, false);
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, true)).thenReturn(groupMin);
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, false)).thenReturn(groupMax);
        Mockito.when(provider.createRangeFilterValueAccessor(AGG, false)).thenReturn(leafMax);
        IColumnFilterEvaluator leaf =
                new PlaqueGroupByColumnFilterEvaluatorFactory(HANDLE, true, AGG, GROUP).create(provider);
        org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState store =
                PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(JOB, HANDLE, true, 0);
        for (int k = 1; k <= 100; k++) {
            if (k != 70) {
                store.update(bigint(k), 0, 9, dbl(k == 30 ? 500.0 : 1200.0), 0, 9);
            }
        }
        groupMin.setNormalizedValue(10);
        groupMax.setNormalizedValue(50);
        Assert.assertFalse("400 cannot beat any bound of 10..50 (weakest 500)", evaluate(leaf, leafMax, 400.0));
        Assert.assertTrue("600 may beat group 30's bound of 500", evaluate(leaf, leafMax, 600.0));
        groupMin.setNormalizedValue(60);
        groupMax.setNormalizedValue(80);
        Assert.assertTrue("group 70 has no bound yet", evaluate(leaf, leafMax, 1.0));
        groupMin.setNormalizedValue(31);
        groupMax.setNormalizedValue(60);
        Assert.assertFalse("1000 cannot beat 1200", evaluate(leaf, leafMax, 1000.0));
    }

    /** Slots are reached by number: a leaf of a column of another kind of value is never looked up in them. */
    @Test
    public void groupByKeepsALeafWhenTheGroupColumnIsNotOfTheKeysKind() throws Exception {
        ColumnRangeFilterValueAccessor groupMin = new ColumnRangeFilterValueAccessor(1, ATypeTag.DOUBLE, true);
        ColumnRangeFilterValueAccessor groupMax = new ColumnRangeFilterValueAccessor(1, ATypeTag.DOUBLE, false);
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, false);
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, true)).thenReturn(groupMin);
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, false)).thenReturn(groupMax);
        Mockito.when(provider.createRangeFilterValueAccessor(AGG, false)).thenReturn(leafMax);
        IColumnFilterEvaluator leaf =
                new PlaqueGroupByColumnFilterEvaluatorFactory(HANDLE, true, AGG, GROUP).create(provider);
        PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(JOB, HANDLE, true, 0).update(bigint(4), 0, 9, dbl(50.0),
                0, 9);
        // the stored form 4 of the double column is not the group with BIGINT key 4
        groupMin.setNormalizedValue(4);
        groupMax.setNormalizedValue(4);
        Assert.assertTrue(evaluate(leaf, leafMax, 1.0));
    }

    @Test
    public void groupByMinKeepsALeafWhoseMinBeatsANegativeBestOfItsGroup() throws Exception {
        ColumnRangeFilterValueAccessor leafMin = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, true);
        IColumnFilterEvaluator leaf = group(leafMin, false, dbl(-5.0));

        Assert.assertTrue("-9 beats -5", evaluate(leaf, leafMin, -9.0));
        Assert.assertFalse("-1 cannot beat -5", evaluate(leaf, leafMin, -1.0));
    }

    @Test
    public void groupByKeepsALeafWhenTheBestValueHasNoStoredForm() throws Exception {
        ColumnRangeFilterValueAccessor floatMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.FLOAT, false);
        Assert.assertTrue("-1 beats -5", evaluate(group(floatMax, true, flt(-5.0f)), floatMax, -1.0));

        nextJob();
        ColumnRangeFilterValueAccessor floatMin = new ColumnRangeFilterValueAccessor(3, ATypeTag.FLOAT, true);
        Assert.assertTrue("5 beats 10", evaluate(group(floatMin, false, flt(10.0f)), floatMin, 5.0));

        nextJob();
        ColumnRangeFilterValueAccessor datetimeMin = new ColumnRangeFilterValueAccessor(3, ATypeTag.DATETIME, true);
        IColumnFilterEvaluator leaf = group(datetimeMin, false,
                ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_DATETIME_TYPE_TAG).putLong(1000).array());
        datetimeMin.setNormalizedValue(500);
        Assert.assertTrue("500 beats 1000", leaf.evaluate());
    }

    @Test
    public void groupByKeepsALeafWhenTheBestValueIsNotOfTheColumnType() throws Exception {
        ColumnRangeFilterValueAccessor leafMax = new ColumnRangeFilterValueAccessor(3, ATypeTag.DOUBLE, false);
        IColumnFilterEvaluator leaf = group(leafMax, true, bigint(7));
        Assert.assertTrue(evaluate(leaf, leafMax, -1.0));
        Assert.assertTrue(evaluate(leaf, leafMax, 1.0));
    }

    @Test
    public void groupByGetsNoLeafFilterWhenAColumnHasNoSingleStoredRange() throws Exception {
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, true))
                .thenReturn(new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, true));
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, false))
                .thenReturn(new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, false));
        Mockito.when(provider.createRangeFilterValueAccessor(AGG, false))
                .thenReturn(MissingColumnRangeFilterValueAccessor.INSTANCE);
        Assert.assertSame(TrueColumnFilterEvaluator.INSTANCE,
                new PlaqueGroupByColumnFilterEvaluatorFactory(HANDLE, true, AGG, GROUP).create(provider));
    }

    /** A leaf filter for group 4, whose best value is {@code best}; every leaf holds only group 4. */
    private static IColumnFilterEvaluator group(ColumnRangeFilterValueAccessor agg, boolean isMax, byte[] best)
            throws Exception {
        ColumnRangeFilterValueAccessor groupMin = new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, true);
        ColumnRangeFilterValueAccessor groupMax = new ColumnRangeFilterValueAccessor(1, ATypeTag.BIGINT, false);
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, true)).thenReturn(groupMin);
        Mockito.when(provider.createRangeFilterValueAccessor(GROUP, false)).thenReturn(groupMax);
        Mockito.when(provider.createRangeFilterValueAccessor(AGG, !isMax)).thenReturn(agg);
        IColumnFilterEvaluator leaf =
                new PlaqueGroupByColumnFilterEvaluatorFactory(HANDLE, isMax, AGG, GROUP).create(provider);
        PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(JOB, HANDLE, isMax, 0).update(bigint(4), 0, 9, best, 0,
                best.length);
        groupMin.setNormalizedValue(4);
        groupMax.setNormalizedValue(4);
        return leaf;
    }

    private static byte[] flt(float v) {
        return ByteBuffer.allocate(5).put(ATypeTag.SERIALIZED_FLOAT_TYPE_TAG).putFloat(v).array();
    }

    private static boolean evaluate(IColumnFilterEvaluator leaf, ColumnRangeFilterValueAccessor accessor, double value)
            throws Exception {
        accessor.setNormalizedValue(Double.doubleToLongBits(value));
        return leaf.evaluate();
    }

    private static IColumnFilterEvaluator scalar(ColumnRangeFilterValueAccessor accessor, boolean isMax)
            throws Exception {
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(AGG, !isMax)).thenReturn(accessor);
        return new PlaqueColumnFilterEvaluatorFactory(HANDLE, isMax, AGG).create(provider);
    }

    private static void best(boolean isMax, byte[] value) throws Exception {
        PlaqueThresholdRegistry.INSTANCE.getOrCreate(JOB, HANDLE, isMax).update(value, 0, value.length);
    }

    private static IColumnFilterEvaluator cross(ColumnRangeFilterValueAccessor accessor, FilterDirection direction,
            double best, double buildSide) throws Exception {
        boolean isMax = direction == FilterDirection.GREATER;
        best(isMax, dbl(best));
        PlaqueThresholdRegistry.INSTANCE.getOrCreateBuildSideMinState(JOB, BUILD_HANDLE, 1, true).publish(0, buildSide);
        FilterAccessorProvider provider = provider();
        Mockito.when(provider.createRangeFilterValueAccessor(AGG, !isMax)).thenReturn(accessor);
        return new PlaqueCrossExprColumnFilterEvaluatorFactory(HANDLE, BUILD_HANDLE, isMax, AGG, CombineOp.ADD,
                direction).create(provider);
    }

    private static FilterAccessorProvider provider() {
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        FilterAccessorProvider provider = Mockito.mock(FilterAccessorProvider.class);
        Mockito.when(provider.getTaskContext()).thenReturn(ctx);
        return provider;
    }

    private static byte[] dbl(double v) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG).putDouble(v).array();
    }

    private static byte[] bigint(long v) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(v).array();
    }
}
