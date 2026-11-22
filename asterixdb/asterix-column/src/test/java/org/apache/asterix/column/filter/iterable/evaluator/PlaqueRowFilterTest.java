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
import java.util.Collections;
import java.util.List;

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.asterix.column.filter.TrueColumnFilterEvaluator;
import org.apache.asterix.column.filter.iterable.ColumnFilterEvaluatorContext;
import org.apache.asterix.column.filter.iterable.IColumnIterableFilterEvaluator;
import org.apache.asterix.column.values.IColumnValuesReader;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdState;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/** The combined PLAQUE row filter of a native columnar scan and its MAX / MIN row test. */
public class PlaqueRowFilterTest {

    private static final ARecordType PATH =
            new ARecordType("p", new String[] { "x" }, new IAType[] { BuiltinType.ANY }, false);
    private static final String HANDLE = "h";
    private static final JobId JOB = new JobId(987654331L);
    private static final byte[] TRUE = { ATypeTag.SERIALIZED_BOOLEAN_TYPE_TAG, 1 };
    private static final byte[] FALSE = { ATypeTag.SERIALIZED_BOOLEAN_TYPE_TAG, 0 };
    private static final byte[] NULL = { ATypeTag.SERIALIZED_NULL_TYPE_TAG };
    private static final byte[] MISSING = { ATypeTag.SERIALIZED_MISSING_TYPE_TAG };

    @After
    public void cleanUp() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
    }

    // ---- combining the WHERE with the tests ----

    @Test
    public void aRowIsKeptOnlyWhenTheWhereAndEveryTestKeepIt() throws Exception {
        byte[][] where = new byte[1][];
        boolean[] t1 = new boolean[1];
        boolean[] t2 = new boolean[1];
        int[] asked = new int[1];
        IScalarEvaluator all = PlaqueRowFilterEvaluatorFactory.and(constant(where),
                new IScalarEvaluator[] { counting(t1, asked), counting(t2, asked) });

        where[0] = TRUE;
        t1[0] = true;
        t2[0] = true;
        Assert.assertTrue(eval(all));
        t2[0] = false;
        Assert.assertFalse("second test drops", eval(all));
        t1[0] = false;
        asked[0] = 0;
        Assert.assertFalse("first test drops", eval(all));
        Assert.assertEquals("stops at the first test that drops", 1, asked[0]);

        t1[0] = true;
        t2[0] = true;
        asked[0] = 0;
        where[0] = FALSE;
        Assert.assertFalse("WHERE false drops", eval(all));
        where[0] = NULL;
        Assert.assertFalse("WHERE null drops", eval(all));
        where[0] = MISSING;
        Assert.assertFalse("WHERE missing drops", eval(all));
        Assert.assertEquals("no test is asked for a row the WHERE drops", 0, asked[0]);
    }

    @Test
    public void withoutAWhereOnlyTheTestsDecide() throws Exception {
        boolean[] t = { true };
        IScalarEvaluator all =
                PlaqueRowFilterEvaluatorFactory.and(null, new IScalarEvaluator[] { counting(t, new int[1]) });
        Assert.assertTrue(eval(all));
        t[0] = false;
        Assert.assertFalse(eval(all));
    }

    @Test
    public void theEvaluatorFollowsTheReaders() throws Exception {
        IColumnValuesReader flat = reader(false);
        IColumnValuesReader repeated = reader(true);
        IPlaqueRowTest keepAll = (p, c) -> (tuple, r) -> PlaqueRowFilterEvaluatorFactory.keep(r, true);
        Assert.assertSame("component without the columns", TrueColumnFilterEvaluator.INSTANCE,
                create(Collections.emptyList(), keepAll));
        Assert.assertTrue(create(List.of(flat), keepAll) instanceof ColumnIterableFilterEvaluator);
        Assert.assertTrue(create(List.of(flat, repeated), keepAll) instanceof ColumnarRepeatedIterableFilterEvaluator);
    }

    @Test
    public void theWhereIsBuiltFromTheSameContext() throws Exception {
        IScalarEvaluatorFactory where = Mockito.mock(IScalarEvaluatorFactory.class);
        ColumnFilterEvaluatorContext context = context(List.of(reader(false)));
        Mockito.when(where.createScalarEvaluator(context)).thenReturn(constant(new byte[][] { TRUE }));
        new PlaqueRowFilterEvaluatorFactory(where, List.of()).create(context);
        Mockito.verify(where).createScalarEvaluator(context);
    }

    // ---- MAX / MIN row test ----

    @Test
    public void maxDropsEqualAndWorseValuesAndKeepsBetterOnes() throws Exception {
        PlaqueThresholdState state = PlaqueThresholdRegistry.INSTANCE.getOrCreate(JOB, HANDLE, true);
        byte[][] current = new byte[1][];
        IScalarEvaluator test = PlaqueMinMaxRowTest.canBeat(constant(current), state);

        current[0] = bigint(5);
        Assert.assertTrue("no best value yet", eval(test));
        state.update(bigint(10), 0, 9);
        Assert.assertFalse("worse", eval(test));
        current[0] = bigint(10);
        Assert.assertFalse("equal", eval(test));
        current[0] = bigint(11);
        Assert.assertTrue("better", eval(test));
        current[0] = NULL;
        Assert.assertTrue("null kept", eval(test));
        current[0] = MISSING;
        Assert.assertTrue("missing kept", eval(test));
        current[0] = dbl(10.5);
        Assert.assertTrue("a double beating a bigint best value", eval(test));
        current[0] = dbl(9.5);
        Assert.assertFalse(eval(test));

        state.update(bigint(20), 0, 9);
        current[0] = bigint(11);
        Assert.assertFalse("dropped once the best value moves past it", eval(test));
        Assert.assertEquals(7, state.scanRowsTested.sum());
        Assert.assertEquals(4, state.scanRowsDropped.sum());
    }

    @Test
    public void minDropsEqualAndWorseValuesAndKeepsBetterOnes() throws Exception {
        PlaqueThresholdState state = PlaqueThresholdRegistry.INSTANCE.getOrCreate(JOB, HANDLE, false);
        byte[][] current = new byte[1][];
        IScalarEvaluator test = PlaqueMinMaxRowTest.canBeat(constant(current), state);
        state.update(string("MAIL"), 0, string("MAIL").length);
        current[0] = string("AIR");
        Assert.assertTrue("better", eval(test));
        current[0] = string("MAIL");
        Assert.assertFalse("equal", eval(test));
        current[0] = string("TRUCK");
        Assert.assertFalse("worse", eval(test));
    }

    @Test
    public void aColumnHoldingArraysKeepsEveryRowAndCountsADecline() throws Exception {
        PlaqueThresholdState state = PlaqueThresholdRegistry.INSTANCE.getOrCreate(JOB, HANDLE, true);
        state.update(bigint(10), 0, 9);
        FilterAccessorProvider provider = Mockito.mock(FilterAccessorProvider.class);
        List<IColumnValuesReader> readers = List.of(reader(true));
        Mockito.when(provider.getOrCreateColumnReaders(PATH)).thenReturn(readers);
        Mockito.when(provider.createColumnAccessEvaluator(PATH)).thenReturn(constant(new byte[][] { bigint(1) }));
        Assert.assertNull("not used on this component",
                new PlaqueMinMaxRowTest(HANDLE, true, PATH, false).create(provider, taskContext()));
        Assert.assertEquals(1, state.scanRowTestDeclines.sum());
        Assert.assertEquals(0, state.scanRowsDropped.sum());
    }

    @Test
    public void withoutATaskContextTheTestIsNotUsed() throws Exception {
        FilterAccessorProvider provider = Mockito.mock(FilterAccessorProvider.class);
        List<IColumnValuesReader> readers = List.of(reader(false));
        Mockito.when(provider.getOrCreateColumnReaders(PATH)).thenReturn(readers);
        Mockito.when(provider.createColumnAccessEvaluator(PATH)).thenReturn(constant(new byte[][] { bigint(1) }));
        Assert.assertNull(new PlaqueMinMaxRowTest(HANDLE, true, PATH, false).create(provider, null));
    }

    @Test
    public void aFlatColumnUsesTheSharedBestValue() throws Exception {
        PlaqueThresholdState state = PlaqueThresholdRegistry.INSTANCE.getOrCreate(JOB, HANDLE, true);
        state.update(bigint(10), 0, 9);
        FilterAccessorProvider provider = Mockito.mock(FilterAccessorProvider.class);
        List<IColumnValuesReader> readers = List.of(reader(false));
        Mockito.when(provider.getOrCreateColumnReaders(PATH)).thenReturn(readers);
        Mockito.when(provider.createColumnAccessEvaluator(PATH)).thenReturn(constant(new byte[][] { bigint(3) }));
        Assert.assertFalse(eval(new PlaqueMinMaxRowTest(HANDLE, true, PATH, false).create(provider, taskContext())));
        Assert.assertTrue("keep all, next to a page skip with the row test off",
                eval(new PlaqueMinMaxRowTest(HANDLE, true, PATH, true).create(provider, taskContext())));
        Mockito.verify(provider, Mockito.times(2)).createColumnAccessEvaluator(PATH);
    }

    @Test
    public void withNoWhereAndNoTestLeftThereIsNoRowFilter() throws Exception {
        IPlaqueRowTest declined = (p, c) -> null;
        Assert.assertSame(TrueColumnFilterEvaluator.INSTANCE, create(List.of(reader(true)), declined));
        ColumnFilterEvaluatorContext context = context(List.of(reader(false)));
        IScalarEvaluatorFactory where = Mockito.mock(IScalarEvaluatorFactory.class);
        Mockito.when(where.createScalarEvaluator(context)).thenReturn(constant(new byte[][] { TRUE }));
        Assert.assertTrue("a WHERE still needs its filter",
                new PlaqueRowFilterEvaluatorFactory(where, List.of(declined))
                        .create(context) instanceof ColumnIterableFilterEvaluator);
    }

    @Test
    public void theJobStateStaysUntilTheLastTupleFilterCloses() {
        PlaqueThresholdState state = PlaqueThresholdRegistry.INSTANCE.getOrCreate(JOB, HANDLE, true);
        PlaqueThresholdRegistry.INSTANCE.openFilter(JOB);
        PlaqueThresholdRegistry.INSTANCE.openFilter(JOB);
        PlaqueThresholdRegistry.INSTANCE.releaseFilter(JOB);
        Assert.assertSame("one filter still open", state, PlaqueThresholdRegistry.INSTANCE.get(JOB, HANDLE));
        PlaqueThresholdRegistry.INSTANCE.releaseFilter(JOB);
        Assert.assertNull("last filter closed", PlaqueThresholdRegistry.INSTANCE.get(JOB, HANDLE));
    }

    // ---- helpers ----

    private static IColumnIterableFilterEvaluator create(List<IColumnValuesReader> readers, IPlaqueRowTest test)
            throws Exception {
        return new PlaqueRowFilterEvaluatorFactory(null, List.of(test)).create(context(readers));
    }

    private static ColumnFilterEvaluatorContext context(List<IColumnValuesReader> readers) {
        FilterAccessorProvider provider = Mockito.mock(FilterAccessorProvider.class);
        Mockito.when(provider.getFilterColumnReaders()).thenReturn(readers);
        ColumnFilterEvaluatorContext context = Mockito.mock(ColumnFilterEvaluatorContext.class);
        Mockito.when(context.getFilterAccessorProvider()).thenReturn(provider);
        return context;
    }

    private static IColumnValuesReader reader(boolean repeated) {
        IColumnValuesReader r = Mockito.mock(IColumnValuesReader.class);
        Mockito.when(r.isRepeated()).thenReturn(repeated);
        return r;
    }

    private static IHyracksTaskContext taskContext() {
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        return ctx;
    }

    private static IScalarEvaluator constant(byte[][] value) {
        return (tuple, result) -> result.set(value[0], 0, value[0].length);
    }

    private static IScalarEvaluator counting(boolean[] keep, int[] asked) {
        return (tuple, result) -> {
            asked[0]++;
            PlaqueRowFilterEvaluatorFactory.keep(result, keep[0]);
        };
    }

    private static boolean eval(IScalarEvaluator e) throws Exception {
        IPointable r = new VoidPointable();
        e.evaluate(null, r);
        Assert.assertEquals(ATypeTag.SERIALIZED_BOOLEAN_TYPE_TAG, r.getByteArray()[r.getStartOffset()]);
        return r.getByteArray()[r.getStartOffset() + 1] != 0;
    }

    private static byte[] bigint(long v) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(v).array();
    }

    private static byte[] dbl(double v) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG).putDouble(v).array();
    }

    private static byte[] string(String v) {
        byte[] utf8 = UTF8StringUtil.writeStringToBytes(v);
        return ByteBuffer.allocate(utf8.length + 1).put(ATypeTag.SERIALIZED_STRING_TYPE_TAG).put(utf8).array();
    }
}
