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
package org.apache.asterix.external.input.record.reader.iceberg;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

public class PlaqueIcebergDistinctScanFilterTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "k", Types.LongType.get()),
            Types.NestedField.optional(2, "d", Types.DoubleType.get()),
            Types.NestedField.optional(3, "i", Types.IntegerType.get()),
            Types.NestedField.optional(4, "s", Types.StringType.get()));
    private static final String HANDLE = "h";
    private static final String NODE = "nc1";
    private static final JobId JOB = new JobId(987654322L);

    @After
    public void cleanUp() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
    }

    @Test
    public void onlyTopLevelLongAndStringColumnsAreSupported() {
        Assert.assertNotNull(PlaqueIcebergDistinctScanFilter.supportedField(SCHEMA, "k"));
        Assert.assertNotNull(PlaqueIcebergDistinctScanFilter.supportedField(SCHEMA, "s"));
        Assert.assertNull(PlaqueIcebergDistinctScanFilter.supportedField(SCHEMA, "d"));
        Assert.assertNull(PlaqueIcebergDistinctScanFilter.supportedField(SCHEMA, "i"));
        Assert.assertNull(PlaqueIcebergDistinctScanFilter.supportedField(SCHEMA, "missing"));
        Assert.assertNull(PlaqueIcebergDistinctScanFilter.supportedField(SCHEMA, null));
    }

    @Test
    public void noFilterWithoutHandleOrSupportedColumn() {
        Assert.assertNull(PlaqueIcebergDistinctScanFilter.create(new HashMap<>(), SCHEMA, ctx()));
        Assert.assertNull(filter("d", PlaqueDistinctState.ROARING, 3));
        Assert.assertNotNull(filter("k", PlaqueDistinctState.ROARING, 3));
    }

    @Test
    public void aFileIsSkippedOnlyWhenEveryValueBetweenItsBoundsIsSeen() {
        for (String kind : new String[] { PlaqueDistinctState.FLAT, PlaqueDistinctState.ROARING }) {
            PlaqueIcebergDistinctScanFilter f = filter("k", kind, 2);
            Assert.assertFalse(f.allSeen(task(10, 20, 0L)));
            addLongs(kind, 10, 20);
            Assert.assertTrue(kind, f.allSeen(task(10, 20, 0L)));
            Assert.assertTrue(kind, f.allSeen(task(12, 12, 0L)));
            Assert.assertFalse(kind, f.allSeen(task(10, 21, 0L)));
            Assert.assertFalse(kind, f.allSeen(task(9, 20, 0L)));
            cleanUp();
        }
    }

    @Test
    public void theHashSetSkipsOnlyAFileWithASingleValue() {
        PlaqueIcebergDistinctScanFilter f = filter("k", PlaqueDistinctState.HASH, 2);
        addLongs(PlaqueDistinctState.HASH, 10, 20);
        Assert.assertFalse(f.allSeen(task(10, 20, 0L)));
        Assert.assertTrue(f.allSeen(task(15, 15, 0L)));
        Assert.assertFalse(f.allSeen(task(21, 21, 0L)));
    }

    @Test
    public void aFileWithNullsOrWithoutStatisticsIsRead() {
        PlaqueIcebergDistinctScanFilter f = filter("k", PlaqueDistinctState.ROARING, 2);
        addLongs(PlaqueDistinctState.ROARING, 10, 20);
        Assert.assertTrue(f.allSeen(task(10, 20, 0L)));
        Assert.assertFalse("nulls are never recorded", f.allSeen(task(10, 20, 1L)));
        Assert.assertFalse("unknown null count", f.allSeen(task(10, 20, null)));
        Assert.assertFalse(f.allSeen(task(longBounds(10), null, Collections.singletonMap(1, 0L))));
        Assert.assertFalse(f.allSeen(task(null, longBounds(20), Collections.singletonMap(1, 0L))));
        Assert.assertFalse(f.allSeen(task(Collections.emptyMap(), Collections.emptyMap(), null)));
    }

    @Test
    public void noFileIsSkippedBelowLevelTwoOrOnAStringColumn() {
        addLongs(PlaqueDistinctState.ROARING, 10, 20);
        Assert.assertFalse(filter("k", PlaqueDistinctState.ROARING, 0).allSeen(task(10, 20, 0L)));
        Assert.assertFalse(filter("k", PlaqueDistinctState.ROARING, 1).allSeen(task(10, 20, 0L)));
        Assert.assertTrue(filter("k", PlaqueDistinctState.ROARING, 3).allSeen(task(10, 20, 0L)));
        Assert.assertFalse(filter("s", PlaqueDistinctState.ROARING, 3).allSeen(task(10, 20, 0L)));
    }

    @Test
    public void notInIsSentOnlyAtLevelThreeAndOnlyForANonEmptySetWithinTheLimit() {
        for (String kind : new String[] { PlaqueDistinctState.HASH, PlaqueDistinctState.FLAT,
                PlaqueDistinctState.ROARING }) {
            Assert.assertNull("empty set", filter("k", kind, 3).rowGroupFilter());
            addLongs(kind, 1, 3);
            Assert.assertNull(filter("k", kind, 2).rowGroupFilter());
            Expression e = filter("k", kind, 3).rowGroupFilter();
            Assert.assertEquals(Expression.Operation.NOT_IN, ((UnboundPredicate<?>) e).op());
            Assert.assertEquals("k", ((UnboundPredicate<?>) e).ref().name());
            Assert.assertEquals(3, ((UnboundPredicate<?>) e).literals().size());
            Assert.assertNull("more values than the limit", filter("k", kind, 3, 2).rowGroupFilter());
            cleanUp();
        }
    }

    @Test
    public void notInCarriesStringsForAStringColumn() {
        PlaqueDistinctState state = state(PlaqueDistinctState.ROARING);
        for (String v : new String[] { "AIR", "MAIL" }) {
            byte[] utf8 = UTF8StringUtil.writeStringToBytes(v);
            byte[] b = ByteBuffer.allocate(utf8.length + 1).put(ATypeTag.SERIALIZED_STRING_TYPE_TAG).put(utf8).array();
            state.add(b, 0, b.length);
        }
        UnboundPredicate<?> e = (UnboundPredicate<?>) filter("s", PlaqueDistinctState.ROARING, 3).rowGroupFilter();
        Assert.assertEquals(Expression.Operation.NOT_IN, e.op());
        Assert.assertEquals(2, e.literals().size());
        Assert.assertTrue(e.literals().stream().anyMatch(l -> "MAIL".contentEquals((CharSequence) l.value())));
    }

    private static PlaqueDistinctState state(String kind) {
        return PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(JOB, HANDLE, NODE, kind);
    }

    private static void addLongs(String kind, long from, long to) {
        PlaqueDistinctState state = state(kind);
        for (long v = from; v <= to; v++) {
            byte[] b = ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(v).array();
            state.add(b, 0, b.length);
        }
    }

    private static PlaqueIcebergDistinctScanFilter filter(String field, String kind, int level) {
        return filter(field, kind, level, 10_000);
    }

    private static PlaqueIcebergDistinctScanFilter filter(String field, String kind, int level, int notInMax) {
        Map<String, String> c = new HashMap<>();
        c.put(IcebergOptions.PLAQUE_DISTINCT_HANDLE, HANDLE);
        c.put(IcebergOptions.PLAQUE_DISTINCT_FIELD, field);
        c.put(IcebergOptions.PLAQUE_DISTINCT_SET, kind);
        c.put(IcebergOptions.PLAQUE_DISTINCT_LEVEL, String.valueOf(level));
        c.put(IcebergOptions.PLAQUE_DISTINCT_NOTINMAX, String.valueOf(notInMax));
        // the range of the column, as the compiler announces it for the flat bitmap
        c.put(IcebergOptions.PLAQUE_DISTINCT_MIN, "0");
        c.put(IcebergOptions.PLAQUE_DISTINCT_MAX, "1000");
        return PlaqueIcebergDistinctScanFilter.create(c, SCHEMA, ctx());
    }

    private static IHyracksTaskContext ctx() {
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        Mockito.when(ctx.getJobletContext().getServiceContext().getNodeId()).thenReturn(NODE);
        return ctx;
    }

    private static Map<Integer, ByteBuffer> longBounds(long value) {
        return Collections.singletonMap(1, Conversions.toByteBuffer(Types.LongType.get(), value));
    }

    private static FileScanTask task(long lower, long upper, Long nulls) {
        return task(longBounds(lower), longBounds(upper), nulls == null ? null : Collections.singletonMap(1, nulls));
    }

    private static FileScanTask task(Map<Integer, ByteBuffer> lower, Map<Integer, ByteBuffer> upper,
            Map<Integer, Long> nullCounts) {
        DataFile file = Mockito.mock(DataFile.class);
        Mockito.when(file.lowerBounds()).thenReturn(lower);
        Mockito.when(file.upperBounds()).thenReturn(upper);
        Mockito.when(file.nullValueCounts()).thenReturn(nullCounts);
        FileScanTask task = Mockito.mock(FileScanTask.class);
        Mockito.when(task.file()).thenReturn(file);
        return task;
    }
}
