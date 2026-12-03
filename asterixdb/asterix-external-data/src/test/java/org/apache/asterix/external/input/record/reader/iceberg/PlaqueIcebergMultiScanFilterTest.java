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
import java.util.HashMap;
import java.util.Map;

import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueMultiFilterRuntimeFactory.Term;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdState;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

/**
 * The multi-MIN file check, on the shape of JOB 6a: a probe file with movie_id (key of the keyword join, MIN(keyword)
 * judged by key) and, here, a title column judged by value (MIN(title)).
 */
public class PlaqueIcebergMultiScanFilterTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "movie_id", Types.LongType.get()),
            Types.NestedField.optional(2, "title", Types.StringType.get()));
    private static final String NODE = "nc1";
    private static final JobId JOB = new JobId(987654331L);

    @After
    public void cleanUp() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
    }

    private static byte[] string(String v) {
        byte[] utf8 = UTF8StringUtil.writeStringToBytes(v);
        byte[] b = new byte[utf8.length + 1];
        b[0] = ATypeTag.SERIALIZED_STRING_TYPE_TAG;
        System.arraycopy(utf8, 0, b, 1, utf8.length);
        return b;
    }

    private static IHyracksTaskContext ctx() {
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        Mockito.when(ctx.getJobletContext().getServiceContext().getNodeId()).thenReturn(NODE);
        return ctx;
    }

    /** Key term on movie_id (dead set "d"), value term on title; saturation of the key term's MIN optional. */
    private static PlaqueIcebergMultiScanFilter filter(byte[] keySaturation) {
        Term k = new Term();
        k.byKey = true;
        k.tauHandle = "t1";
        k.deadHandle = "d";
        k.deadSetKind = PlaqueDistinctState.ROARING;
        k.saturation = keySaturation;
        Term v = new Term();
        v.tauHandle = "t2";
        Map<String, String> c = new HashMap<>();
        c.put(IcebergOptions.PLAQUE_MULTI, Term.encode(new Term[] { k, v }, new String[] { "movie_id", "title" }));
        return PlaqueIcebergMultiScanFilter.create(c, SCHEMA, ctx());
    }

    private static PlaqueDistinctState dead() {
        return PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(JOB, "d", NODE, PlaqueDistinctState.ROARING);
    }

    private static void best(String handle, String v) throws Exception {
        PlaqueThresholdState s = PlaqueThresholdRegistry.INSTANCE.getOrCreate(JOB, handle, false, true);
        byte[] b = string(v);
        s.update(b, 0, b.length);
    }

    private static void buildKeys(long... keys) {
        Roaring64NavigableMap k = PlaqueDistinctState.newKeys();
        for (long x : keys) {
            k.addLong(x);
        }
        dead().setKeysPart(0, 1, k, false);
    }

    private static void deadKeys(long... keys) {
        for (long x : keys) {
            byte[] b = new byte[9];
            b[0] = ATypeTag.SERIALIZED_INT64_TYPE_TAG;
            ByteBuffer.wrap(b, 1, 8).putLong(x);
            dead().add(b, 0, 9);
        }
    }

    /** A file with movie_id in [lo, hi] (no nulls) and title in [tlo, thi]; null title bounds for none. */
    private static FileScanTask file(long lo, long hi, String tlo, String thi) {
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        Map<Integer, ByteBuffer> upper = new HashMap<>();
        lower.put(1, Conversions.toByteBuffer(Types.LongType.get(), lo));
        upper.put(1, Conversions.toByteBuffer(Types.LongType.get(), hi));
        if (tlo != null) {
            lower.put(2, Conversions.toByteBuffer(Types.StringType.get(), tlo));
            upper.put(2, Conversions.toByteBuffer(Types.StringType.get(), thi));
        }
        Map<Integer, Long> nulls = new HashMap<>();
        nulls.put(1, 0L);
        DataFile f = Mockito.mock(DataFile.class);
        Mockito.when(f.lowerBounds()).thenReturn(lower);
        Mockito.when(f.upperBounds()).thenReturn(upper);
        Mockito.when(f.nullValueCounts()).thenReturn(nulls);
        FileScanTask task = Mockito.mock(FileScanTask.class);
        Mockito.when(task.file()).thenReturn(f);
        return task;
    }

    @Test
    public void noFilterWithoutTheOption() {
        Assert.assertNull(PlaqueIcebergMultiScanFilter.create(new HashMap<>(), SCHEMA, ctx()));
    }

    @Test
    public void aFileWhoseKeysHaveNoBuildRowIsSkipped() {
        PlaqueIcebergMultiScanFilter f = filter(null);
        Assert.assertFalse("build keys not known yet", f.skip(file(11, 19, "a", "z")));
        buildKeys(10, 20);
        Assert.assertTrue(f.skip(file(11, 19, "a", "z")));
        Assert.assertFalse(f.skip(file(11, 20, "a", "z")));
    }

    @Test
    public void aFileIsSkippedOnlyWhenEveryTermIsDead() throws Exception {
        PlaqueIcebergMultiScanFilter f = filter(null);
        buildKeys(10, 15, 20);
        deadKeys(10, 15, 20);
        Assert.assertFalse("no best title yet", f.skip(file(10, 20, "n", "z")));
        best("t2", "m");
        Assert.assertTrue(f.skip(file(10, 20, "n", "z")));
        Assert.assertTrue("equal to the best cannot beat it", f.skip(file(10, 20, "m", "z")));
        Assert.assertFalse("a title below m is possible", f.skip(file(10, 20, "b", "z")));
        Assert.assertFalse("no title bounds", f.skip(file(10, 20, null, null)));
    }

    @Test
    public void anAliveKeyKeepsTheFile() throws Exception {
        PlaqueIcebergMultiScanFilter f = filter(null);
        buildKeys(10, 15, 20);
        deadKeys(10, 20);
        best("t2", "m");
        Assert.assertFalse(f.skip(file(10, 20, "n", "z")));
        Assert.assertTrue(f.skip(file(16, 20, "n", "z")));
    }

    @Test
    public void aSaturatedTermNeedsNoBound() throws Exception {
        PlaqueIcebergMultiScanFilter f = filter(string("a"));
        buildKeys(10, 15, 20);
        best("t2", "m");
        Assert.assertFalse(f.skip(file(10, 20, "n", "z")));
        best("t1", "a");
        Assert.assertTrue("MIN(keyword) cannot go below 'a'", f.skip(file(10, 20, "n", "z")));
        Assert.assertFalse(f.allDone());
        best("t2", "a");
        Assert.assertFalse("the title term has no saturation", f.allDone());
    }

    @Test
    public void theScanStopsWhenEveryTermIsDoneForGood() throws Exception {
        PlaqueIcebergMultiScanFilter f = filter(string("a"));
        Assert.assertFalse(f.allDone());
        best("t1", "a");
        Assert.assertFalse(f.allDone());
        Term k = new Term();
        k.byKey = true;
        k.tauHandle = "t1";
        k.deadHandle = "d";
        k.deadSetKind = PlaqueDistinctState.ROARING;
        Term k2 = new Term();
        k2.byKey = true;
        k2.tauHandle = "t3";
        k2.deadHandle = "d";
        k2.deadSetKind = PlaqueDistinctState.ROARING;
        Map<String, String> c = new HashMap<>();
        c.put(IcebergOptions.PLAQUE_MULTI, Term.encode(new Term[] { k, k2 }, new String[] { "movie_id", "movie_id" }));
        PlaqueIcebergMultiScanFilter both = PlaqueIcebergMultiScanFilter.create(c, SCHEMA, ctx());
        Assert.assertFalse(both.allDone());
        dead().setPartDone(0, 1, false);
        Assert.assertTrue(both.allDone());
    }
}
