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
import org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/** GROUP BY MAX/MIN file skipping of an Iceberg scan by the weakest bound over a file's key range. */
public class PlaqueIcebergGroupScanFilterTest {
    private static final String HANDLE = "g";
    private static long jobNumber = 987654400L;
    private static JobId JOB = new JobId(jobNumber);
    // field 1: optional long key, 2: required int key, 3: double value, 4: long value
    private static final Schema SCHEMA = new Schema(Types.NestedField.optional(1, "k", Types.LongType.get()),
            Types.NestedField.required(2, "ik", Types.IntegerType.get()),
            Types.NestedField.optional(3, "v", Types.DoubleType.get()),
            Types.NestedField.optional(4, "lv", Types.LongType.get()),
            Types.NestedField.optional(5, "sv", Types.StringType.get()));

    @After
    public void cleanUp() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
        JOB = new JobId(++jobNumber);
    }

    @Test
    public void skipsAFileThatCannotBeatTheWeakestBoundOfItsRange() {
        PlaqueIcebergGroupScanFilter f = filter(true, "k", "v");
        bounds(true, 1, 100, 1200.0, 30, 500.0);
        FileScanTask below = task(1, 10, 50, 3, 400.0, 0L, 0L);
        Object w = f.weakest(below);
        Assert.assertEquals(500.0, (Double) w, 0);
        Assert.assertTrue(f.cannotBeat(f.valueBound(below), w));
        FileScanTask above = task(1, 10, 50, 3, 600.0, 0L, 0L);
        Assert.assertFalse(f.cannotBeat(f.valueBound(above), f.weakest(above)));
        Assert.assertEquals(org.apache.iceberg.expressions.Expression.Operation.GT, f.rowGroupFilter(w).op());
    }

    /** Rows with a null key are left out of the manifest's key bounds: such a file must be read in full. */
    @Test
    public void readsAFileWithNullKeysInFull() {
        PlaqueIcebergGroupScanFilter f = filter(true, "k", "v");
        bounds(true, 1, 100, 1200.0, -1, 0);
        Assert.assertNull(f.weakest(task(1, 10, 50, 3, 400.0, 5L, 0L)));
        Assert.assertNull("no null count known", f.weakest(task(1, 10, 50, 3, 400.0, null, 0L)));
        Assert.assertNotNull(f.weakest(task(1, 10, 50, 3, 400.0, 0L, 0L)));
    }

    @Test
    public void aRequiredIntKeyNeedsNoNullCount() {
        PlaqueIcebergGroupScanFilter f = filter(true, "ik", "v");
        bounds(true, 1, 100, 1200.0, -1, 0);
        Assert.assertNotNull(f.weakest(task(2, 10, 50, 3, 400.0, null, 0L)));
    }

    @Test
    public void aKeyWithoutABoundOrOutsideTheStoreGivesNothing() {
        PlaqueIcebergGroupScanFilter f = filter(true, "k", "v");
        bounds(true, 1, 100, 1200.0, 70, -1);
        Assert.assertNull("key 70 has no bound", f.weakest(task(1, 60, 80, 3, 1.0, 0L, 0L)));
        Assert.assertNull("keys beyond the slots", f.weakest(task(1, 90, 5_000_000, 3, 1.0, 0L, 0L)));
    }

    @Test
    public void aFileThatMayHoldNaNIsReadInFull() {
        PlaqueIcebergGroupScanFilter f = filter(true, "k", "v");
        bounds(true, 1, 100, 1200.0, -1, 0);
        Assert.assertNull(f.valueBound(task(1, 10, 50, 3, 400.0, 0L, 2L)));
        Assert.assertNull(f.valueBound(task(1, 10, 50, 3, 400.0, 0L, null)));
    }

    @Test
    public void minSkipsAFileAboveTheWeakestBound() {
        PlaqueIcebergGroupScanFilter f = filter(false, "k", "v");
        bounds(false, 1, 100, 10.0, 30, 50.0); // weakest for MIN: the highest bound
        FileScanTask t = task(1, 10, 50, 3, 60.0, 0L, 0L);
        Assert.assertTrue(f.cannotBeat(f.valueBound(t), f.weakest(t)));
        FileScanTask u = task(1, 10, 50, 3, 40.0, 0L, 0L);
        Assert.assertFalse(f.cannotBeat(f.valueBound(u), f.weakest(u)));
    }

    /** MIN of a group that has seen only NaN: no expression can be built from NaN, so the file is read in full. */
    @Test
    public void aNaNWeakestBoundGivesNothing() {
        PlaqueIcebergGroupScanFilter f = filter(false, "k", "v");
        bounds(false, 1, 100, 10.0, 30, Double.NaN);
        Assert.assertNull(f.weakest(task(1, 10, 50, 3, 60.0, 0L, 0L)));
    }

    @Test
    public void storeOfAnotherValueTypeGivesNothing() {
        PlaqueIcebergGroupScanFilter f = filter(true, "k", "lv");
        bounds(true, 1, 100, 1200.0, -1, 0); // the store holds doubles, the column is long
        Assert.assertNull(f.weakest(task(1, 10, 50, 4, 400L, 0L, null)));
    }

    // ---- string values ----

    @Test
    public void stringValueSkipsAFileThatCannotBeatTheWeakestBoundOfItsRange() {
        PlaqueIcebergGroupScanFilter f = filter(true, "k", "sv");
        stringBounds(true, 1, 100, "1995-06-17", 30, "1993-01-01");
        FileScanTask below = task(1, 10, 50, 5, "1992-12-31", 0L, null);
        Object w = f.weakest(below);
        Assert.assertEquals("the weakest bound of keys 10 to 50 is the one of key 30", "1993-01-01", w);
        Assert.assertTrue(f.cannotBeat(f.valueBound(below), w));
        FileScanTask equal = task(1, 10, 50, 5, "1993-01-01", 0L, null);
        Assert.assertTrue("ties are dropped", f.cannotBeat(f.valueBound(equal), f.weakest(equal)));
        FileScanTask above = task(1, 10, 50, 5, "1993-01-02", 0L, null);
        Assert.assertFalse(f.cannotBeat(f.valueBound(above), f.weakest(above)));
        FileScanTask otherKeys = task(1, 40, 50, 5, "1994-01-01", 0L, null);
        Assert.assertEquals("1995-06-17", f.weakest(otherKeys));
        Assert.assertTrue(f.cannotBeat(f.valueBound(otherKeys), f.weakest(otherKeys)));
        Assert.assertEquals(org.apache.iceberg.expressions.Expression.Operation.GT, f.rowGroupFilter(w).op());
    }

    @Test
    public void stringValueMinSkipsAFileAboveTheWeakestBound() {
        PlaqueIcebergGroupScanFilter f = filter(false, "k", "sv");
        stringBounds(false, 1, 100, "1992-01-02", 30, "1994-05-05");
        FileScanTask t = task(1, 10, 50, 5, "1994-05-06", 0L, null);
        Assert.assertEquals("1994-05-05", f.weakest(t));
        Assert.assertTrue(f.cannotBeat(f.valueBound(t), f.weakest(t)));
        Assert.assertEquals(org.apache.iceberg.expressions.Expression.Operation.LT,
                f.rowGroupFilter(f.weakest(t)).op());
    }

    @Test
    public void stringValueNeedsABoundForEveryKeyOfTheRangeAndNoNullKey() {
        PlaqueIcebergGroupScanFilter f = filter(true, "k", "sv");
        stringBounds(true, 1, 100, "1995-06-17", 30, null); // key 30 has no bound
        Assert.assertNull(f.weakest(task(1, 10, 50, 5, "1990-01-01", 0L, null)));
        Assert.assertNotNull(f.weakest(task(1, 31, 50, 5, "1990-01-01", 0L, null)));
        Assert.assertNull("null keys in the file", f.weakest(task(1, 31, 50, 5, "1990-01-01", 3L, null)));
        Assert.assertNull("outside the store", f.weakest(task(1, 31, 500, 5, "1990-01-01", 0L, null)));
    }

    @Test
    public void stringValueWithACharacterTheSortOrdersDisagreeOnIsNotSkipped() {
        PlaqueIcebergGroupScanFilter f = filter(false, "k", "sv");
        stringBounds(false, 1, 100, "\uFF21\uFF21", -1, null);
        FileScanTask t = task(1, 10, 50, 5, "\uFF21\uFF22\uFF23", 0L, null);
        Assert.assertNotNull(f.weakest(t));
        Assert.assertFalse(f.cannotBeat(f.valueBound(t), f.weakest(t)));
        Assert.assertTrue(PlaqueIcebergScanFilter.orderUnsafe(f.valueBound(t), f.weakest(t)));
    }

    @Test
    public void aStoreOfNumbersGivesNothingForAStringColumnAndTheReverse() {
        PlaqueIcebergGroupScanFilter onString = filter(true, "k", "sv");
        bounds(true, 1, 100, 1200.0, -1, 0); // the store holds doubles
        Assert.assertNull(onString.weakest(task(1, 10, 50, 5, "a", 0L, null)));
        cleanUp();
        PlaqueIcebergGroupScanFilter onDouble = filter(true, "k", "v");
        stringBounds(true, 1, 100, "m", -1, null); // the store holds strings
        Assert.assertNull(onDouble.weakest(task(1, 10, 50, 3, 400.0, 0L, 0L)));
    }

    /** Keys from..to get the string bound {@code all}, except key {@code special}: {@code value}, or none if null. */
    private static void stringBounds(boolean isMax, int from, int to, String all, int special, String value) {
        PlaqueGroupThresholdState s = PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(JOB, HANDLE, isMax, 0);
        for (int k = from; k <= to; k++) {
            if (k == special && value == null) {
                continue;
            }
            byte[] kb = ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(k).array();
            byte[] utf8 = org.apache.hyracks.util.string.UTF8StringUtil.writeStringToBytes(k == special ? value : all);
            byte[] vb = ByteBuffer.allocate(1 + utf8.length).put(ATypeTag.SERIALIZED_STRING_TYPE_TAG).put(utf8).array();
            try {
                s.update(kb, 0, 9, vb, 0, vb.length);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    // ---- helpers ----

    private static PlaqueIcebergGroupScanFilter filter(boolean isMax, String key, String value) {
        Map<String, String> c = new HashMap<>();
        c.put(IcebergOptions.PLAQUE_SCAN_HANDLE, HANDLE);
        c.put(IcebergOptions.PLAQUE_SCAN_IS_MAX, String.valueOf(isMax));
        c.put(IcebergOptions.PLAQUE_SCAN_FIELD, value);
        c.put(IcebergOptions.PLAQUE_SCAN_GROUP_FIELD, key);
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        PlaqueIcebergGroupScanFilter f = PlaqueIcebergGroupScanFilter.create(c, SCHEMA, ctx);
        Assert.assertNotNull(f);
        return f;
    }

    /** Keys from..to get bound {@code all} (as DOUBLE), except key {@code special}: {@code value}, or none if < 0. */
    private static void bounds(boolean isMax, int from, int to, double all, int special, double value) {
        PlaqueGroupThresholdState s = PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(JOB, HANDLE, isMax, 0);
        for (int k = from; k <= to; k++) {
            if (k == special && value < 0) {
                continue;
            }
            double v = k == special ? value : all;
            byte[] kb = ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(k).array();
            byte[] vb = ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG).putDouble(v).array();
            try {
                s.update(kb, 0, 9, vb, 0, 9);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private static FileScanTask task(int keyField, long keyLo, long keyHi, int valueField, Object valueBound,
            Long keyNulls, Long valueNans) {
        Type keyType = SCHEMA.findField(keyField).type();
        Type valueType = SCHEMA.findField(valueField).type();
        Object lo = keyType.typeId() == Type.TypeID.INTEGER ? (Object) (int) keyLo : (Object) keyLo;
        Object hi = keyType.typeId() == Type.TypeID.INTEGER ? (Object) (int) keyHi : (Object) keyHi;
        Map<Integer, ByteBuffer> lower = new HashMap<>();
        Map<Integer, ByteBuffer> upper = new HashMap<>();
        lower.put(keyField, Conversions.toByteBuffer(keyType, lo));
        upper.put(keyField, Conversions.toByteBuffer(keyType, hi));
        lower.put(valueField, Conversions.toByteBuffer(valueType, valueBound));
        upper.put(valueField, Conversions.toByteBuffer(valueType, valueBound));
        Map<Integer, Long> nulls = new HashMap<>();
        if (keyNulls != null) {
            nulls.put(keyField, keyNulls);
        }
        Map<Integer, Long> nans = new HashMap<>();
        if (valueNans != null) {
            nans.put(valueField, valueNans);
        }
        DataFile file = Mockito.mock(DataFile.class);
        Mockito.when(file.lowerBounds()).thenReturn(lower);
        Mockito.when(file.upperBounds()).thenReturn(upper);
        Mockito.when(file.nullValueCounts()).thenReturn(nulls);
        Mockito.when(file.nanValueCounts()).thenReturn(nans);
        FileScanTask task = Mockito.mock(FileScanTask.class);
        Mockito.when(task.file()).thenReturn(file);
        return task;
    }
}
