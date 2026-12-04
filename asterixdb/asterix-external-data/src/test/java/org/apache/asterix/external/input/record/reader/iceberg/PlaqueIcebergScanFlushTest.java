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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * PLAQUE scan flush in the Iceberg reader: before every file task after the first, the rows the reader kept so far are
 * handed on, so the bound the task's file skip reads includes them. Only when the reader drops rows and the setting
 * is on; a call that finds nothing to send is not counted.
 */
public class PlaqueIcebergScanFlushTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "k", Types.LongType.get()));
    private static final JobId JOB = new JobId(987654333L);

    @After
    public void cleanUp() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
    }

    @Test
    public void flushesBeforeEveryTaskAfterTheFirst() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        IcebergFileRecordReader r = reader(true, true, calls, true);
        r.earlyFlushBeforeTask(0);
        Assert.assertEquals("nothing is kept before the first task", 0, calls.get());
        r.earlyFlushBeforeTask(1);
        r.earlyFlushBeforeTask(2);
        Assert.assertEquals(2, calls.get());
        Assert.assertEquals(2, r.getPlaqueEarlySends());
    }

    @Test
    public void aCallWithNothingToSendIsNotCounted() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        IcebergFileRecordReader r = reader(true, true, calls, false);
        r.earlyFlushBeforeTask(1);
        Assert.assertEquals(1, calls.get());
        Assert.assertEquals(0, r.getPlaqueEarlySends());
    }

    @Test
    public void notWithTheSettingOff() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        reader(false, true, calls, true).earlyFlushBeforeTask(1);
        Assert.assertEquals(0, calls.get());
    }

    @Test
    public void notWhenTheReaderDropsNothing() throws Exception {
        // no row test (for example a string column) and no DISTINCT level 4: frames fill as before
        AtomicInteger calls = new AtomicInteger();
        reader(true, false, calls, true).earlyFlushBeforeTask(1);
        Assert.assertEquals(0, calls.get());
    }

    @Test
    public void aWhereFilterAloneDoesNotSendEarly() throws Exception {
        // the per-row WHERE filter drops rows, but nothing above waits for news from this scan
        AtomicInteger calls = new AtomicInteger();
        IcebergFileRecordReader r = reader(true, false, calls, true);
        r.setWhereRowFilter(new IcebergWhereRowFilter());
        r.earlyFlushBeforeTask(1);
        Assert.assertEquals(0, calls.get());
    }

    @Test
    public void aWhereFilterWithAFileCheckSendsEarly() throws Exception {
        // a PLAQUE file check reads a bound the kept rows update; the WHERE filter makes frames fill slowly
        AtomicInteger calls = new AtomicInteger();
        IcebergFileRecordReader r = reader(true, false, calls, true);
        Map<String, String> c = new HashMap<>();
        c.put(IcebergOptions.PLAQUE_SCAN_HANDLE, "h");
        c.put(IcebergOptions.PLAQUE_SCAN_IS_MAX, "true");
        c.put(IcebergOptions.PLAQUE_SCAN_FIELD, "k");
        PlaqueIcebergScanFilter filter = PlaqueIcebergScanFilter.create(c, SCHEMA, context());
        Assert.assertNotNull(filter);
        r.setPlaqueScanFilter(filter);
        IcebergWhereRowFilter where = new IcebergWhereRowFilter();
        r.setWhereRowFilter(where);
        r.earlyFlushBeforeTask(1);
        Assert.assertEquals("nothing dropped yet (for example no WHERE): frames fill as before", 0, calls.get());
        dropOneRow(where);
        r.earlyFlushBeforeTask(2);
        Assert.assertEquals(1, calls.get());
        // and not with the setting off
        AtomicInteger off = new AtomicInteger();
        IcebergFileRecordReader r2 = reader(false, false, off, true);
        r2.setWhereRowFilter(where);
        r2.setPlaqueScanFilter(filter);
        r2.earlyFlushBeforeTask(1);
        Assert.assertEquals(0, off.get());
    }

    /** Runs one row with k = 5 through the WHERE filter with k &lt; 0, so that it has dropped a row. */
    private static void dropOneRow(IcebergWhereRowFilter where) {
        org.apache.iceberg.data.Record rec = org.apache.iceberg.data.GenericRecord.create(SCHEMA);
        rec.setField("k", 5L);
        org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.data.Record> rows = IcebergWhereRowFilter.apply(
                where, where.filterFor(org.apache.iceberg.expressions.Expressions.lessThan("k", 0L)),
                org.apache.iceberg.io.CloseableIterable.withNoopClose(List.of(rec)));
        rows.forEach(x -> Assert.fail("the row must be dropped"));
        Assert.assertTrue(where.hasDropped());
    }

    private static IHyracksTaskContext context() {
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        return ctx;
    }

    private static IcebergFileRecordReader reader(boolean scanFlush, boolean rowTest, AtomicInteger calls, boolean sent)
            throws Exception {
        IcebergFileRecordReader r = new IcebergFileRecordReader(List.of(Mockito.mock(FileScanTask.class)), SCHEMA, null,
                null, null, new HashMap<>(), null);
        r.setPlaqueScanFlush(scanFlush);
        if (rowTest) {
            Map<String, String> c = new HashMap<>();
            c.put(IcebergOptions.PLAQUE_ROW_TEST_HANDLE, "h");
            c.put(IcebergOptions.PLAQUE_ROW_TEST_IS_MAX, "true");
            c.put(IcebergOptions.PLAQUE_ROW_TEST_FIELD, "k");
            IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
            Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
            PlaqueIcebergRowTest test = PlaqueIcebergRowTest.create(c, SCHEMA, ctx);
            Assert.assertNotNull(test);
            r.setPlaqueRowTest(test);
        }
        r.setEarlyFlush(() -> {
            calls.incrementAndGet();
            return sent;
        });
        return r;
    }
}
