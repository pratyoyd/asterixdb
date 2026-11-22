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

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.job.JobId;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

/** Level 4 of the PLAQUE DISTINCT filter: rows dropped inside the Parquet reader by dictionary entry. */
public class PlaqueDistinctDictionaryReaderTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "k", Types.LongType.get()),
            Types.NestedField.optional(2, "s", Types.StringType.get()),
            Types.NestedField.required(3, "r", Types.StringType.get()));
    private static final String[] MODES = { "AIR", "MAIL", "SHIP", "RAIL", "TRUCK", "FOB", "REG AIR" };
    private static final int ROWS = 20_000;
    private static final String HANDLE = "h";
    private static final String NODE = "nc1";
    private static final JobId JOB = new JobId(987654323L);

    private File dir;

    @Before
    public void createDir() throws Exception {
        dir = Files.createTempDirectory("plaque-distinct-dictionary").toFile();
    }

    @After
    public void cleanUp() {
        PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
        for (File f : dir.listFiles()) {
            f.delete();
        }
        dir.delete();
    }

    /** Row i: k = i, s = MODES[i % 7] but null when i % 50 == 0, r = MODES[i % 3]. */
    private static String mode(long k) {
        return k % 50 == 0 ? null : MODES[(int) (k % MODES.length)];
    }

    private File write(Map<String, String> properties) throws Exception {
        File file = new File(dir, "data-" + properties.hashCode() + ".parquet");
        FileAppender<Record> appender = Parquet.write(org.apache.iceberg.Files.localOutput(file)).schema(SCHEMA)
                .setAll(properties).createWriterFunc(GenericParquetWriter::create).overwrite().build();
        try (FileAppender<Record> writer = appender) {
            for (long k = 0; k < ROWS; k++) {
                GenericRecord record = GenericRecord.create(SCHEMA);
                record.setField("k", k);
                record.setField("s", mode(k));
                record.setField("r", MODES[(int) (k % 3)]);
                writer.add(record);
            }
        }
        return file;
    }

    @Test
    public void anEmptySeenSetDropsNothing() throws Exception {
        PlaqueIcebergDistinctScanFilter f = filter("s", 4);
        List<Record> rows = read(write(new HashMap<>()), f, SCHEMA);
        Assert.assertEquals(ROWS, rows.size());
        Assert.assertEquals(0, f.rowsDropped());
        assertRows(rows, new HashSet<>());
    }

    @Test
    public void rowsWithASeenValueAreDroppedAndAllOthersAreReturnedUnchanged() throws Exception {
        see("AIR", "MAIL", "TRUCK");
        PlaqueIcebergDistinctScanFilter f = filter("s", 4);
        List<Record> rows = read(write(new HashMap<>()), f, SCHEMA);
        Set<String> seen = new HashSet<>(Arrays.asList("AIR", "MAIL", "TRUCK"));
        assertRows(rows, seen);
        long expected = 0;
        for (long k = 0; k < ROWS; k++) {
            expected += seen.contains(mode(k)) ? 0 : 1;
        }
        Assert.assertEquals(expected, rows.size());
        Assert.assertEquals(ROWS - expected, f.rowsDropped());
    }

    @Test
    public void everyValueSeenLeavesOnlyTheNullRows() throws Exception {
        see(MODES);
        PlaqueIcebergDistinctScanFilter f = filter("s", 4);
        List<Record> rows = read(write(new HashMap<>()), f, SCHEMA);
        Assert.assertEquals(ROWS / 50, rows.size());
        for (Record r : rows) {
            Assert.assertNull(r.getField("s"));
        }
    }

    @Test
    public void theColumnOrderOfTheProjectionIsKept() throws Exception {
        see("AIR");
        Schema projection = SCHEMA.select("s", "k");
        List<Record> rows = read(write(new HashMap<>()), filter("s", 4), projection);
        for (Record r : rows) {
            long k = (Long) r.getField("k");
            Assert.assertEquals(mode(k), r.getField("s"));
            Assert.assertNotEquals("AIR", r.getField("s"));
        }
        Assert.assertTrue(rows.size() < ROWS);
    }

    @Test
    public void onlyTheDistinctColumnProjected() throws Exception {
        see("AIR", "FOB");
        List<Record> rows = read(write(new HashMap<>()), filter("s", 4), SCHEMA.select("s"));
        long expected = 0;
        for (long k = 0; k < ROWS; k++) {
            expected += "AIR".equals(mode(k)) || "FOB".equals(mode(k)) ? 0 : 1;
        }
        Assert.assertEquals(expected, rows.size());
        for (Record r : rows) {
            Assert.assertFalse("AIR".equals(r.getField("s")) || "FOB".equals(r.getField("s")));
        }
    }

    @Test
    public void aValueSeenWhileTheFileIsReadIsDroppedSoonAfter() throws Exception {
        PlaqueIcebergDistinctScanFilter f = filter("s", 4);
        File file = write(new HashMap<>());
        long lastAir = -1;
        long read = 0;
        try (CloseableIterable<Record> rows = IcebergFileRecordReader
                .openDistinctRead(org.apache.iceberg.Files.localInput(file), task(file), SCHEMA, f, null)) {
            for (Record r : rows) {
                long k = (Long) r.getField("k");
                Assert.assertEquals(mode(k), r.getField("s"));
                if ("AIR".equals(r.getField("s"))) {
                    lastAir = k;
                }
                if (++read == 100) {
                    see("AIR");
                }
            }
        }
        Assert.assertTrue("AIR rows were returned before the value was seen", lastAir >= 0);
        // the seen-set is asked again about an entry at most RECHECK_ROWS rows after the last time
        Assert.assertTrue("last AIR row returned was row " + lastAir,
                lastAir < 100 + 2L * PlaqueDistinctDictionaryReader.RECHECK_ROWS);
        Assert.assertTrue(f.rowsDropped() > 0);
    }

    @Test
    public void belowLevelFourNothingIsDroppedInTheReader() throws Exception {
        see("AIR", "MAIL");
        PlaqueIcebergDistinctScanFilter f = filter("s", 3);
        Assert.assertEquals(ROWS, read(write(new HashMap<>()), f, SCHEMA).size());
        Assert.assertEquals(0, f.rowsDropped());
    }

    @Test
    public void aRequiredStringColumnIsFilteredToo() throws Exception {
        see("AIR", "MAIL");
        PlaqueIcebergDistinctScanFilter f = filter("r", 4);
        List<Record> rows = read(write(new HashMap<>()), f, SCHEMA);
        long expected = 0;
        for (long k = 0; k < ROWS; k++) {
            expected += k % 3 == 2 ? 1 : 0;
        }
        Assert.assertEquals(expected, rows.size());
        Assert.assertEquals(ROWS - expected, f.rowsDropped());
        for (Record r : rows) {
            long k = (Long) r.getField("k");
            Assert.assertEquals("SHIP", r.getField("r"));
            Assert.assertEquals(2, k % 3);
            Assert.assertEquals(mode(k), r.getField("s"));
        }
    }

    @Test
    public void aLongColumnIsReadAsUsual() throws Exception {
        see("AIR", "MAIL");
        PlaqueIcebergDistinctScanFilter longColumn = filter("k", 4);
        Assert.assertEquals(ROWS, read(write(new HashMap<>()), longColumn, SCHEMA).size());
        Assert.assertEquals(0, longColumn.rowsDropped());
    }

    @Test
    public void aColumnWrittenWithoutADictionaryStillGivesTheRightRows() throws Exception {
        see("AIR", "MAIL");
        Map<String, String> noDictionary = new HashMap<>();
        // a dictionary this small is abandoned by the writer after the first value
        noDictionary.put("write.parquet.dict-size-bytes", "1");
        PlaqueIcebergDistinctScanFilter f = filter("s", 4);
        List<Record> rows = read(write(noDictionary), f, SCHEMA);
        // without dictionary entries rows may or may not be dropped; whatever is returned must be right, and no row
        // with an unseen value may be missing
        Set<Long> returned = new HashSet<>();
        for (Record r : rows) {
            long k = (Long) r.getField("k");
            Assert.assertEquals(mode(k), r.getField("s"));
            returned.add(k);
        }
        for (long k = 0; k < ROWS; k++) {
            if (!"AIR".equals(mode(k)) && !"MAIL".equals(mode(k))) {
                Assert.assertTrue("row " + k + " is missing", returned.contains(k));
            }
        }
        Assert.assertEquals(rows.size(), returned.size());
    }

    /** Every row is intact, none carries a seen value, and no row with an unseen value or a null is missing. */
    private static void assertRows(List<Record> rows, Set<String> seen) {
        Set<Long> returned = new HashSet<>();
        for (Record r : rows) {
            long k = (Long) r.getField("k");
            Assert.assertEquals(mode(k), r.getField("s"));
            Assert.assertEquals(MODES[(int) (k % 3)], r.getField("r"));
            Assert.assertFalse("row " + k + " has a seen value", seen.contains(r.getField("s")));
            Assert.assertTrue("row " + k + " returned twice", returned.add(k));
        }
        for (long k = 0; k < ROWS; k++) {
            if (!seen.contains(mode(k))) {
                Assert.assertTrue("row " + k + " is missing", returned.contains(k));
            }
        }
    }

    private static List<Record> read(File file, PlaqueIcebergDistinctScanFilter f, Schema projection) throws Exception {
        List<Record> out = new ArrayList<>();
        try (CloseableIterable<Record> rows = IcebergFileRecordReader
                .openDistinctRead(org.apache.iceberg.Files.localInput(file), task(file), projection, f, null)) {
            for (Record r : rows) {
                out.add(r);
            }
        }
        return out;
    }

    private static FileScanTask task(File file) {
        FileScanTask task = Mockito.mock(FileScanTask.class);
        Mockito.when(task.start()).thenReturn(0L);
        Mockito.when(task.length()).thenReturn(file.length());
        Mockito.when(task.residual()).thenReturn(Expressions.alwaysTrue());
        return task;
    }

    private static void see(String... values) {
        PlaqueDistinctState state = PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(JOB, HANDLE, NODE,
                PlaqueDistinctState.ROARING);
        for (String v : values) {
            byte[] utf8 = UTF8StringUtil.writeStringToBytes(v);
            byte[] b = ByteBuffer.allocate(utf8.length + 1).put(ATypeTag.SERIALIZED_STRING_TYPE_TAG).put(utf8).array();
            state.add(b, 0, b.length);
        }
    }

    private static PlaqueIcebergDistinctScanFilter filter(String field, int level) {
        Map<String, String> c = new HashMap<>();
        c.put(IcebergOptions.PLAQUE_DISTINCT_HANDLE, HANDLE);
        c.put(IcebergOptions.PLAQUE_DISTINCT_FIELD, field);
        c.put(IcebergOptions.PLAQUE_DISTINCT_SET, PlaqueDistinctState.ROARING);
        c.put(IcebergOptions.PLAQUE_DISTINCT_LEVEL, String.valueOf(level));
        c.put(IcebergOptions.PLAQUE_DISTINCT_NOTINMAX, "10000");
        IHyracksTaskContext ctx = Mockito.mock(IHyracksTaskContext.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        Mockito.when(ctx.getJobletContext().getServiceContext().getNodeId()).thenReturn(NODE);
        return PlaqueIcebergDistinctScanFilter.create(c, SCHEMA, ctx);
    }
}
