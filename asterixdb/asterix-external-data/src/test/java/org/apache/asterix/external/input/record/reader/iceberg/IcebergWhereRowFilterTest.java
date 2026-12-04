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
import java.nio.file.Files;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * The per-row WHERE filter of the Iceberg reader, on a real table read through the reader's standard read path with the
 * residuals Iceberg's scan planning gives. Every test checks that no row the AsterixDB WHERE would keep is dropped
 * (the oracle below follows AsterixDB: a comparison with null is not true, -0.0 = 0.0, strings by UTF-16 unit), and,
 * where the two semantics agree, that the test drops exactly the other rows.
 */
public class IcebergWhereRowFilterTest {

    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "q", Types.IntegerType.get()),
            Types.NestedField.optional(3, "x", Types.DoubleType.get()),
            Types.NestedField.optional(4, "s", Types.StringType.get()),
            Types.NestedField.optional(5, "d", Types.DateType.get()));
    private static final String EMOJI = "😀"; // U+1F600: code point above U+FFFD, UTF-16 unit below it
    private static final double[] XS = { 1.5, -0.0, 0.0, Double.NaN, 7.25, -3.0 };
    private static final String[] SS = { "apple", "melon", EMOJI, "�", "zebra", "Apfel" };
    private static final Set<Integer> DELETED = Set.of(4, 13);
    private static final int ROWS = 40;

    private File warehouse;
    private Table table;

    @Before
    public void createTable() throws Exception {
        warehouse = Files.createTempDirectory("iceberg-where-row-test").toFile();
        table = new HadoopTables(new org.apache.hadoop.conf.Configuration()).create(SCHEMA,
                PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, "2"), warehouse.toString());
        table.newAppend().appendFile(writeDataFile(0, 0, ROWS / 2)).commit();
        table.newAppend().appendFile(writeDataFile(1, ROWS / 2, ROWS)).commit();
        table.newRowDelta().addDeletes(writeEqualityDelete()).commit();
    }

    @After
    public void deleteWarehouse() throws Exception {
        org.apache.commons.io.FileUtils.deleteDirectory(warehouse);
    }

    // ---- the data: every fifth row has nulls; the rest cycle through the values above ----

    private static Integer q(int id) {
        return id % 5 == 0 ? null : id % 10;
    }

    private static Double x(int id) {
        return id % 5 == 0 ? null : XS[id % XS.length];
    }

    private static String s(int id) {
        return id % 5 == 0 ? null : SS[id % SS.length];
    }

    private static LocalDate d(int id) {
        return id % 5 == 0 ? null : LocalDate.of(2019, 12, 25).plusDays(id * 7 % 30); // spread over both files
    }

    // ---- the tests ----

    @Test
    public void integerComparisonDropsExactlyTheNonMatchingRows() throws Exception {
        // q < 5: a null q is kept by Iceberg (nulls first) and dropped by AsterixDB; the SELECT above drops it
        Result r = read(Expressions.lessThan("q", 5), id -> q(id) != null && q(id) < 5);
        r.assertNeverDropsWhatTheWhereKeeps();
        r.assertTestedAll();
        Assert.assertEquals("the residual Iceberg plans must bind to the record", 0, r.test.tasksNotBound());
        Assert.assertEquals(0, r.test.tasksGuarded());
        Assert.assertEquals("only the null rows are left for the SELECT", r.where.size() + nullRows(), r.kept.size());
        Assert.assertTrue(r.test.dropped() > 0);
    }

    @Test
    public void notAndNullsAreSafe() throws Exception {
        // NOT(q > 5): Iceberg keeps null q (NOT false), AsterixDB drops it (NOT null is null)
        Result r = read(Expressions.not(Expressions.greaterThan("q", 5)), id -> q(id) != null && !(q(id) > 5));
        r.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertTrue(r.test.dropped() > 0);
        // q > 5: null dropped by both
        Result g = read(Expressions.greaterThan("q", 5), id -> q(id) != null && q(id) > 5);
        g.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(g.where, g.kept);
    }

    @Test
    public void inIsNullNotNullStartsWithAndOr() throws Exception {
        Result in = read(Expressions.in("q", 1, 2, 3), id -> q(id) != null && q(id) >= 1 && q(id) <= 3);
        in.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(in.where, in.kept);

        Result isNull = read(Expressions.isNull("s"), id -> s(id) == null);
        isNull.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(isNull.where, isNull.kept);

        Result notNull = read(Expressions.notNull("s"), id -> s(id) != null);
        notNull.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(notNull.where, notNull.kept);

        Result prefix = read(Expressions.startsWith("s", "ap"), id -> s(id) != null && s(id).startsWith("ap"));
        prefix.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(prefix.where, prefix.kept);

        Result or = read(
                Expressions.or(Expressions.equal("q", 1),
                        Expressions.and(Expressions.greaterThan("q", 7), Expressions.startsWith("s", "z"))),
                id -> q(id) != null && (q(id) == 1 || q(id) > 7 && s(id) != null && s(id).startsWith("z")));
        or.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(or.where, or.kept);
    }

    @Test
    public void datesAreComparedAsDates() throws Exception {
        LocalDate cut = LocalDate.of(2020, 1, 10);
        Result r = read(Expressions.lessThan("d", "2020-01-10"), id -> d(id) != null && d(id).isBefore(cut));
        r.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, r.test.tasksNotBound());
        Assert.assertEquals(r.where.size() + nullRows(), r.kept.size());
        Assert.assertTrue(r.test.dropped() > 0);
    }

    @Test
    public void doublesAgreeAwayFromZeroNaNIncluded() throws Exception {
        // AsterixDB compares doubles with Double.compare (NaN above everything), as Iceberg does
        Result gt = read(Expressions.greaterThan("x", 1.0), id -> x(id) != null && Double.compare(x(id), 1.0) > 0);
        gt.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(gt.where, gt.kept);
        Assert.assertEquals(0, gt.test.tasksGuarded());
        Result eq = read(Expressions.equal("x", 1.5), id -> x(id) != null && x(id) == 1.5);
        eq.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(eq.where, eq.kept);
    }

    @Test
    public void aFloatingPointZeroIsLeftToTheSelect() throws Exception {
        // AsterixDB: -0.0 >= 0.0 and -0.0 = 0.0 are true; Iceberg's checker would drop the -0.0 rows
        Result ge = read(Expressions.greaterThanOrEqual("x", 0.0), id -> x(id) != null && x(id) >= 0.0);
        ge.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, ge.test.dropped());
        Assert.assertEquals(2, ge.test.tasksGuarded());
        Assert.assertEquals("nothing else is left to test", 2, ge.test.tasksGuardedAway());
        Assert.assertEquals(0, ge.test.tasksNoWhere());
        Result eq = read(Expressions.equal("x", 0.0), id -> x(id) != null && x(id) == 0.0);
        eq.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, eq.test.dropped());
        Result in = read(Expressions.in("x", 0.0, 7.25), id -> x(id) != null && (x(id) == 0.0 || x(id) == 7.25));
        in.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, in.test.dropped());
    }

    @Test
    public void stringOrderIsTestedOnlyWhereBothOrdersAgree() throws Exception {
        // literal below U+D800: both orders agree, the emoji and U+FFFD rows are dropped by both
        Result lt = read(Expressions.lessThan("s", "m"), id -> s(id) != null && utf16Compare(s(id), "m") < 0);
        lt.assertNeverDropsWhatTheWhereKeeps();
        lt.assertTestedAll();
        Assert.assertEquals("null rows are left for the SELECT", lt.where.size() + nullRows(), lt.kept.size());
        Assert.assertEquals(0, lt.test.tasksGuarded());
        // literal U+FFFD: AsterixDB keeps the emoji row (unit D83D < FFFD), Iceberg (code point 1F600) would drop it
        Result unsafe = read(Expressions.lessThan("s", "�"), id -> s(id) != null && utf16Compare(s(id), "�") < 0);
        unsafe.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertTrue(unsafe.where.stream().anyMatch(id -> EMOJI.equals(s(id))));
        Assert.assertTrue(unsafe.test.tasksGuarded() > 0);
        // the same under NOT: NOT(s >= U+FFFD)
        Result notUnsafe = read(Expressions.not(Expressions.greaterThanOrEqual("s", "�")),
                id -> s(id) != null && utf16Compare(s(id), "�") < 0);
        notUnsafe.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertEquals(0, notUnsafe.test.dropped());
        // an unsafe term inside AND: the other term is still tested
        Result and = read(Expressions.and(Expressions.lessThan("s", "�"), Expressions.lessThan("q", 3)),
                id -> s(id) != null && utf16Compare(s(id), "�") < 0 && q(id) != null && q(id) < 3);
        and.assertNeverDropsWhatTheWhereKeeps();
        Assert.assertTrue(and.test.dropped() > 0);
    }

    @Test
    public void deletedRowsAreGoneBeforeTheTest() throws Exception {
        Result r = read(Expressions.lessThan("q", 100), id -> q(id) != null);
        for (int id : DELETED) {
            Assert.assertFalse(r.kept.contains(id));
        }
        Assert.assertEquals("only live rows reach the test", ROWS - DELETED.size(), r.test.tested());
        Assert.assertEquals(0, r.test.dropped());
    }

    @Test
    public void guardRewrites() {
        Types.StructType st = SCHEMA.asStruct();
        int[] g = new int[1];
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.lessThan("s", "\uFFFD"), true, g, st).op());
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.not(Expressions.lessThan("s", "\uFFFD")), true, g, st).op());
        Assert.assertEquals(Expression.Operation.TRUE,
                IcebergWhereRowFilter.guard(Expressions.equal("x", -0.0), true, g, st).op());
        Assert.assertEquals(3, g[0]);
        // not guarded: a safe string literal, string equality, a zero on an integer column, a non-zero double
        Assert.assertEquals(Expression.Operation.LT,
                IcebergWhereRowFilter.guard(Expressions.lessThan("s", "m"), true, g, st).op());
        Assert.assertEquals(Expression.Operation.EQ,
                IcebergWhereRowFilter.guard(Expressions.equal("s", "\uFFFD"), true, g, st).op());
        Assert.assertEquals(Expression.Operation.LT,
                IcebergWhereRowFilter.guard(Expressions.lessThan("q", 0), true, g, st).op());
        Assert.assertEquals(Expression.Operation.GT,
                IcebergWhereRowFilter.guard(Expressions.greaterThan("x", 0.5), true, g, st).op());
        Assert.assertEquals(3, g[0]);
        // an unsafe term inside AND keeps the other term; under NOT inside OR it becomes false, not true
        Expression and = IcebergWhereRowFilter
                .guard(Expressions.and(Expressions.lessThan("s", "\uFFFD"), Expressions.lessThan("q", 3)), true, g, st);
        Assert.assertEquals(Expression.Operation.LT, and.op());
        Expression notOr = IcebergWhereRowFilter.guard(
                Expressions.not(Expressions.or(Expressions.lessThan("s", "\uFFFD"), Expressions.lessThan("q", 3))),
                true, g, st);
        Assert.assertEquals("NOT(false OR q < 3)", Expression.Operation.NOT, notOr.op());
    }

    @Test
    public void anUnbindableFilterTestsNothing() throws Exception {
        IcebergWhereRowFilter test = new IcebergWhereRowFilter();
        Set<Integer> kept = new TreeSet<>();
        for (FileScanTask task : plan(Expressions.alwaysTrue())) {
            try (CloseableIterable<Record> rows =
                    IcebergWhereRowFilter.apply(test, test.filterFor(Expressions.lessThan("nope", 1)), open(task))) {
                rows.forEach(r -> kept.add((Integer) r.getField("id")));
            }
        }
        Assert.assertEquals(ROWS - DELETED.size(), kept.size());
        Assert.assertEquals(2, test.tasksNotBound());
        Assert.assertEquals(0, test.tested());
    }

    @Test
    public void noWhereMeansNoWrap() throws Exception {
        IcebergWhereRowFilter test = new IcebergWhereRowFilter();
        for (FileScanTask task : plan(Expressions.alwaysTrue())) {
            try (CloseableIterable<Record> rows = open(task)) {
                Assert.assertSame(rows, IcebergWhereRowFilter.apply(test, test.filterFor(task.residual()), rows));
            }
        }
        Assert.assertEquals(2, test.tasksNoWhere());
        Assert.assertFalse(test.hasDropped());
    }

    @Test
    public void theReaderAppliesTheTestBeforeThePlaqueRowTest() throws Exception {
        // through the reader itself (standard read path), with a PLAQUE MAX row test on the same scan: the PLAQUE
        // test must see only the rows the WHERE filter kept
        Expression filter = Expressions.lessThan("q", 5);
        Map<String, String> c = new java.util.HashMap<>();
        c.put(org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions.PLAQUE_ROW_TEST_HANDLE, "h");
        c.put(org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions.PLAQUE_ROW_TEST_IS_MAX, "true");
        c.put(org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions.PLAQUE_ROW_TEST_FIELD, "q");
        org.apache.hyracks.api.context.IHyracksTaskContext ctx = org.mockito.Mockito
                .mock(org.apache.hyracks.api.context.IHyracksTaskContext.class, org.mockito.Mockito.RETURNS_DEEP_STUBS);
        org.mockito.Mockito.when(ctx.getJobletContext().getJobId()).thenReturn(JOB);
        PlaqueIcebergRowTest plaque = PlaqueIcebergRowTest.create(c, SCHEMA, ctx);
        Assert.assertNotNull(plaque);
        IcebergWhereRowFilter where = new IcebergWhereRowFilter();
        Set<Integer> kept = readThroughReader(filter, where, plaque);
        Set<Integer> expected = new TreeSet<>();
        for (int id = 0; id < ROWS; id++) {
            if (!DELETED.contains(id) && (q(id) == null || q(id) < 5)) {
                expected.add(id);
            }
        }
        Assert.assertEquals("Iceberg keeps q < 5 and the null rows (the SELECT drops those)", expected, kept);
        Assert.assertEquals(ROWS - DELETED.size(), where.tested());
        Assert.assertEquals(ROWS - DELETED.size() - expected.size(), where.dropped());
        Assert.assertEquals("the PLAQUE test saw only the non-null rows the WHERE filter kept",
                expected.size() - nullRows(), plaque.tested());
        org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry.INSTANCE.removeJob(JOB);
    }

    @Test
    public void theReaderWithTheSettingOffReadsEveryRow() throws Exception {
        Set<Integer> kept = readThroughReader(Expressions.lessThan("q", 5), null, null);
        Assert.assertEquals(ROWS - DELETED.size(), kept.size());
    }

    private static final org.apache.hyracks.api.job.JobId JOB = new org.apache.hyracks.api.job.JobId(987654777L);

    private Set<Integer> readThroughReader(Expression filter, IcebergWhereRowFilter where, PlaqueIcebergRowTest plaque)
            throws Exception {
        IcebergFileIoDescriptor io = IcebergFileIoDescriptor.capture(table.io());
        Assert.assertNotNull("the local FileIO must be shippable", io);
        IcebergFileRecordReader reader =
                new IcebergFileRecordReader(plan(filter), SCHEMA, SCHEMA, io, null, new java.util.HashMap<>(), null);
        reader.setWhereRowFilter(where);
        reader.setPlaqueRowTest(plaque);
        Set<Integer> ids = new TreeSet<>();
        try {
            while (reader.hasNext()) {
                ids.add((Integer) reader.next().get().getField("id"));
            }
        } finally {
            reader.close();
        }
        return ids;
    }

    // ---- helpers ----

    private final class Result {
        final IcebergWhereRowFilter test = new IcebergWhereRowFilter();
        final Set<Integer> kept = new TreeSet<>();
        final Set<Integer> where = new TreeSet<>();

        void assertNeverDropsWhatTheWhereKeeps() {
            Set<Integer> missing = new TreeSet<>(where);
            missing.removeAll(kept);
            Assert.assertTrue("rows the WHERE keeps were dropped: " + missing, missing.isEmpty());
        }

        /** Every live row reached the test (the filter was not left wholly to the SELECT). */
        void assertTestedAll() {
            Assert.assertEquals("tested = live rows read", ROWS - DELETED.size(), test.tested());
        }
    }

    private Result read(Expression filter, Predicate<Integer> asterixWhere) throws Exception {
        Result r = new Result();
        for (FileScanTask task : plan(filter)) {
            try (CloseableIterable<Record> rows =
                    IcebergWhereRowFilter.apply(r.test, r.test.filterFor(task.residual()), open(task))) {
                rows.forEach(row -> r.kept.add((Integer) row.getField("id")));
            }
        }
        for (int id = 0; id < ROWS; id++) {
            if (!DELETED.contains(id) && asterixWhere.test(id)) {
                r.where.add(id);
            }
        }
        return r;
    }

    private List<FileScanTask> plan(Expression filter) throws Exception {
        List<FileScanTask> tasks = new ArrayList<>();
        // the data is spread so that no file is pruned and every live row reaches the test
        try (CloseableIterable<FileScanTask> planned = table.newScan().filter(filter).planFiles()) {
            planned.forEach(tasks::add);
        }
        Assert.assertEquals("both files must be planned for " + filter, 2, tasks.size());
        return tasks;
    }

    private CloseableIterable<Record> open(FileScanTask task) {
        InputFile inFile = table.io().newInputFile(task.file().location(), task.file().fileSizeInBytes());
        return IcebergFileRecordReader.openStandardRead(table.io(), inFile, task, SCHEMA, SCHEMA, null,
                Expressions.alwaysTrue());
    }

    private static int nullRows() {
        int n = 0;
        for (int id = 0; id < ROWS; id++) {
            if (id % 5 == 0 && !DELETED.contains(id)) {
                n++;
            }
        }
        return n;
    }

    /** AsterixDB's string order: Java chars (UTF-16 units), as UTF8StringUtil.compareTo. */
    private static int utf16Compare(String a, String b) {
        return a.compareTo(b);
    }

    private DataFile writeDataFile(int index, int from, int to) throws Exception {
        File file = new File(warehouse, "data/part-" + index + ".parquet");
        Assert.assertTrue(file.getParentFile().mkdirs() || file.getParentFile().exists());
        FileAppender<Record> appender = Parquet.write(org.apache.iceberg.Files.localOutput(file)).schema(SCHEMA)
                .createWriterFunc(GenericParquetWriter::create).build();
        GenericRecord template = GenericRecord.create(SCHEMA);
        try (FileAppender<Record> writer = appender) {
            for (int id = from; id < to; id++) {
                Record rec = template.copy();
                rec.setField("id", id);
                rec.setField("q", q(id));
                rec.setField("x", x(id));
                rec.setField("s", s(id));
                rec.setField("d", d(id));
                writer.add(rec);
            }
        }
        return DataFiles.builder(PartitionSpec.unpartitioned()).withInputFile(org.apache.iceberg.Files.localInput(file))
                .withMetrics(appender.metrics()).withFormat(FileFormat.PARQUET).build();
    }

    private DeleteFile writeEqualityDelete() throws Exception {
        Schema deleteSchema = SCHEMA.select("id");
        File file = new File(warehouse, "data/eq-delete.parquet");
        EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(org.apache.iceberg.Files.localOutput(file))
                .forTable(table).rowSchema(deleteSchema).createWriterFunc(GenericParquetWriter::create)
                .equalityFieldIds(Collections.singletonList(SCHEMA.findField("id").fieldId())).overwrite()
                .buildEqualityWriter();
        GenericRecord template = GenericRecord.create(deleteSchema);
        try (EqualityDeleteWriter<Record> open = writer) {
            for (int id : DELETED) {
                Record row = template.copy();
                row.setField("id", id);
                open.write(row);
            }
        }
        return writer.toDeleteFile();
    }
}
