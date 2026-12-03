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

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueMultiFilterRuntimeFactory.Term;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdState;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * The combined check of a multi-MIN aggregate at the file level (see PlaqueMultiFilterRuntimeFactory for the row
 * level). A file is skipped when, by its manifest bounds, some key term's join has no build key in the file's key
 * range (the join would drop every row), or every term is saturated or dead for the whole file: a key term when every
 * key in the range is dead (or every build row is), a value term when the file's lower (MIN) / upper (MAX) bound
 * cannot beat the term's best value. A term without a usable bound (no field of this scan, no bound, nulls in a key
 * column, a string the two orders disagree on) is not dead. An open file is left when every term is saturated or its
 * join's build rows are all dead.
 */
final class PlaqueIcebergMultiScanFilter {

    private final Term[] terms;
    private final Types.NestedField[] fields;
    private final PlaqueThresholdState[] tau;
    private final PlaqueDistinctState[] dead;
    private final JobId jobId;
    private final IBinaryComparator cmp =
            new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();
    /** saturation only ever becomes true: once seen, it is not compared again */
    private final boolean[] isSaturated;
    private long skippedAbsent;
    private long skippedDead;

    private PlaqueIcebergMultiScanFilter(Term[] terms, Types.NestedField[] fields, PlaqueThresholdState[] tau,
            PlaqueDistinctState[] dead, JobId jobId) {
        this.terms = terms;
        this.fields = fields;
        this.tau = tau;
        this.dead = dead;
        this.jobId = jobId;
        this.isSaturated = new boolean[terms.length];
    }

    /** The columns whose manifest bounds the filter reads. */
    static Set<String> statsColumns(Map<String, String> configuration, Schema schema) {
        Set<String> names = new LinkedHashSet<>();
        String spec = configuration.get(IcebergOptions.PLAQUE_MULTI);
        if (spec == null) {
            return names;
        }
        String[] f = new String[Term.count(spec)];
        Term.decode(spec, f);
        for (String n : f) {
            if (PlaqueIcebergScanFilter.supportedField(schema, n) != null) {
                names.add(n);
            }
        }
        return names;
    }

    /** @return the scan's filter, or {@code null} when the query has none for this scan */
    static PlaqueIcebergMultiScanFilter create(Map<String, String> configuration, Schema schema,
            IHyracksTaskContext ctx) {
        String spec = configuration.get(IcebergOptions.PLAQUE_MULTI);
        if (spec == null) {
            return null;
        }
        String[] names = new String[Term.count(spec)];
        Term[] terms = Term.decode(spec, names);
        JobId jobId = ctx.getJobletContext().getJobId();
        String nodeId = ctx.getJobletContext().getServiceContext().getNodeId();
        PlaqueThresholdRegistry reg = PlaqueThresholdRegistry.INSTANCE;
        Types.NestedField[] fields = new Types.NestedField[terms.length];
        PlaqueThresholdState[] tau = new PlaqueThresholdState[terms.length];
        PlaqueDistinctState[] dead = new PlaqueDistinctState[terms.length];
        for (int i = 0; i < terms.length; i++) {
            fields[i] = PlaqueIcebergScanFilter.supportedField(schema, names[i]);
            tau[i] = reg.getOrCreate(jobId, terms[i].tauHandle, terms[i].isMax, true);
            if (terms[i].byKey) {
                dead[i] = reg.getOrCreateDistinctState(jobId, terms[i].deadHandle, nodeId, terms[i].deadSetKind);
                dead[i].keepBuildKeys();
            }
        }
        // keeps the job's states alive while the reader uses them, like the row check
        reg.openFilter(jobId);
        return new PlaqueIcebergMultiScanFilter(terms, fields, tau, dead, jobId);
    }

    /** Whether term i's aggregate can no longer change. */
    boolean saturated(int i) {
        byte[] s = terms[i].saturation;
        if (!isSaturated[i]) {
            try {
                isSaturated[i] = s != null && tau[i].isInitialized() && !tau[i].passes(s, 0, s.length, cmp, true);
            } catch (HyracksDataException e) {
                return false; // values that do not compare: not saturated, the file is read
            }
        }
        return isSaturated[i];
    }

    /** The file's [lower, upper] bounds of a BIGINT key column without nulls, or null. */
    private static long[] keyRange(DataFile file, Types.NestedField f) {
        if (f == null || f.type().typeId() != Type.TypeID.LONG) {
            return null;
        }
        Long nulls = file.nullValueCounts() == null ? null : file.nullValueCounts().get(f.fieldId());
        Long lo = PlaqueIcebergDistinctScanFilter.longBound(file, f, false);
        Long hi = PlaqueIcebergDistinctScanFilter.longBound(file, f, true);
        return nulls == null || nulls != 0 || lo == null || hi == null ? null : new long[] { lo, hi };
    }

    /** Whether no row of the file can change an aggregate or survive the joins. */
    boolean skip(FileScanTask task) {
        DataFile file = task.file();
        long[][] ranges = new long[terms.length][];
        for (int i = 0; i < terms.length; i++) {
            if (terms[i].byKey) {
                ranges[i] = keyRange(file, fields[i]);
                if (ranges[i] != null && dead[i].noBuildKeyInRange(ranges[i][0], ranges[i][1])) {
                    skippedAbsent++;
                    return true;
                }
            }
        }
        for (int i = 0; i < terms.length; i++) {
            if (saturated(i)) {
                continue;
            }
            if (terms[i].byKey) {
                if (dead[i].allDead() || ranges[i] != null && dead[i].dropsRange(ranges[i][0], ranges[i][1])) {
                    continue;
                }
                return false;
            }
            Types.NestedField f = fields[i];
            if (f == null || !tau[i].isInitialized()) {
                return false;
            }
            Object bound =
                    PlaqueIcebergScanFilter.bound(terms[i].isMax ? file.upperBounds() : file.lowerBounds(), f, file);
            Object threshold = PlaqueIcebergScanFilter.fromSerialized(f.type().typeId(), tau[i].getThresholdSnapshot());
            if (bound == null || threshold == null || PlaqueIcebergScanFilter.orderUnsafe(bound, threshold)) {
                return false;
            }
            int c = PlaqueIcebergScanFilter.compare(f.type().typeId(), bound, threshold);
            if (terms[i].isMax ? c > 0 : c < 0) {
                return false;
            }
        }
        skippedDead++;
        return true;
    }

    /** Whether no further row of the scan is needed: every term saturated or its join's build rows all dead. */
    boolean allDone() {
        for (int i = 0; i < terms.length; i++) {
            if (!saturated(i) && !(terms[i].byKey && dead[i].allDead())) {
                return false;
            }
        }
        return true;
    }

    String counts() {
        return skippedAbsent + " skipped for a key with no build row, " + skippedDead + " skipped as all dead";
    }

    void close() {
        PlaqueThresholdRegistry.INSTANCE.releaseFilter(jobId);
    }
}
