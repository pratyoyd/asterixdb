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
package org.apache.asterix.runtime.operators.plaque;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.logging.Logger;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntime;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.operators.base.AbstractOneInputOneOutputOneFramePushRuntime;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;

/**
 * The combined check of an aggregate with several MIN / MAX (multi-MIN). Each term stands for one of the aggregates
 * and judges a row either by the aggregate's own column on the row (value term: dead when the value cannot beat the
 * term's best value τ) or by a join key (key term: dead when the key is in the dead set the join's helper keeps). A
 * row is dropped only when every term is dead or saturated for it (it can improve no aggregate), or when some key
 * term's build side has no row with its key (the join would drop it). A term is saturated when τ has reached the best
 * value the query's WHERE allows for its column.
 */
public class PlaqueMultiFilterRuntimeFactory implements IPushRuntimeFactory {
    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = Logger.getLogger(PlaqueMultiFilterRuntimeFactory.class.getName());

    /** One aggregate of the check; serializable configuration. */
    public static final class Term implements Serializable {
        private static final long serialVersionUID = 1L;
        /** the column of the row: the aggregate's value (value term) or the join key (key term) */
        public int columnIdx;
        public boolean byKey;
        /** handle of the aggregate's best value */
        public String tauHandle;
        public boolean isMax;
        /** serialized best value the WHERE allows, or null */
        public byte[] saturation;
        /** key term: handle and kind of the helper's dead-key set */
        public String deadHandle;
        public String deadSetKind;

        /**
         * The terms with the scan's field of each (empty if the term's column is not a field of that scan), as one
         * string for an Iceberg scan's options: per term {@code byKey,tauHandle,isMax,deadHandle,deadSetKind,field,
         * saturation in hex}, terms separated by ';'.
         */
        public static String encode(Term[] terms, String[] fields) {
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < terms.length; i++) {
                Term t = terms[i];
                sb.append(i > 0 ? ";" : "").append(t.byKey).append(',').append(t.tauHandle).append(',').append(t.isMax)
                        .append(',').append(t.deadHandle == null ? "" : t.deadHandle).append(',')
                        .append(t.deadSetKind == null ? "" : t.deadSetKind).append(',')
                        .append(fields[i] == null ? "" : fields[i]).append(',');
                if (t.saturation != null) {
                    for (byte b : t.saturation) {
                        sb.append(String.format("%02x", b & 0xff));
                    }
                }
            }
            return sb.toString();
        }

        /** The terms of {@link #encode}; their field names are put into fieldsOut. */
        public static Term[] decode(String s, String[] fieldsOut) {
            String[] parts = s.split(";", -1);
            Term[] terms = new Term[parts.length];
            for (int i = 0; i < parts.length; i++) {
                String[] p = parts[i].split(",", -1);
                Term t = new Term();
                t.byKey = Boolean.parseBoolean(p[0]);
                t.tauHandle = p[1];
                t.isMax = Boolean.parseBoolean(p[2]);
                t.deadHandle = p[3].isEmpty() ? null : p[3];
                t.deadSetKind = p[4].isEmpty() ? null : p[4];
                fieldsOut[i] = p[5].isEmpty() ? null : p[5];
                if (!p[6].isEmpty()) {
                    t.saturation = new byte[p[6].length() / 2];
                    for (int j = 0; j < t.saturation.length; j++) {
                        t.saturation[j] = (byte) Integer.parseInt(p[6].substring(2 * j, 2 * j + 2), 16);
                    }
                }
                t.columnIdx = -1;
                terms[i] = t;
            }
            return terms;
        }

        /** Number of terms in an {@link #encode}d string. */
        public static int count(String s) {
            return s.split(";", -1).length;
        }

        @Override
        public String toString() {
            return (byKey ? "key" : "value") + "@" + columnIdx + " " + (isMax ? "MAX" : "MIN") + " " + tauHandle
                    + (byKey ? " dead=" + deadHandle : "") + (saturation != null ? " saturates" : "");
        }
    }

    private final Term[] terms;
    /**
     * The SELECT's own condition. Its PLAQUE part is true for every row, but a rule may have merged a WHERE of the
     * query into the same SELECT (ConsolidateSelectsRule), so it is evaluated like any SELECT's.
     */
    private final org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory cond;
    private final org.apache.hyracks.algebricks.data.IBinaryBooleanInspectorFactory bbiFactory;

    public PlaqueMultiFilterRuntimeFactory(Term[] terms,
            org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory cond,
            org.apache.hyracks.algebricks.data.IBinaryBooleanInspectorFactory bbiFactory) {
        this.terms = terms;
        this.cond = cond;
        this.bbiFactory = bbiFactory;
    }

    /** The states a term reads; null fields where the term has none. */
    static final class TermState {
        PlaqueThresholdState tau;
        PlaqueDistinctState dead;
        /** saturation only ever becomes true: once seen, it is not compared again */
        boolean saturated;
    }

    static boolean unknown(byte[] b, int start, int len) {
        return len <= 0 || b[start] == ATypeTag.SERIALIZED_NULL_TYPE_TAG
                || b[start] == ATypeTag.SERIALIZED_MISSING_TYPE_TAG
                || b[start] == ATypeTag.SERIALIZED_SYSTEM_NULL_TYPE_TAG;
    }

    /** Whether the term's aggregate can no longer change: τ has reached the best value the WHERE allows. */
    static boolean saturated(Term term, TermState st, IBinaryComparator cmp) throws HyracksDataException {
        if (!st.saturated) {
            st.saturated = term.saturation != null && st.tau.isInitialized()
                    && !st.tau.passes(term.saturation, 0, term.saturation.length, cmp, true);
        }
        return st.saturated;
    }

    /** 0 keep, 1 drop because some key has no build row, 2 drop because every term is dead or saturated. */
    static int decide(Term[] terms, TermState[] states, byte[][] data, int[] start, int[] len, IBinaryComparator cmp)
            throws HyracksDataException {
        for (int i = 0; i < terms.length; i++) {
            if (terms[i].byKey) {
                if (unknown(data[i], start[i], len[i])) {
                    return 0; // conservative: never judged by a key that is not there
                }
                if (states[i].dead.absent(data[i], start[i], len[i])) {
                    return 1;
                }
            }
        }
        for (int i = 0; i < terms.length; i++) {
            Term term = terms[i];
            TermState st = states[i];
            boolean dead;
            if (term.byKey) {
                dead = st.dead.drops(data[i], start[i], len[i]);
            } else {
                // SQL MIN / MAX ignore NULL and MISSING: such a value never changes the aggregate
                dead = unknown(data[i], start[i], len[i]) || !st.tau.passes(data[i], start[i], len[i], cmp, true);
            }
            if (!dead && !saturated(term, st, cmp)) {
                return 0;
            }
        }
        return 2;
    }

    @Override
    public IPushRuntime[] createPushRuntime(IHyracksTaskContext ctx) throws HyracksDataException {
        return new IPushRuntime[] { new AbstractOneInputOneOutputOneFramePushRuntime() {
            private JobId jobId;
            private TermState[] states;
            private IBinaryComparator cmp;
            private final byte[][] data = new byte[terms.length][];
            private final int[] start = new int[terms.length];
            private final int[] len = new int[terms.length];
            private long total;
            private long droppedWhere;
            private org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator eval;
            private org.apache.hyracks.algebricks.data.IBinaryBooleanInspector bbi;
            private final org.apache.hyracks.data.std.api.IPointable p =
                    new org.apache.hyracks.data.std.primitive.VoidPointable();
            private long droppedAbsent;
            private long droppedDead;

            @Override
            public void open() throws HyracksDataException {
                initAccessAppendRef(ctx);
                jobId = ctx.getJobletContext().getJobId();
                String nodeId = ctx.getJobletContext().getServiceContext().getNodeId();
                PlaqueThresholdRegistry reg = PlaqueThresholdRegistry.INSTANCE;
                states = new TermState[terms.length];
                for (int i = 0; i < terms.length; i++) {
                    states[i] = new TermState();
                    states[i].tau = reg.getOrCreate(jobId, terms[i].tauHandle, terms[i].isMax, true);
                    if (terms[i].byKey) {
                        states[i].dead =
                                reg.getOrCreateDistinctState(jobId, terms[i].deadHandle, nodeId, terms[i].deadSetKind);
                        states[i].dead.keepBuildKeys();
                    }
                }
                reg.openFilter(jobId);
                eval = cond.createScalarEvaluator(new org.apache.hyracks.algebricks.runtime.evaluators.EvaluatorContext(
                        ctx, ctx.getWarningCollector()));
                bbi = bbiFactory.createBinaryBooleanInspector(ctx);
                cmp = new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();
                super.open();
            }

            @Override
            public void nextFrame(ByteBuffer buffer) throws HyracksDataException {
                tAccess.reset(buffer);
                int nTuple = tAccess.getTupleCount();
                total += nTuple;
                for (int t = 0; t < nTuple; t++) {
                    tRef.reset(tAccess, t);
                    eval.evaluate(tRef, p);
                    if (!bbi.getBooleanValue(p.getByteArray(), p.getStartOffset(), p.getLength())) {
                        droppedWhere++; // by the query's own condition, merged into this SELECT
                        continue;
                    }
                    for (int i = 0; i < terms.length; i++) {
                        int c = terms[i].columnIdx;
                        data[i] = tRef.getFieldData(c);
                        start[i] = tRef.getFieldStart(c);
                        len[i] = tRef.getFieldLength(c);
                    }
                    int d = decide(terms, states, data, start, len, cmp);
                    if (d == 0) {
                        appendTupleToFrame(t);
                    } else if (d == 1) {
                        droppedAbsent++;
                    } else {
                        droppedDead++;
                    }
                }
                // early send, as in the other PLAQUE filters: a kept row may carry the value that moves τ
                if (appender.getTupleCount() > 0) {
                    appender.flush(writer);
                }
            }

            @Override
            public void close() throws HyracksDataException {
                StringBuilder sat = new StringBuilder();
                try {
                    for (int i = 0; states != null && i < terms.length; i++) {
                        sat.append(saturated(terms[i], states[i], cmp) ? 'S' : '-');
                    }
                } catch (HyracksDataException e) {
                    sat.append('?');
                }
                LOGGER.warning(String.format(
                        "PLAQUE_MULTI_FILTER_STATS [job=%s, task=%s] total=%d, dropped=%d, droppedAbsent=%d, "
                                + "droppedDead=%d, droppedWhere=%d, saturated=%s, terms=%s",
                        jobId, ctx.getTaskAttemptId(), total, droppedAbsent + droppedDead, droppedAbsent, droppedDead,
                        droppedWhere, sat, Arrays.toString(terms)));
                try {
                    super.close();
                } finally {
                    if (jobId != null) {
                        PlaqueThresholdRegistry.INSTANCE.releaseFilter(jobId);
                    }
                }
            }

            @Override
            public void flush() throws HyracksDataException {
                appender.flush(writer);
            }
        } };
    }

    @Override
    public String toString() {
        return "plaque-multi-filter " + Arrays.toString(terms);
    }
}
