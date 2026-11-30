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

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;

/**
 * PLAQUE DISTINCT filter on a native columnar scan: a row whose DISTINCT value is already in the query's answer is
 * dropped inside the columnar reader, before its other columns are assembled. Null and missing values are kept.
 * <p>
 * With {@code dropSeen} off it keeps every row. It is still needed then, next to the leaf skip of
 * {@code PlaqueDistinctColumnFilterEvaluatorFactory}: a scan without a row filter returns the rows of a leaf it did
 * not read as empty records, and only a scan with a row filter leaves them out.
 * <p>
 * The compiler attaches this only to a column declared as a non-nullable BIGINT or string, so the column is neither
 * repeated nor of mixed type.
 */
public class PlaqueDistinctRowTest implements IPlaqueRowTest {
    private static final long serialVersionUID = 1L;
    private final String handle;
    private final String kind;
    private final ARecordType columnPath;
    private final boolean dropSeen;

    public PlaqueDistinctRowTest(String handle, String kind, ARecordType columnPath, boolean dropSeen) {
        this.handle = handle;
        this.kind = kind;
        this.columnPath = columnPath;
        this.dropSeen = dropSeen;
    }

    @Override
    public IScalarEvaluator create(FilterAccessorProvider provider, IHyracksTaskContext ctx)
            throws HyracksDataException {
        IScalarEvaluator value = provider.createColumnAccessEvaluator(columnPath);
        if (!dropSeen || ctx == null) {
            return (tuple, result) -> PlaqueRowFilterEvaluatorFactory.keep(result, true);
        }
        PlaqueDistinctState state =
                PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(ctx.getJobletContext().getJobId(), handle,
                        ctx.getJobletContext().getServiceContext().getNodeId(), kind);
        state.setScanTestsRows();
        return notSeen(value, state);
    }

    /** True for a value that is null, missing or not yet in the answer; false (and counted) for a seen one. */
    static IScalarEvaluator notSeen(IScalarEvaluator value, PlaqueDistinctState state) {
        IPointable v = new VoidPointable();
        return (tuple, result) -> {
            value.evaluate(tuple, v);
            byte tag = v.getByteArray()[v.getStartOffset()];
            if (tag != ATypeTag.SERIALIZED_MISSING_TYPE_TAG && tag != ATypeTag.SERIALIZED_NULL_TYPE_TAG
                    && state.drops(v.getByteArray(), v.getStartOffset(), v.getLength())) {
                state.scanRowsDropped.increment();
                PlaqueRowFilterEvaluatorFactory.keep(result, false);
            } else {
                PlaqueRowFilterEvaluatorFactory.keep(result, true);
            }
        };
    }

    @Override
    public String toString() {
        return "DISTINCT(" + handle + (dropSeen ? ")" : ", keep all)");
    }
}
