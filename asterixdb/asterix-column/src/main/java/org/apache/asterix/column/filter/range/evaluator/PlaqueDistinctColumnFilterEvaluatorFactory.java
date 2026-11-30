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
package org.apache.asterix.column.filter.range.evaluator;

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.asterix.column.filter.IColumnFilterEvaluator;
import org.apache.asterix.column.filter.TrueColumnFilterEvaluator;
import org.apache.asterix.column.filter.range.IColumnRangeFilterEvaluatorFactory;
import org.apache.asterix.column.filter.range.IColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.accessor.ColumnRangeFilterValueAccessor;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;

/**
 * PLAQUE DISTINCT filter on a native columnar scan: a leaf is not read when every BIGINT between the column's
 * smallest and largest value on that leaf is already in the query's answer.
 * <p>
 * A leaf records no null count, so the compiler attaches this only to a column declared BIGINT and not nullable.
 */
public class PlaqueDistinctColumnFilterEvaluatorFactory implements IColumnRangeFilterEvaluatorFactory {
    private static final long serialVersionUID = 1L;
    private final String handle;
    private final String kind;
    private final ARecordType columnPath;

    public PlaqueDistinctColumnFilterEvaluatorFactory(String handle, String kind, ARecordType columnPath) {
        this.handle = handle;
        this.kind = kind;
        this.columnPath = columnPath;
    }

    @Override
    public IColumnFilterEvaluator create(FilterAccessorProvider filterAccessorProvider) throws HyracksDataException {
        IHyracksTaskContext ctx = filterAccessorProvider.getTaskContext();
        IColumnRangeFilterValueAccessor min = filterAccessorProvider.createRangeFilterValueAccessor(columnPath, true);
        IColumnRangeFilterValueAccessor max = filterAccessorProvider.createRangeFilterValueAccessor(columnPath, false);
        if (ctx == null) {
            return TrueColumnFilterEvaluator.INSTANCE;
        }
        PlaqueDistinctState state =
                PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(ctx.getJobletContext().getJobId(), handle,
                        ctx.getJobletContext().getServiceContext().getNodeId(), kind);
        // a primary key, a column this component does not have or one that is not a BIGINT gives no per-leaf range:
        // such a leaf is skipped only when the set drops every row (a join whose build rows are all dead)
        if (!(min instanceof ColumnRangeFilterValueAccessor)
                || ((ColumnRangeFilterValueAccessor) min).getTypeTag() != ATypeTag.BIGINT) {
            return () -> {
                state.scanLeaves.increment();
                if (state.allDead()) {
                    state.scanLeavesSkipped.increment();
                    return false;
                }
                return true;
            };
        }
        return () -> {
            state.scanLeaves.increment();
            long lo = min.getNormalizedValue();
            long hi = max.getNormalizedValue();
            if (state.allDead() || lo <= hi && state.dropsRange(lo, hi)) {
                state.scanLeavesSkipped.increment();
                return false;
            }
            return true;
        };
    }

    @Override
    public String toString() {
        return "PLAQUE_DISTINCT_LEAF_FILTER(" + handle + ")";
    }
}
