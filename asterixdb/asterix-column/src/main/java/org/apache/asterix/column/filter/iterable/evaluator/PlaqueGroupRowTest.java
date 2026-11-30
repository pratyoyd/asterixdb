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
import org.apache.asterix.column.values.IColumnValuesReader;
import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.api.IPointable;
import org.apache.hyracks.data.std.primitive.VoidPointable;

/**
 * PLAQUE GROUP BY MAX/MIN inside the native columnar reader: a row whose value cannot beat the bound of its own group
 * (read from the node's group-bound store, live) is dropped before the row is assembled. Rows with a null or missing
 * value are kept; a row whose group has no bound is kept. Where either column holds arrays in this component the
 * test is not used on it.
 */
public class PlaqueGroupRowTest implements IPlaqueRowTest {
    private static final long serialVersionUID = 1L;
    private final String handle;
    private final boolean isMax;
    private final ARecordType valuePath;
    private final ARecordType groupPath;

    public PlaqueGroupRowTest(String handle, boolean isMax, ARecordType valuePath, ARecordType groupPath) {
        this.handle = handle;
        this.isMax = isMax;
        this.valuePath = valuePath;
        this.groupPath = groupPath;
    }

    @Override
    public IScalarEvaluator create(FilterAccessorProvider provider, IHyracksTaskContext ctx)
            throws HyracksDataException {
        boolean repeated = provider.getOrCreateColumnReaders(valuePath).stream()
                .anyMatch(IColumnValuesReader::isRepeated)
                || provider.getOrCreateColumnReaders(groupPath).stream().anyMatch(IColumnValuesReader::isRepeated);
        IScalarEvaluator value = provider.createColumnAccessEvaluator(valuePath);
        IScalarEvaluator group = provider.createColumnAccessEvaluator(groupPath);
        if (ctx == null) {
            return null;
        }
        PlaqueGroupThresholdState state = PlaqueThresholdRegistry.INSTANCE
                .getOrCreateGroupState(ctx.getJobletContext().getJobId(), handle, isMax, 0);
        if (repeated) {
            state.countScanTestDecline();
            return null;
        }
        IPointable v = new VoidPointable();
        IPointable g = new VoidPointable();
        IBinaryComparator cmp =
                new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();
        return (tuple, result) -> {
            value.evaluate(tuple, v);
            byte tag = v.getByteArray()[v.getStartOffset()];
            if (tag == ATypeTag.SERIALIZED_MISSING_TYPE_TAG || tag == ATypeTag.SERIALIZED_NULL_TYPE_TAG) {
                PlaqueRowFilterEvaluatorFactory.keep(result, true);
                return;
            }
            group.evaluate(tuple, g);
            boolean keep = state.test(g.getByteArray(), g.getStartOffset(), g.getLength(), v.getByteArray(),
                    v.getStartOffset(), v.getLength(), cmp) != PlaqueGroupThresholdState.DROP;
            state.countScanRows(1, keep ? 0 : 1);
            PlaqueRowFilterEvaluatorFactory.keep(result, keep);
        };
    }

    @Override
    public String toString() {
        return "GROUP " + (isMax ? "MAX(" : "MIN(") + handle + ")";
    }
}
