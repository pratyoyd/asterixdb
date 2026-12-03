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

import java.util.List;
import java.util.Map;

import org.apache.asterix.dataflow.data.nontagged.comparators.ComparatorUtil;
import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * PLAQUE GROUP BY MAX / MIN data skipping for an Iceberg scan, by key range. Before a data file is opened, its
 * manifest bounds of the group column give the range of group keys it can hold; if every group in that range has a
 * bound in the node's group-bound store, the weakest of those bounds (MAX: the lowest) is compared with the file's
 * upper (MAX) or lower (MIN) bound of the value column: a file that cannot beat it is not read, and any other file is
 * read with {@code value > weakest} (MAX) or {@code value < weakest} (MIN) as a Parquet row-group filter. A row
 * dropped that way is not better than the bound of its own group, whose key lies in the range.
 * <p>
 * Group column: top-level int or long (read as BIGINT); value column: long, double or string. A double column whose
 * file may hold NaN, a missing bound, a store not in slot form or of another value type, or a string bound that is
 * not {@link PlaqueIcebergScanFilter#plain}: the file is read in full.
 */
final class PlaqueIcebergGroupScanFilter {

    private final PlaqueGroupThresholdState state;
    private final boolean isMax;
    private final Types.NestedField value;
    private final Types.NestedField key;
    private final Type.TypeID type;

    private PlaqueIcebergGroupScanFilter(PlaqueGroupThresholdState state, boolean isMax, Types.NestedField value,
            Types.NestedField key) {
        this.state = state;
        this.isMax = isMax;
        this.value = value;
        this.key = key;
        this.type = value.type().typeId();
    }

    /** @return the scan's filter, or {@code null} when the query has none for this scan or the columns do not fit */
    static PlaqueIcebergGroupScanFilter create(Map<String, String> configuration, Schema schema,
            IHyracksTaskContext ctx) {
        String handle = configuration.get(IcebergOptions.PLAQUE_SCAN_HANDLE);
        String keyName = configuration.get(IcebergOptions.PLAQUE_SCAN_GROUP_FIELD);
        Types.NestedField v =
                PlaqueIcebergScanFilter.supportedField(schema, configuration.get(IcebergOptions.PLAQUE_SCAN_FIELD));
        Types.NestedField k = keyName == null ? null : schema.asStruct().field(keyName);
        if (handle == null || v == null || k == null
                || k.type().typeId() != Type.TypeID.INTEGER && k.type().typeId() != Type.TypeID.LONG) {
            return null;
        }
        boolean isMax = Boolean.parseBoolean(configuration.get(IcebergOptions.PLAQUE_SCAN_IS_MAX));
        return new PlaqueIcebergGroupScanFilter(PlaqueThresholdRegistry.INSTANCE
                .getOrCreateGroupState(ctx.getJobletContext().getJobId(), handle, isMax, 0), isMax, v, k);
    }

    /** Files with the most promising value bound first, so bounds tighten early; files without a bound first. */
    List<FileScanTask> ordered(List<FileScanTask> tasks) {
        return PlaqueIcebergScanFilter.mostPromisingFirst(tasks, this::valueBound, type, isMax);
    }

    /**
     * The weakest bound over the file's key range as a Long, Double or String matching the value column, or
     * {@code null} if it is not known (a key in the range has no bound, the file has no key bounds, or the types do
     * not match).
     */
    Object weakest(FileScanTask task) {
        DataFile file = task.file();
        // the manifest's key bounds leave out rows whose key is null: such rows form a group of their own, which
        // keeps no bound, so the file must be read unless the column cannot hold null or the file has none
        if (!key.isRequired()) {
            Long nulls = file.nullValueCounts() == null ? null : file.nullValueCounts().get(key.fieldId());
            if (nulls == null || nulls != 0) {
                return null;
            }
        }
        Long lo = (Long) PlaqueIcebergScanFilter.bound(file.lowerBounds(), key, file);
        Long hi = (Long) PlaqueIcebergScanFilter.bound(file.upperBounds(), key, file);
        if (lo == null || hi == null) {
            return null;
        }
        if (type == Type.TypeID.STRING) {
            // answers only from string slots, whose keys are whole numbers and whose bounds are strings
            byte[] w = state.weakestStringInRange(lo, hi);
            return w == null ? null : PlaqueIcebergScanFilter.fromSerialized(type, w);
        }
        boolean isDouble = type == Type.TypeID.DOUBLE;
        if (state.getPageFilterKeyType() != ATypeTag.BIGINT
                || state.getPageFilterAggType() != (isDouble ? ATypeTag.DOUBLE : ATypeTag.BIGINT)) {
            return null;
        }
        Long w = state.weakestInRange(lo, hi);
        if (w == null) {
            return null;
        }
        if (isDouble && Double.isNaN(Double.longBitsToDouble(w))) {
            return null; // MIN of a group that has only seen NaN: no row-group filter can be built from it
        }
        return isDouble ? (Object) Double.longBitsToDouble(w) : (Object) w;
    }

    /** The file's upper (MAX) or lower (MIN) bound of the value column, or {@code null}. */
    Object valueBound(FileScanTask task) {
        DataFile file = task.file();
        return PlaqueIcebergScanFilter.bound(isMax ? file.upperBounds() : file.lowerBounds(), value, file);
    }

    /** Whether no row of a file with this value bound can beat the weakest bound of its key range. */
    boolean cannotBeat(Object valueBound, Object weakest) {
        if (PlaqueIcebergScanFilter.orderUnsafe(valueBound, weakest)) {
            return false;
        }
        int cmp = type == Type.TypeID.DOUBLE ? ComparatorUtil.compareDoubles((Double) valueBound, (Double) weakest)
                : PlaqueIcebergScanFilter.compare(type, valueBound, weakest);
        return isMax ? cmp <= 0 : cmp >= 0;
    }

    Expression rowGroupFilter(Object weakest) {
        return isMax ? Expressions.greaterThan(value.name(), weakest) : Expressions.lessThan(value.name(), weakest);
    }
}
