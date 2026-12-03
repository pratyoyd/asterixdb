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
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdState;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * PLAQUE runtime data skipping for an Iceberg scan. The compiler names a column and the handle of a threshold that
 * the query learns while it runs (the best MAX/MIN seen so far). Before a data file is opened, its manifest bound for
 * that column is compared with the current threshold: a file that cannot beat it is not read at all, and any other
 * file is read with {@code column > threshold} (MAX) or {@code column < threshold} (MIN) as a Parquet row-group
 * filter. Rows equal to the threshold are dropped: the threshold is a value some operator has already taken into
 * account, so an equal value cannot change the result.
 * <p>
 * Top-level long, double and string columns are supported; anything else, a missing bound, or a double column whose
 * file may hold NaN (which the bounds do not cover) reads the file as if this class were not there.
 * <p>
 * Strings: a file bound may be shortened by the table's metrics setting (by default to 16 characters). A shortened
 * lower bound is a prefix of the real one and a shortened upper bound is rounded up, so the tests only skip less.
 * AsterixDB orders strings by 16-bit unit, Iceberg and Parquet by code point; the two agree unless a string has a
 * character at or above U+D800 (a surrogate, or U+E000 to U+FFFF). A bound or threshold with such a character is not
 * {@link #plain}, and then the file is read without file or row-group skipping ({@link #orderUnsafe}): with plain
 * strings on both sides, a value that is on the far side of the bound in one order is so in the other.
 */
final class PlaqueIcebergScanFilter {

    private final PlaqueThresholdState state;
    private final boolean isMax;
    private final Types.NestedField field;
    private final Type.TypeID type;

    private PlaqueIcebergScanFilter(PlaqueThresholdState state, boolean isMax, Types.NestedField field) {
        this.state = state;
        this.isMax = isMax;
        this.field = field;
        this.type = field.type().typeId();
    }

    /** The column if it can be used for skipping, else {@code null}. */
    static Types.NestedField supportedField(Schema schema, String name) {
        Types.NestedField f = name == null ? null : schema.asStruct().field(name);
        if (f == null) {
            return null;
        }
        Type.TypeID id = f.type().typeId();
        return id == Type.TypeID.LONG || id == Type.TypeID.DOUBLE || id == Type.TypeID.STRING ? f : null;
    }

    /** @return the scan's filter, or {@code null} when the query has none for this scan */
    static PlaqueIcebergScanFilter create(Map<String, String> configuration, Schema schema, IHyracksTaskContext ctx) {
        String handle = configuration.get(IcebergOptions.PLAQUE_SCAN_HANDLE);
        Types.NestedField f = supportedField(schema, configuration.get(IcebergOptions.PLAQUE_SCAN_FIELD));
        // a GROUP BY MAX/MIN filter is PlaqueIcebergGroupScanFilter
        if (handle == null || f == null || configuration.get(IcebergOptions.PLAQUE_SCAN_GROUP_FIELD) != null) {
            return null;
        }
        boolean isMax = Boolean.parseBoolean(configuration.get(IcebergOptions.PLAQUE_SCAN_IS_MAX));
        return new PlaqueIcebergScanFilter(
                PlaqueThresholdRegistry.INSTANCE.getOrCreate(ctx.getJobletContext().getJobId(), handle, isMax), isMax,
                f);
    }

    /**
     * The tasks with the most promising files first (highest upper bound for MAX, lowest lower bound for MIN), so the
     * threshold tightens early. Files without a usable bound come first: they have to be read anyway.
     */
    List<FileScanTask> ordered(List<FileScanTask> tasks) {
        return mostPromisingFirst(tasks, this::bound, type, isMax);
    }

    /** {@code tasks} sorted by their bound: best first for MAX / MIN, tasks without a bound before all others. */
    static List<FileScanTask> mostPromisingFirst(List<FileScanTask> tasks, Function<FileScanTask, Object> bound,
            Type.TypeID type, boolean isMax) {
        Map<FileScanTask, Object> bounds = new IdentityHashMap<>();
        for (FileScanTask t : tasks) {
            bounds.put(t, bound.apply(t));
        }
        List<FileScanTask> sorted = new ArrayList<>(tasks);
        sorted.sort((a, b) -> {
            Object x = bounds.get(a);
            Object y = bounds.get(b);
            if (x == null || y == null) {
                return x == null ? y == null ? 0 : -1 : 1;
            }
            return isMax ? compare(type, y, x) : compare(type, x, y);
        });
        return sorted;
    }

    /** The current threshold as a Long, Double or String matching the column, or {@code null} if there is none. */
    Object threshold() {
        byte[] s = state.isInitialized() ? state.getThresholdSnapshot() : null;
        return s == null ? null : fromSerialized(type, s);
    }

    /**
     * A serialized AsterixDB value as the Long, Double or String a column of this type is compared as, or
     * {@code null} if the value has another type.
     */
    static Object fromSerialized(Type.TypeID type, byte[] s) {
        if (type == Type.TypeID.STRING) {
            return s.length >= 2 && s[0] == ATypeTag.SERIALIZED_STRING_TYPE_TAG ? UTF8StringUtil.toString(s, 1) : null;
        }
        if (s.length != 9) {
            return null;
        }
        long bits = ByteBuffer.wrap(s, 1, 8).getLong();
        if (type == Type.TypeID.DOUBLE) {
            return s[0] == ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG ? (Object) Double.longBitsToDouble(bits) : null;
        }
        return s[0] == ATypeTag.SERIALIZED_INT64_TYPE_TAG ? (Object) bits : null;
    }

    /** The file's upper (MAX) or lower (MIN) bound for the column, or {@code null} if it cannot be relied on. */
    Object bound(FileScanTask task) {
        DataFile file = task.file();
        return bound(isMax ? file.upperBounds() : file.lowerBounds(), field, file);
    }

    /** A manifest bound of column f as a Long, Double or String, or {@code null} if it cannot be relied on. */
    static Object bound(Map<Integer, ByteBuffer> bounds, Types.NestedField f, DataFile file) {
        ByteBuffer b = bounds == null ? null : bounds.get(f.fieldId());
        if (b == null) {
            return null;
        }
        if (f.type().typeId() == Type.TypeID.DOUBLE) {
            Long nans = file.nanValueCounts() == null ? null : file.nanValueCounts().get(f.fieldId());
            if (nans == null || nans != 0) {
                return null;
            }
        }
        Object o;
        try {
            o = Conversions.fromByteBuffer(f.type(), b);
        } catch (RuntimeException e) {
            return null; // a string bound that is not valid UTF-8 (a writer that cut it by bytes): no bound
        }
        return o instanceof Integer ? (Object) Long.valueOf((Integer) o) : o instanceof CharSequence ? o.toString() : o;
    }

    /** Whether a string has no character at or above U+D800: AsterixDB and Iceberg order such strings alike. */
    static boolean plain(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) >= 0xD800) {
                return false;
            }
        }
        return true;
    }

    /** Whether a string bound or threshold is not {@link #plain}, so the file must not be skipped or filtered. */
    static boolean orderUnsafe(Object bound, Object threshold) {
        return bound instanceof String && !plain((String) bound)
                || threshold instanceof String && !plain((String) threshold);
    }

    /** Two values of a column of this type, in AsterixDB's order for plain strings. */
    static int compare(Type.TypeID type, Object a, Object b) {
        switch (type) {
            case DOUBLE:
                return Double.compare((Double) a, (Double) b);
            case STRING:
                return ((String) a).compareTo((String) b);
            default:
                return Long.compare((Long) a, (Long) b);
        }
    }

    /** Whether no row of a file with this bound can be better than the threshold. */
    boolean cannotBeat(Object bound, Object threshold) {
        if (orderUnsafe(bound, threshold)) {
            return false;
        }
        int cmp = compare(type, bound, threshold);
        return isMax ? cmp <= 0 : cmp >= 0;
    }

    Expression rowGroupFilter(Object threshold) {
        return isMax ? Expressions.greaterThan(field.name(), threshold) : Expressions.lessThan(field.name(), threshold);
    }
}
