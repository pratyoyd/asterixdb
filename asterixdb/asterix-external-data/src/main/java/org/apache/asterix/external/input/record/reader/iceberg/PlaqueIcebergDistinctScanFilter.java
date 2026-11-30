package org.apache.asterix.external.input.record.reader.iceberg;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.parquet.ParquetValueReader;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.schema.MessageType;

/**
 * PLAQUE DISTINCT filter for an Iceberg scan. The query keeps a set of the DISTINCT column's values that are already
 * in its answer; a row with such a value cannot change the answer. Before a data file is opened:
 * <ul>
 * <li>level 2: a long column whose manifest bounds say every value from lower to upper is in the set is not read;</li>
 * <li>level 3: any other file is read with {@code column NOT IN (set)} as a Parquet row-group filter, which Iceberg
 * evaluates against each row group's dictionary and so skips row groups that hold only values of the set;</li>
 * <li>level 4: in a row group that is read, rows of a string column are dropped by their dictionary entry, see
 * {@link PlaqueDistinctDictionaryReader}.</li>
 * </ul>
 * Only top-level long and string columns are supported; anything else reads the file as if this class were not there.
 */
final class PlaqueIcebergDistinctScanFilter {

    private final PlaqueDistinctState state;
    private final Types.NestedField field;
    private final int level;
    /** Larger sets are not sent to the Parquet reader as a NOT IN list. */
    private final int notInMax;
    /** Rows dropped by dictionary entry (level 4); one element so that the reader can count into it. */
    private final long[] rowsDropped = new long[1];

    private PlaqueIcebergDistinctScanFilter(PlaqueDistinctState state, Types.NestedField field, int level,
            int notInMax) {
        this.state = state;
        this.field = field;
        this.level = level;
        this.notInMax = notInMax;
    }

    /** The column if it can be used for skipping, else {@code null}. */
    static Types.NestedField supportedField(Schema schema, String name) {
        Types.NestedField f = name == null ? null : schema.asStruct().field(name);
        if (f == null) {
            return null;
        }
        Type.TypeID id = f.type().typeId();
        return id == Type.TypeID.LONG || id == Type.TypeID.STRING ? f : null;
    }

    /** @return the scan's filter, or {@code null} when the query has none for this scan */
    static PlaqueIcebergDistinctScanFilter create(Map<String, String> configuration, Schema schema,
            IHyracksTaskContext ctx) {
        String handle = configuration.get(IcebergOptions.PLAQUE_DISTINCT_HANDLE);
        Types.NestedField f = supportedField(schema, configuration.get(IcebergOptions.PLAQUE_DISTINCT_FIELD));
        if (handle == null || f == null) {
            return null;
        }
        PlaqueDistinctState state = PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(
                ctx.getJobletContext().getJobId(), handle, ctx.getJobletContext().getServiceContext().getNodeId(),
                configuration.get(IcebergOptions.PLAQUE_DISTINCT_SET));
        String min = configuration.get(IcebergOptions.PLAQUE_DISTINCT_MIN);
        String max = configuration.get(IcebergOptions.PLAQUE_DISTINCT_MAX);
        if (min != null && max != null) {
            state.initRange(Long.parseLong(min), Long.parseLong(max));
        }
        return new PlaqueIcebergDistinctScanFilter(state, f,
                Integer.parseInt(configuration.get(IcebergOptions.PLAQUE_DISTINCT_LEVEL)),
                Integer.parseInt(configuration.get(IcebergOptions.PLAQUE_DISTINCT_NOTINMAX)));
    }

    static final int ALIVE_IN_MAX = 200;

    /** The file's lower or upper bound for a long column, or {@code null} if the manifest has none. */
    static Long longBound(DataFile file, Types.NestedField field, boolean upper) {
        if (field.type().typeId() != Type.TypeID.LONG) {
            return null;
        }
        Map<Integer, ByteBuffer> bounds = upper ? file.upperBounds() : file.lowerBounds();
        ByteBuffer b = bounds == null ? null : bounds.get(field.fieldId());
        return b == null ? null : Conversions.fromByteBuffer(field.type(), b);
    }

    /** Whether every value the file can hold is already in the answer. Nulls are not: they are never recorded. */
    boolean allSeen(FileScanTask task) {
        DataFile file = task.file();
        Long lower = longBound(file, field, false);
        Long upper = longBound(file, field, true);
        Long nulls = file.nullValueCounts() == null ? null : file.nullValueCounts().get(field.fieldId());
        // allDead: the set stands for the dead keys of a join whose build rows are all dead; no row is needed
        return state.allDead() || level >= 2 && lower != null && upper != null && nulls != null && nulls == 0
                && state.dropsRange(lower, upper);
    }

    /** Whether the set stands for a join whose build rows are all dead: no further row of the scan is needed. */
    boolean allDead() {
        return state.allDead();
    }

    /** {@code column NOT IN (seen values)}, or {@code null} if there is nothing usable to send. */
    Expression rowGroupFilter(FileScanTask task) {
        // dead keys of a join: with few alive keys between the file's bounds, only a row group that can hold one of
        // them is read. Iceberg compares a list with a row group's smallest and largest value only up to
        // ALIVE_IN_MAX values.
        Long lower = longBound(task.file(), field, false);
        Long upper = longBound(task.file(), field, true);
        List<Object> alive = level >= 3 && lower != null && upper != null
                ? state.aliveValues(lower, upper, Math.min(notInMax, ALIVE_IN_MAX)) : null;
        if (alive != null) {
            return alive.isEmpty() ? Expressions.isNull(field.name())
                    : Expressions.or(Expressions.isNull(field.name()), Expressions.in(field.name(), alive));
        }
        List<Object> values = level >= 3 ? state.values(notInMax) : null;
        return values == null || values.isEmpty() ? null : Expressions.notIn(field.name(), values);
    }

    /** Whether rows are dropped inside the reader (level 4). */
    boolean dropsRows() {
        return level >= 4;
    }

    /** The level 4 reader for a file with this schema, or {@code null} to read the file as usual. */
    ParquetValueReader<Record> dictionaryReader(Schema projected, MessageType fileSchema) {
        return level >= 4 ? PlaqueDistinctDictionaryReader.create(projected, fileSchema, field, state, rowsDropped)
                : null;
    }

    long rowsDropped() {
        return rowsDropped[0];
    }
}
