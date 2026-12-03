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

import java.io.DataOutput;
import java.io.IOException;
import java.util.Map;

import org.apache.asterix.dataflow.data.nontagged.comparators.AGenericAscBinaryComparatorFactory;
import org.apache.asterix.external.util.ExternalDataConstants.IcebergOptions;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdState;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.dataflow.value.IBinaryComparator;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.data.std.util.ArrayBackedValueStorage;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.apache.hyracks.util.string.UTF8StringWriter;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * PLAQUE scalar MAX / MIN inside an Iceberg reader: after Iceberg has read a row and before AsterixDB converts it,
 * a row whose value cannot beat the best value found so far is dropped. The value is written as the AsterixDB value
 * the parser would make of it (int and long as BIGINT, float as FLOAT, double as DOUBLE, string as STRING) and
 * compared by the PLAQUE tuple filter's own test (same state, same comparator, an equal value dropped). Null values
 * are kept.
 * <p>
 * Only top-level int, long, float, double and string columns; for any other column {@link #create} returns
 * {@code null} and says so in the log.
 * <p>
 * GROUP BY MAX / MIN: with a group column (int, long or string, written as BIGINT or STRING as the parser does), the
 * row is tested against the bound of its own group in the node's group-bound store instead.
 */
final class PlaqueIcebergRowTest {
    private static final Logger LOGGER = LogManager.getLogger();
    private final PlaqueThresholdState state;
    private final String field;
    private final Type.TypeID type;
    private final IBinaryComparator comparator =
            new AGenericAscBinaryComparatorFactory(BuiltinType.ANY, BuiltinType.ANY).createBinaryComparator();
    // the row's value as written by write(): the fixed array for a number, the string buffer's array for a string
    private byte[] value = new byte[9];
    private final ArrayBackedValueStorage stringValue = new ArrayBackedValueStorage();
    private final UTF8StringWriter stringWriter = new UTF8StringWriter();
    // GROUP BY MAX/MIN, else null
    private final PlaqueGroupThresholdState groupState;
    private final String groupField;
    private final Type.TypeID groupType;
    private final byte[] key = new byte[9];
    private long tested;
    private long dropped;

    PlaqueIcebergRowTest(PlaqueThresholdState state, String field, Type.TypeID type) {
        this(state, field, type, null, null, null);
    }

    private PlaqueIcebergRowTest(PlaqueThresholdState state, String field, Type.TypeID type,
            PlaqueGroupThresholdState groupState, String groupField, Type.TypeID groupType) {
        this.state = state;
        this.field = field;
        this.type = type;
        this.groupState = groupState;
        this.groupField = groupField;
        this.groupType = groupType;
    }

    /** @return the reader's row test, or {@code null} when the query has none or the column is not supported */
    static PlaqueIcebergRowTest create(Map<String, String> configuration, Schema schema, IHyracksTaskContext ctx) {
        String handle = configuration.get(IcebergOptions.PLAQUE_ROW_TEST_HANDLE);
        String name = configuration.get(IcebergOptions.PLAQUE_ROW_TEST_FIELD);
        if (handle == null || name == null) {
            return null;
        }
        Types.NestedField f = schema.asStruct().field(name);
        Type.TypeID id = f == null ? null : f.type().typeId();
        if (id != Type.TypeID.INTEGER && id != Type.TypeID.LONG && id != Type.TypeID.FLOAT && id != Type.TypeID.DOUBLE
                && id != Type.TypeID.STRING) {
            LOGGER.info("plaque iceberg row test off: column {} has type {}", name, f == null ? "none" : f.type());
            return null;
        }
        boolean isMax = Boolean.parseBoolean(configuration.get(IcebergOptions.PLAQUE_ROW_TEST_IS_MAX));
        String groupName = configuration.get(IcebergOptions.PLAQUE_ROW_TEST_GROUP_FIELD);
        if (groupName != null) {
            Types.NestedField g = schema.asStruct().field(groupName);
            Type.TypeID gid = g == null ? null : g.type().typeId();
            if (gid != Type.TypeID.INTEGER && gid != Type.TypeID.LONG && gid != Type.TypeID.STRING) {
                LOGGER.info("plaque iceberg group row test off: group column {} has type {}", groupName,
                        g == null ? "none" : g.type());
                return null;
            }
            return new PlaqueIcebergRowTest(null, name, id, PlaqueThresholdRegistry.INSTANCE
                    .getOrCreateGroupState(ctx.getJobletContext().getJobId(), handle, isMax, 0), groupName, gid);
        }
        return new PlaqueIcebergRowTest(
                PlaqueThresholdRegistry.INSTANCE.getOrCreate(ctx.getJobletContext().getJobId(), handle, isMax), name,
                id);
    }

    /** The rows of one file with this test applied; {@code rows} itself when test is {@code null}. */
    static CloseableIterable<Record> apply(PlaqueIcebergRowTest test, CloseableIterable<Record> rows) {
        return test == null ? rows : CloseableIterable.filter(rows, test::keep);
    }

    boolean keep(Record r) {
        Object v = r.getField(field);
        if (v == null) {
            return true;
        }
        tested++;
        int len = write(v);
        boolean keep;
        try {
            if (groupState != null) {
                Object k = r.getField(groupField);
                byte[] kb = k == null ? null : writeKey(k);
                keep = kb == null || groupState.test(kb, 0, kb == key ? 9 : kb.length, value, 0, len,
                        comparator) != PlaqueGroupThresholdState.DROP;
            } else {
                keep = state.passes(value, 0, len, comparator, true);
            }
        } catch (HyracksDataException e) {
            throw new IllegalStateException(e);
        }
        if (!keep) {
            dropped++;
        }
        return keep;
    }

    /** Writes v into value as the AsterixDB value the Iceberg parser makes of it; returns its length. */
    int write(Object v) {
        switch (type) {
            case INTEGER:
                return putLong(ATypeTag.SERIALIZED_INT64_TYPE_TAG, (Integer) v);
            case LONG:
                return putLong(ATypeTag.SERIALIZED_INT64_TYPE_TAG, (Long) v);
            case DOUBLE:
                return putLong(ATypeTag.SERIALIZED_DOUBLE_TYPE_TAG, Double.doubleToLongBits((Double) v));
            case STRING:
                try {
                    stringValue.reset();
                    DataOutput out = stringValue.getDataOutput();
                    out.writeByte(ATypeTag.SERIALIZED_STRING_TYPE_TAG);
                    stringWriter.writeUTF8(v instanceof CharSequence ? (CharSequence) v : v.toString(), out);
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
                value = stringValue.getByteArray();
                return stringValue.getLength();
            default: // FLOAT
                int bits = Float.floatToIntBits((Float) v);
                value[0] = ATypeTag.SERIALIZED_FLOAT_TYPE_TAG;
                for (int i = 0; i < 4; i++) {
                    value[1 + i] = (byte) (bits >>> (24 - 8 * i));
                }
                return 5;
        }
    }

    byte[] value() {
        return value;
    }

    /** The group key as the AsterixDB value the Iceberg parser makes of it: {@code key} for a number. */
    private byte[] writeKey(Object k) {
        if (groupType == Type.TypeID.STRING) {
            byte[] utf8 = UTF8StringUtil.writeStringToBytes(k.toString());
            byte[] b = new byte[1 + utf8.length];
            b[0] = ATypeTag.SERIALIZED_STRING_TYPE_TAG;
            System.arraycopy(utf8, 0, b, 1, utf8.length);
            return b;
        }
        long n = groupType == Type.TypeID.INTEGER ? (Integer) k : (Long) k;
        key[0] = ATypeTag.SERIALIZED_INT64_TYPE_TAG;
        for (int i = 0; i < 8; i++) {
            key[1 + i] = (byte) (n >>> (56 - 8 * i));
        }
        return key;
    }

    private int putLong(byte tag, long bits) {
        value[0] = tag;
        for (int i = 0; i < 8; i++) {
            value[1 + i] = (byte) (bits >>> (56 - 8 * i));
        }
        return 9;
    }

    long tested() {
        return tested;
    }

    long dropped() {
        return dropped;
    }

    /** Logs this reader's counts and adds them to the job's counters. */
    void report(int tasks) {
        LOGGER.info("plaque iceberg row test: {} tasks, {} rows dropped of {} tested on column {}{}", tasks, dropped,
                tested, field, groupField == null ? "" : " by " + groupField);
        if (groupState != null) {
            groupState.countScanRows(tested, dropped);
        } else {
            state.scanRowsTested.add(tested);
            state.scanRowsDropped.add(dropped);
        }
    }
}
