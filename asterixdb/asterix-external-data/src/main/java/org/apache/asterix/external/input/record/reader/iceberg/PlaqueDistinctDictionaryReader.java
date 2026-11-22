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

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;

import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.hyracks.util.string.UTF8StringUtil;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.parquet.ParquetValueReader;
import org.apache.iceberg.parquet.ParquetValueReaders;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

/**
 * PLAQUE DISTINCT filter, level 4: inside a row group that has to be read, a row whose DISTINCT value is already in
 * the answer is dropped by its dictionary entry, before the value is decoded and before the row leaves the reader.
 * <p>
 * Parquet hands out the same {@link Binary} object for every row that points at the same dictionary entry, so the
 * seen-set is asked once per entry (and again now and then while the answer is still "not seen"), not once per row.
 * The other columns of a dropped row are still read: Iceberg's column readers are streams and cannot skip a value.
 * <p>
 * Only a top-level string column. A row group whose values are not dictionary entries is read as usual.
 */
final class PlaqueDistinctDictionaryReader extends ParquetValueReaders.PrimitiveReader<Record> {

    /** Returned for a dropped row; the caller filters it out. */
    static final Record DROPPED = GenericRecord.create(Types.StructType.of());
    /** More distinct objects than this in one row group: they are not dictionary entries. */
    static final int MAX_ENTRIES = 4096;
    /** Rows between two questions to the seen-set about an entry that was not seen. */
    static final int RECHECK_ROWS = 1024;

    /** Reads every other column; the DISTINCT column is missing from its file schema, so it leaves it null. */
    private final ParquetValueReader<Record> rest;
    private final PlaqueDistinctState state;
    private final int maxDefinitionLevel;
    private final int pos;
    private final long[] dropped;
    private final IdentityHashMap<Binary, Entry> entries = new IdentityHashMap<>();
    private boolean off;
    private long rows;
    private Record scratch;

    private PlaqueDistinctDictionaryReader(ColumnDescriptor desc, ParquetValueReader<Record> rest,
            PlaqueDistinctState state, int pos, long[] dropped) {
        super(desc);
        this.rest = rest;
        this.state = state;
        this.maxDefinitionLevel = desc.getMaxDefinitionLevel();
        this.pos = pos;
        this.dropped = dropped;
    }

    /**
     * @param dropped its first element is incremented for every dropped row
     * @return the reader, or {@code null} if this column of this file cannot be read this way
     */
    static ParquetValueReader<Record> create(Schema projected, MessageType fileSchema, Types.NestedField field,
            PlaqueDistinctState state, long[] dropped) {
        Types.NestedField f = projected.asStruct().field(field.fieldId());
        if (f == null || f.type().typeId() != Type.TypeID.STRING) {
            return null;
        }
        List<org.apache.parquet.schema.Type> others = new ArrayList<>();
        org.apache.parquet.schema.Type column = null;
        for (org.apache.parquet.schema.Type t : fileSchema.getFields()) {
            if (t.getId() != null && t.getId().intValue() == field.fieldId()) {
                column = t;
            } else {
                others.add(t);
            }
        }
        if (column == null || !column.isPrimitive()
                || column.asPrimitiveType().getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.BINARY) {
            return null;
        }
        // Iceberg reads a column that is missing from the file schema as null, which it only allows for an optional one
        List<Types.NestedField> fields = new ArrayList<>(projected.columns());
        int pos = fields.indexOf(f);
        fields.set(pos, Types.NestedField.optional(f.fieldId(), f.name(), f.type(), f.doc()));
        ParquetValueReader<Record> rest =
                GenericParquetReaders.buildReader(new Schema(fields), new MessageType(fileSchema.getName(), others));
        return new PlaqueDistinctDictionaryReader(fileSchema.getColumnDescription(new String[] { column.getName() }),
                rest, state, pos, dropped);
    }

    @Override
    public void setPageSource(PageReadStore pages) {
        super.setPageSource(pages);
        rest.setPageSource(pages);
        // a new row group has its own dictionary
        entries.clear();
        off = false;
    }

    @Override
    public Record read(Record reuse) {
        String v = null;
        if (column.currentDefinitionLevel() < maxDefinitionLevel) {
            // nulls are never recorded, so never dropped
            column.nextNull();
        } else {
            Entry e = entry(column.nextBinary());
            if (e.seen) {
                scratch = rest.read(scratch);
                dropped[0]++;
                return DROPPED;
            }
            v = e.value;
        }
        Record r = rest.read(null);
        r.set(pos, v);
        return r;
    }

    /** The value of b and whether it is already in the answer, asking the seen-set as rarely as it can. */
    private Entry entry(Binary b) {
        if (off) {
            return new Entry(b.toStringUsingUTF8(), false);
        }
        rows++;
        Entry e = entries.get(b);
        if (e == null) {
            if (b.isBackingBytesReused() || entries.size() >= MAX_ENTRIES) {
                off = true;
                entries.clear();
                return new Entry(b.toStringUsingUTF8(), false);
            }
            e = new Entry(b.toStringUsingUTF8(), true);
            entries.put(b, e);
        } else if (e.seen || rows - e.checkedAt < RECHECK_ROWS) {
            return e;
        }
        e.seen = state.contains(e.key, 0, e.key.length);
        e.checkedAt = rows;
        return e;
    }

    private static final class Entry {
        private final String value;
        private final byte[] key;
        private boolean seen;
        private long checkedAt;

        /** @param withKey false for a value that will never be looked up in the seen-set */
        Entry(String value, boolean withKey) {
            this.value = value;
            if (!withKey) {
                key = null;
                return;
            }
            byte[] utf8 = UTF8StringUtil.writeStringToBytes(value);
            key = new byte[utf8.length + 1];
            key[0] = ATypeTag.SERIALIZED_STRING_TYPE_TAG;
            System.arraycopy(utf8, 0, key, 1, utf8.length);
        }
    }
}
