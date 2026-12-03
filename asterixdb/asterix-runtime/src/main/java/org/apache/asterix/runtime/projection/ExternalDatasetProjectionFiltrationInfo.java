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
package org.apache.asterix.runtime.projection;

import static org.apache.asterix.om.utils.ProjectionFiltrationTypeUtil.ALL_FIELDS_TYPE;
import static org.apache.asterix.om.utils.ProjectionFiltrationTypeUtil.EMPTY_TYPE;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.visitor.SimpleStringBuilderForIATypeVisitor;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.metadata.IProjectionFiltrationInfo;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.EquivalentVariableExpressionComparatorVisitor;
import org.apache.hyracks.algebricks.core.algebra.prettyprint.AlgebricksStringBuilderWriter;

import com.fasterxml.jackson.core.JsonGenerator;

public class ExternalDatasetProjectionFiltrationInfo implements IProjectionFiltrationInfo {
    protected final ARecordType projectedType;
    protected final ILogicalExpression filterExpression;
    protected final Map<String, FunctionCallInformation> functionCallInfoMap;
    protected final boolean embedFilterValues;
    protected final Map<ILogicalExpression, ARecordType> filterPaths;

    // PLAQUE runtime scan filter for external (Iceberg) scans (set by PlaquePageFilterRule, nullable)
    private String plaqueScanHandle;
    private boolean plaqueScanIsMax;
    private String plaqueScanField;
    // PLAQUE DISTINCT filter for external (Iceberg) scans: handle, column, seen-set kind and level (nullable)
    private String plaqueDistinctHandle;
    private String plaqueDistinctField;
    private String plaqueDistinctSet;
    private int plaqueDistinctLevel;
    private int plaqueDistinctNotInMax;
    // PLAQUE MAX/MIN row test inside the Iceberg reader: handle, direction, top-level field (nullable)
    private String plaqueRowTestHandle;
    private boolean plaqueRowTestIsMax;
    private String plaqueRowTestField;
    // GROUP BY MAX/MIN: the group key field of the row test and of the scan filter (nullable; null = scalar MAX/MIN)
    private String plaqueRowTestGroupField;
    private String plaqueScanGroupField;
    // the scan hands on what its row filter kept before each skip decision (compiler.plaque.scanflush)
    private boolean plaqueScanFlush;
    // multi-MIN combined check: its terms, serialized (see PlaqueIcebergMultiScanFilter; nullable)
    private String plaqueMulti;

    public ExternalDatasetProjectionFiltrationInfo(ARecordType projectedType,
            Map<String, FunctionCallInformation> sourceInformationMap, Map<ILogicalExpression, ARecordType> filterPaths,
            ILogicalExpression filterExpression, boolean embedFilterValues) {
        this.projectedType = projectedType;
        this.functionCallInfoMap = sourceInformationMap;
        this.filterExpression = filterExpression;
        this.filterPaths = filterPaths;
        this.embedFilterValues = embedFilterValues;
    }

    private ExternalDatasetProjectionFiltrationInfo(ExternalDatasetProjectionFiltrationInfo other) {
        if (other.projectedType == ALL_FIELDS_TYPE) {
            projectedType = ALL_FIELDS_TYPE;
        } else if (other.projectedType == EMPTY_TYPE) {
            projectedType = EMPTY_TYPE;
        } else {
            projectedType = other.projectedType.deepCopy(other.projectedType);
        }
        functionCallInfoMap = new HashMap<>(other.functionCallInfoMap);
        filterExpression = cloneExpression(other.filterExpression);
        filterPaths = clonePaths(other.filterPaths);
        embedFilterValues = other.embedFilterValues;
        copyPlaqueScanFilter(other);
    }

    public void setPlaqueScanFilter(String handle, boolean isMax, String field) {
        plaqueScanHandle = handle;
        plaqueScanIsMax = isMax;
        plaqueScanField = field;
    }

    public void setPlaqueDistinctFilter(String handle, String field, String set, int level, int notInMax) {
        plaqueDistinctHandle = handle;
        plaqueDistinctField = field;
        plaqueDistinctSet = set;
        plaqueDistinctLevel = level;
        plaqueDistinctNotInMax = notInMax;
    }

    public void setPlaqueScanRowTest(String handle, boolean isMax, String field) {
        plaqueRowTestHandle = handle;
        plaqueRowTestIsMax = isMax;
        plaqueRowTestField = field;
    }

    public void setPlaqueRowTestGroupField(String groupField) {
        plaqueRowTestGroupField = groupField;
    }

    public String getPlaqueRowTestGroupField() {
        return plaqueRowTestGroupField;
    }

    public void setPlaqueScanGroupField(String groupField) {
        plaqueScanGroupField = groupField;
    }

    public String getPlaqueScanGroupField() {
        return plaqueScanGroupField;
    }

    public void setPlaqueScanFlush(boolean scanFlush) {
        plaqueScanFlush = scanFlush;
    }

    public boolean isPlaqueScanFlush() {
        return plaqueScanFlush;
    }

    public String getPlaqueRowTestHandle() {
        return plaqueRowTestHandle;
    }

    public boolean isPlaqueRowTestIsMax() {
        return plaqueRowTestIsMax;
    }

    public String getPlaqueRowTestField() {
        return plaqueRowTestField;
    }

    public String getPlaqueDistinctHandle() {
        return plaqueDistinctHandle;
    }

    public String getPlaqueDistinctField() {
        return plaqueDistinctField;
    }

    public String getPlaqueDistinctSet() {
        return plaqueDistinctSet;
    }

    public int getPlaqueDistinctLevel() {
        return plaqueDistinctLevel;
    }

    public int getPlaqueDistinctNotInMax() {
        return plaqueDistinctNotInMax;
    }

    protected void copyPlaqueScanFilter(ExternalDatasetProjectionFiltrationInfo other) {
        setPlaqueScanFilter(other.plaqueScanHandle, other.plaqueScanIsMax, other.plaqueScanField);
        setPlaqueDistinctFilter(other.plaqueDistinctHandle, other.plaqueDistinctField, other.plaqueDistinctSet,
                other.plaqueDistinctLevel, other.plaqueDistinctNotInMax);
        setPlaqueScanRowTest(other.plaqueRowTestHandle, other.plaqueRowTestIsMax, other.plaqueRowTestField);
        plaqueRowTestGroupField = other.plaqueRowTestGroupField;
        plaqueScanGroupField = other.plaqueScanGroupField;
        plaqueScanFlush = other.plaqueScanFlush;
        plaqueMulti = other.plaqueMulti;
    }

    public void setPlaqueMulti(String terms) {
        plaqueMulti = terms;
    }

    public String getPlaqueMulti() {
        return plaqueMulti;
    }

    public String getPlaqueScanHandle() {
        return plaqueScanHandle;
    }

    public boolean isPlaqueScanIsMax() {
        return plaqueScanIsMax;
    }

    public String getPlaqueScanField() {
        return plaqueScanField;
    }

    @Override
    public void substituteFilterVariable(LogicalVariable oldVar, LogicalVariable newVar) {
        if (filterExpression != null) {
            filterExpression.substituteVar(oldVar, newVar);
        }

        Map<ILogicalExpression, ARecordType> newPaths = new HashMap<>(filterPaths);
        // We need to re-add to recompute the hashCode of each expression
        filterPaths.clear();
        for (Map.Entry<ILogicalExpression, ARecordType> path : newPaths.entrySet()) {
            ILogicalExpression expr = path.getKey();
            ARecordType type = path.getValue();
            expr.substituteVar(oldVar, newVar);
            filterPaths.put(expr, type);
        }
    }

    @Override
    public ExternalDatasetProjectionFiltrationInfo createCopy() {
        return new ExternalDatasetProjectionFiltrationInfo(this);
    }

    public ARecordType getProjectedType() {
        return projectedType;
    }

    public Map<String, FunctionCallInformation> getFunctionCallInfoMap() {
        return functionCallInfoMap;
    }

    public ILogicalExpression getFilterExpression() {
        return filterExpression;
    }

    public Map<ILogicalExpression, ARecordType> getFilterPaths() {
        return filterPaths;
    }

    public boolean isEmbedFilterValues() {
        return embedFilterValues;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ExternalDatasetProjectionFiltrationInfo otherInfo = (ExternalDatasetProjectionFiltrationInfo) o;
        return projectedType.deepEqual(otherInfo.projectedType)
                && filterExpressionEquals(filterExpression, otherInfo.filterExpression)
                && Objects.equals(plaqueScanHandle, otherInfo.plaqueScanHandle)
                && plaqueScanIsMax == otherInfo.plaqueScanIsMax
                && Objects.equals(plaqueScanField, otherInfo.plaqueScanField)
                && Objects.equals(plaqueDistinctHandle, otherInfo.plaqueDistinctHandle)
                && Objects.equals(plaqueDistinctField, otherInfo.plaqueDistinctField)
                && Objects.equals(plaqueDistinctSet, otherInfo.plaqueDistinctSet)
                && plaqueDistinctLevel == otherInfo.plaqueDistinctLevel
                && plaqueDistinctNotInMax == otherInfo.plaqueDistinctNotInMax
                && Objects.equals(plaqueRowTestHandle, otherInfo.plaqueRowTestHandle)
                && plaqueRowTestIsMax == otherInfo.plaqueRowTestIsMax
                && Objects.equals(plaqueRowTestField, otherInfo.plaqueRowTestField)
                && plaqueScanFlush == otherInfo.plaqueScanFlush && Objects.equals(plaqueMulti, otherInfo.plaqueMulti);
    }

    @Override
    public void print(AlgebricksStringBuilderWriter writer) {
        if (projectedType != ALL_FIELDS_TYPE) {
            writer.append(" project (");
            if (projectedType == EMPTY_TYPE) {
                writer.append(projectedType.getTypeName());
            } else {
                writer.append(getOnelinerSchema(projectedType, new StringBuilder()));
            }
            writer.append(')');
        }

        if (filterExpression != null) {
            writer.append(" prefix-filter on: ");
            writer.append(filterExpression.toString());
        }

        if (embedFilterValues) {
            writer.append(" embed-filter-value: ");
            writer.append(String.valueOf(true));
        }

        if (plaqueScanHandle != null) {
            writer.append(" plaque-scan-filter: ");
            writer.append(plaqueScanFilterString());
        }
        if (plaqueDistinctHandle != null) {
            writer.append(" plaque-distinct-filter: ");
            writer.append(plaqueDistinctFilterString());
        }
        if (plaqueRowTestHandle != null) {
            writer.append(" plaque-row-test: ");
            writer.append(plaqueRowTestString());
        }
        if (plaqueMulti != null) {
            writer.append(" plaque-multi: ");
            writer.append(plaqueMulti);
        }
    }

    @Override
    public void print(JsonGenerator generator) throws IOException {
        StringBuilder builder = new StringBuilder();
        if (projectedType != ALL_FIELDS_TYPE) {
            if (projectedType == EMPTY_TYPE) {
                generator.writeStringField("project", projectedType.getTypeName());
            } else {
                generator.writeStringField("project", getOnelinerSchema(projectedType, builder));
            }
        }

        if (filterExpression != null) {
            generator.writeStringField("prefix-filter-on", filterExpression.toString());
        }

        if (embedFilterValues) {
            generator.writeBooleanField("embed-filter-value", true);
        }

        if (plaqueScanHandle != null) {
            generator.writeStringField("plaque-scan-filter", plaqueScanFilterString());
        }
        if (plaqueDistinctHandle != null) {
            generator.writeStringField("plaque-distinct-filter", plaqueDistinctFilterString());
        }
        if (plaqueRowTestHandle != null) {
            generator.writeStringField("plaque-row-test", plaqueRowTestString());
        }
        if (plaqueMulti != null) {
            generator.writeStringField("plaque-multi", plaqueMulti);
        }
    }

    private String plaqueDistinctFilterString() {
        return "DISTINCT(" + plaqueDistinctField + "), " + plaqueDistinctSet + ", level " + plaqueDistinctLevel
                + ", not-in max " + plaqueDistinctNotInMax + ", " + plaqueDistinctHandle;
    }

    private String plaqueRowTestString() {
        return (plaqueRowTestGroupField == null ? "" : "GROUP ") + (plaqueRowTestIsMax ? "MAX(" : "MIN(")
                + plaqueRowTestField + (plaqueRowTestGroupField == null ? "" : " BY " + plaqueRowTestGroupField) + "), "
                + plaqueRowTestHandle;
    }

    private String plaqueScanFilterString() {
        return (plaqueScanGroupField == null ? "" : "GROUP ") + (plaqueScanIsMax ? "MAX(" : "MIN(") + plaqueScanField
                + (plaqueScanGroupField == null ? "" : " BY " + plaqueScanGroupField) + "), " + plaqueScanHandle;
    }

    protected static ILogicalExpression cloneExpression(ILogicalExpression expression) {
        if (expression == null) {
            return null;
        }

        return expression.cloneExpression();
    }

    protected static Map<ILogicalExpression, ARecordType> clonePaths(Map<ILogicalExpression, ARecordType> filterPaths) {
        Map<ILogicalExpression, ARecordType> newFilterPaths = new HashMap<>(filterPaths.size());
        for (Map.Entry<ILogicalExpression, ARecordType> path : filterPaths.entrySet()) {
            newFilterPaths.put(path.getKey().cloneExpression(), path.getValue());
        }
        return newFilterPaths;
    }

    protected static String getOnelinerSchema(ARecordType type, StringBuilder builder) {
        //Return oneliner JSON like representation for the requested fields
        SimpleStringBuilderForIATypeVisitor visitor = new SimpleStringBuilderForIATypeVisitor();
        type.accept(visitor, builder);
        String onelinerSchema = builder.toString();
        builder.setLength(0);
        return onelinerSchema;
    }

    protected static boolean filterExpressionEquals(ILogicalExpression expr1, ILogicalExpression expr2) {
        if (expr1 == expr2) {
            return true;
        } else if (expr1 == null || expr2 == null) {
            return false;
        }

        try {
            return expr1.accept(EquivalentVariableExpressionComparatorVisitor.INSTANCE, expr2) == Boolean.TRUE;
        } catch (AlgebricksException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Serialize expected record type
     *
     * @param expectedRecordType expected record type
     * @param output             data output
     */
    public static void writeTypeField(ARecordType expectedRecordType, DataOutput output) throws IOException {
        byte[] recordTypeBytes = SerializationUtils.serialize(expectedRecordType);
        output.writeInt(recordTypeBytes.length);
        output.write(recordTypeBytes);
    }

    /**
     * Deserialize expected record type
     *
     * @param input data input
     * @return deserialized expected record type
     */
    public static ARecordType createTypeField(DataInput input) throws IOException {
        int length = input.readInt();
        byte[] recordTypeBytes = new byte[length];
        input.readFully(recordTypeBytes, 0, length);
        return SerializationUtils.deserialize(recordTypeBytes);
    }

    /**
     * Serialize function call information map
     *
     * @param functionCallInfoMap function information map
     * @param output              data output
     */
    public static void writeFunctionCallInformationMapField(Map<String, FunctionCallInformation> functionCallInfoMap,
            DataOutput output) throws IOException {
        output.writeInt(functionCallInfoMap.size());
        for (Map.Entry<String, FunctionCallInformation> info : functionCallInfoMap.entrySet()) {
            output.writeUTF(info.getKey());
            info.getValue().writeFields(output);
        }
    }

    /**
     * Deserialize function call information map
     *
     * @param input data input
     * @return deserialized function call information map
     */
    public static Map<String, FunctionCallInformation> createFunctionCallInformationMap(DataInput input)
            throws IOException {
        int size = input.readInt();
        Map<String, FunctionCallInformation> functionCallInfoMap = new HashMap<>();
        for (int i = 0; i < size; i++) {
            String key = input.readUTF();
            FunctionCallInformation functionCallInfo = FunctionCallInformation.create(input);
            functionCallInfoMap.put(key, functionCallInfo);
        }
        return functionCallInfoMap;
    }
}
