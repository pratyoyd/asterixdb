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

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

import org.apache.asterix.om.types.ARecordType;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.prettyprint.AlgebricksStringBuilderWriter;

import com.fasterxml.jackson.core.JsonGenerator;

public class ColumnDatasetProjectionFiltrationInfo extends ExternalDatasetProjectionFiltrationInfo {
    private final ARecordType metaProjectedType;
    private final ILogicalExpression rangeFilterExpression;

    // PLAQUE page-level filter metadata (set by PlaquePageFilterRule, nullable)
    private String plaqueHandle;
    private boolean plaqueIsMax;
    private ARecordType plaqueColumnPath;

    // PLAQUE cross-expression page filter metadata (nullable)
    private String plaqueCrossExprBuildHandle;
    private String plaqueCrossExprCombineOp;
    private String plaqueCrossExprFilterDirection;

    // PLAQUE GROUP BY page filter metadata
    private boolean plaqueGroupBy;
    private ARecordType plaqueGroupByColumnPath;

    // PLAQUE DISTINCT filter metadata (nullable)
    private String plaqueDistinctColumnHandle;
    private String plaqueDistinctColumnSet;
    private int plaqueDistinctColumnLevel;
    private ARecordType plaqueDistinctColumnPath;
    private boolean plaqueDistinctColumnIsBigint;

    // PLAQUE MAX/MIN row test inside the scan: the column (nullable); handle and direction are kept by the base class
    private ARecordType plaqueRowTestPath;
    // GROUP BY MAX/MIN row test: the group key column (nullable; null = scalar MAX/MIN)
    private ARecordType plaqueRowTestGroupPath;

    public ColumnDatasetProjectionFiltrationInfo(ARecordType recordRequestedType, ARecordType metaProjectedType,
            Map<String, FunctionCallInformation> sourceInformationMap, Map<ILogicalExpression, ARecordType> filterPaths,
            ILogicalExpression filterExpression, ILogicalExpression rangeFilterExpression) {
        super(recordRequestedType, sourceInformationMap, filterPaths, filterExpression, false);
        this.metaProjectedType = metaProjectedType;
        this.rangeFilterExpression = rangeFilterExpression;
    }

    private ColumnDatasetProjectionFiltrationInfo(ColumnDatasetProjectionFiltrationInfo other) {
        super(other.projectedType, other.functionCallInfoMap, clonePaths(other.filterPaths),
                cloneExpression(other.filterExpression), false);
        metaProjectedType = other.metaProjectedType;
        rangeFilterExpression = cloneExpression(other.rangeFilterExpression);
        plaqueHandle = other.plaqueHandle;
        plaqueIsMax = other.plaqueIsMax;
        plaqueColumnPath = other.plaqueColumnPath;
        plaqueCrossExprBuildHandle = other.plaqueCrossExprBuildHandle;
        plaqueCrossExprCombineOp = other.plaqueCrossExprCombineOp;
        plaqueCrossExprFilterDirection = other.plaqueCrossExprFilterDirection;
        plaqueGroupBy = other.plaqueGroupBy;
        plaqueGroupByColumnPath = other.plaqueGroupByColumnPath;
        plaqueDistinctColumnHandle = other.plaqueDistinctColumnHandle;
        plaqueDistinctColumnSet = other.plaqueDistinctColumnSet;
        plaqueDistinctColumnLevel = other.plaqueDistinctColumnLevel;
        plaqueDistinctColumnPath = other.plaqueDistinctColumnPath;
        plaqueDistinctColumnIsBigint = other.plaqueDistinctColumnIsBigint;
        if (other.plaqueRowTestPath != null) {
            setPlaqueRowTest(other.getPlaqueRowTestHandle(), other.isPlaqueRowTestIsMax(), other.plaqueRowTestPath);
        }
        if (other.plaqueRowTestGroupPath != null) {
            setPlaqueGroupRowTest(other.getPlaqueRowTestHandle(), other.isPlaqueRowTestIsMax(), other.plaqueRowTestPath,
                    other.plaqueRowTestGroupPath);
        }
        setPlaqueScanFlush(other.isPlaqueScanFlush());
    }

    @Override
    public void substituteFilterVariable(LogicalVariable oldVar, LogicalVariable newVar) {
        super.substituteFilterVariable(oldVar, newVar);
        if (rangeFilterExpression != null) {
            rangeFilterExpression.substituteVar(oldVar, newVar);
        }
    }

    @Override
    public ColumnDatasetProjectionFiltrationInfo createCopy() {
        return new ColumnDatasetProjectionFiltrationInfo(this);
    }

    @Override
    public void print(AlgebricksStringBuilderWriter writer) {
        StringBuilder builder = new StringBuilder();
        if (projectedType != ALL_FIELDS_TYPE) {
            writer.append(" project (");
            if (projectedType == EMPTY_TYPE) {
                writer.append(projectedType.getTypeName());
            } else {
                writer.append(getOnelinerSchema(projectedType, builder));
            }
            writer.append(')');
        }

        if (metaProjectedType != null && metaProjectedType != ALL_FIELDS_TYPE) {
            writer.append(" project-meta (");
            writer.append(getOnelinerSchema(metaProjectedType, builder));
            writer.append(')');
        }

        if (filterExpression != null) {
            writer.append(" filter on: ");
            writer.append(filterExpression.toString());
        }

        if (rangeFilterExpression != null) {
            writer.append(" range-filter on: ");
            writer.append(rangeFilterExpression.toString());
        }

        if (plaqueRowTestPath != null) {
            writer.append(" plaque-row-test: ");
            writer.append(plaqueRowTestString());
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

        if (metaProjectedType != null && metaProjectedType != ALL_FIELDS_TYPE) {
            generator.writeStringField("project-meta", getOnelinerSchema(metaProjectedType, builder));
        }

        if (filterExpression != null) {
            generator.writeStringField("filter-on", filterExpression.toString());
        }

        if (rangeFilterExpression != null) {
            generator.writeStringField("range-filter-on", rangeFilterExpression.toString());
        }

        if (plaqueRowTestPath != null) {
            generator.writeStringField("plaque-row-test", plaqueRowTestString());
        }
    }

    public ARecordType getMetaProjectedType() {
        return metaProjectedType;
    }

    public ILogicalExpression getRangeFilterExpression() {
        return rangeFilterExpression;
    }

    public void setPlaqueInfo(String handle, boolean isMax, ARecordType columnPath) {
        this.plaqueHandle = handle;
        this.plaqueIsMax = isMax;
        this.plaqueColumnPath = columnPath;
    }

    public String getPlaqueHandle() {
        return plaqueHandle;
    }

    public boolean isPlaqueIsMax() {
        return plaqueIsMax;
    }

    public ARecordType getPlaqueColumnPath() {
        return plaqueColumnPath;
    }

    public void setPlaqueCrossExprInfo(String buildHandle, String combineOp, String filterDirection) {
        this.plaqueCrossExprBuildHandle = buildHandle;
        this.plaqueCrossExprCombineOp = combineOp;
        this.plaqueCrossExprFilterDirection = filterDirection;
    }

    public void setPlaqueGroupByInfo(String handle, boolean isMax, ARecordType aggColumnPath,
            ARecordType groupColumnPath) {
        this.plaqueHandle = handle;
        this.plaqueIsMax = isMax;
        this.plaqueColumnPath = aggColumnPath;
        this.plaqueGroupBy = true;
        this.plaqueGroupByColumnPath = groupColumnPath;
    }

    /**
     * The scan's column is the key of a SELECT DISTINCT with a PLAQUE DISTINCT filter.
     *
     * @param isBigint the column is declared BIGINT (else string); in both cases not nullable
     */
    public void setPlaqueDistinctColumn(String handle, String set, int level, ARecordType columnPath,
            boolean isBigint) {
        this.plaqueDistinctColumnHandle = handle;
        this.plaqueDistinctColumnSet = set;
        this.plaqueDistinctColumnLevel = level;
        this.plaqueDistinctColumnPath = columnPath;
        this.plaqueDistinctColumnIsBigint = isBigint;
    }

    public String getPlaqueDistinctColumnHandle() {
        return plaqueDistinctColumnHandle;
    }

    public String getPlaqueDistinctColumnSet() {
        return plaqueDistinctColumnSet;
    }

    public int getPlaqueDistinctColumnLevel() {
        return plaqueDistinctColumnLevel;
    }

    public ARecordType getPlaqueDistinctColumnPath() {
        return plaqueDistinctColumnPath;
    }

    public void setPlaqueRowTest(String handle, boolean isMax, ARecordType columnPath) {
        setPlaqueScanRowTest(handle, isMax, columnPath.getFieldNames()[0]);
        plaqueRowTestPath = columnPath;
    }

    /** GROUP BY MAX/MIN: drop a row whose value cannot beat the bound of its own group. */
    public void setPlaqueGroupRowTest(String handle, boolean isMax, ARecordType valuePath, ARecordType groupPath) {
        setPlaqueRowTest(handle, isMax, valuePath);
        setPlaqueRowTestGroupField(groupPath.getFieldNames()[0]);
        plaqueRowTestGroupPath = groupPath;
    }

    public ARecordType getPlaqueRowTestPath() {
        return plaqueRowTestPath;
    }

    public ARecordType getPlaqueRowTestGroupPath() {
        return plaqueRowTestGroupPath;
    }

    private String plaqueRowTestString() {
        String by = plaqueRowTestGroupPath == null ? "" : " BY " + getPlaqueRowTestGroupField();
        return (plaqueRowTestGroupPath == null ? "" : "GROUP ") + (isPlaqueRowTestIsMax() ? "MAX(" : "MIN(")
                + getPlaqueRowTestField() + by + "), " + getPlaqueRowTestHandle();
    }

    public boolean isPlaqueDistinctColumnBigint() {
        return plaqueDistinctColumnIsBigint;
    }

    public boolean isPlaqueGroupBy() {
        return plaqueGroupBy;
    }

    public ARecordType getPlaqueGroupByColumnPath() {
        return plaqueGroupByColumnPath;
    }

    public String getPlaqueCrossExprBuildHandle() {
        return plaqueCrossExprBuildHandle;
    }

    public String getPlaqueCrossExprCombineOp() {
        return plaqueCrossExprCombineOp;
    }

    public String getPlaqueCrossExprFilterDirection() {
        return plaqueCrossExprFilterDirection;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ColumnDatasetProjectionFiltrationInfo otherInfo = (ColumnDatasetProjectionFiltrationInfo) o;
        return projectedType.deepEqual(otherInfo.projectedType)
                && Objects.equals(metaProjectedType, otherInfo.metaProjectedType)
                && filterExpressionEquals(filterExpression, otherInfo.filterExpression)
                && filterExpressionEquals(rangeFilterExpression, otherInfo.rangeFilterExpression);
    }

}
