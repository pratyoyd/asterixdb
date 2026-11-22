package org.apache.asterix.optimizer.rules;

import org.apache.asterix.metadata.declared.DatasetDataSource;
import org.apache.asterix.metadata.utils.DatasetUtil;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.utils.ConstantExpressionUtil;
import org.apache.asterix.runtime.projection.ColumnDatasetProjectionFiltrationInfo;
import org.apache.asterix.runtime.projection.ExternalDatasetProjectionFiltrationInfo;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ConstantExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression;
import org.apache.hyracks.algebricks.core.algebra.metadata.IProjectionFiltrationInfo;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AssignOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DataSourceScanOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.GroupByOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.OrderOperator;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;

/**
 * Sets PLAQUE page-level filter metadata on the DataSourceScanOperator's
 * ColumnDatasetProjectionFiltrationInfo. Runs after PushValueAccessAndFilterDownRule
 * which creates the projectionFiltrationInfo.
 *
 * Walks from the PLAQUE-annotated aggregate down to the DataSourceScan, finds the
 * ASSIGN that defines the filtered variable, extracts the field name from the
 * field-access expression, and builds an ARecordType path for the column.
 */
public class PlaquePageFilterRule implements IAlgebraicRewriteRule {

    @Override
    public boolean rewritePre(Mutable<ILogicalOperator> opRef, IOptimizationContext context) {
        return false;
    }

    @Override
    public boolean rewritePost(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {

        AbstractLogicalOperator op = (AbstractLogicalOperator) opRef.getValue();

        if (op.getOperatorTag() == LogicalOperatorTag.AGGREGATE) {
            return handleAggregate(opRef, context);
        }

        if (op.getOperatorTag() == LogicalOperatorTag.INNERJOIN) {
            return handleThetaJoin(opRef, context);
        }

        if (op.getOperatorTag() == LogicalOperatorTag.ORDER) {
            return handleTopKSort(opRef, context);
        }

        if (op.getOperatorTag() == LogicalOperatorTag.GROUP) {
            return handleGroupByPageFilter(opRef, context);
        }

        if (op.getOperatorTag() == LogicalOperatorTag.SELECT) {
            return handleDistinctObserver(op, context.getPhysicalOptimizationConfig().getPlaqueScanFlush());
        }

        return false;
    }

    /**
     * DISTINCT filter: the observer carries the column variable when PlaqueRewriteRule found its
     * scan; if that is an Iceberg scan, its reader gives the seen-set the column's range and, at levels 2 and 3, skips
     * files and row groups whose values are all seen.
     */
    private boolean handleDistinctObserver(AbstractLogicalOperator observer, boolean scanFlush) {
        LogicalVariable keyVar = (LogicalVariable) observer.getAnnotations().get("plaque-distinct-var");
        Integer level = (Integer) observer.getAnnotations().get("plaque-distinct-level");
        if (keyVar == null || Boolean.TRUE.equals(observer.getAnnotations().get("plaque-page-filter-set"))) {
            return false;
        }
        String[] fieldName = new String[1];
        ExternalDatasetProjectionFiltrationInfo info =
                findIcebergScanInfo(observer.getInputs().get(0).getValue(), keyVar, fieldName);
        if (info == null) {
            if (!attachDistinctToColumnScan(observer, keyVar, level, scanFlush)) {
                return false;
            }
            observer.getAnnotations().put("plaque-page-filter-set", true);
            return true;
        }
        info.setPlaqueDistinctFilter((String) observer.getAnnotations().get("plaque-handle"), fieldName[0],
                (String) observer.getAnnotations().get("plaque-distinct-set"), level,
                (Integer) observer.getAnnotations().get("plaque-distinct-notinmax"));
        info.setPlaqueScanFlush(scanFlush);
        observer.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    private boolean handleAggregate(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        AggregateOperator aggOp = (AggregateOperator) opRef.getValue();
        if (!Boolean.TRUE.equals(aggOp.getAnnotations().get("plaque-aggregate"))) {
            return false;
        }
        if (Boolean.TRUE.equals(aggOp.getAnnotations().get("plaque-page-filter-set"))) {
            return false;
        }

        String handle = (String) aggOp.getAnnotations().get("plaque-handle");
        Boolean isMax = (Boolean) aggOp.getAnnotations().get("plaque-isMax");
        LogicalVariable filteredVar = (LogicalVariable) aggOp.getAnnotations().get("plaque-filteredVar");

        if (handle == null || isMax == null || filteredVar == null) {
            return false;
        }

        // Cross-expression: use probe variable for page filter, not the expression variable
        if (Boolean.TRUE.equals(aggOp.getAnnotations().get("plaque-cross-expr"))) {
            LogicalVariable probeVar = (LogicalVariable) aggOp.getAnnotations().get("plaque-crossexpr-probe-var");
            String buildHandle = (String) aggOp.getAnnotations().get("plaque-crossexpr-build-handle");
            Object combineOpObj = aggOp.getAnnotations().get("plaque-crossexpr-combine-op");
            Object filterDirObj = aggOp.getAnnotations().get("plaque-crossexpr-filter-direction");
            if (probeVar == null || buildHandle == null || combineOpObj == null || filterDirObj == null) {
                return false;
            }
            return attachCrossExprPageFilter(aggOp, aggOp.getInputs().get(0), handle, isMax, probeVar, buildHandle,
                    ((Enum<?>) combineOpObj).name(), ((Enum<?>) filterDirObj).name());
        }

        boolean attached = attachPageFilter(aggOp, aggOp.getInputs().get(0), handle, isMax, filteredVar);
        if (context.getPhysicalOptimizationConfig().getPlaqueRowFilter()
                && attachRowTest(aggOp.getInputs().get(0).getValue(), handle, isMax, filteredVar,
                        context.getPhysicalOptimizationConfig().getPlaqueScanFlush())) {
            aggOp.getAnnotations().put("plaque-page-filter-set", true);
            attached = true;
        }
        return attached;
    }

    /**
     * Scalar MAX/MIN: tells the scan that defines filteredVar as a top-level field of its record to drop, row by row,
     * the rows whose value cannot beat the best value so far (native columnar: inside the columnar reader, combined
     * with the query's own pushed-down WHERE; Iceberg: inside the reader). Kept apart from the page / file skip,
     * which has its own conditions.
     */
    private boolean attachRowTest(ILogicalOperator root, String handle, boolean isMax, LogicalVariable filteredVar,
            boolean scanFlush) {
        AssignOperator assignOp = findAssignForRowTest(root, filteredVar);
        if (assignOp == null) {
            return false;
        }
        ILogicalExpression expr =
                assignOp.getExpressions().get(assignOp.getVariables().indexOf(filteredVar)).getValue();
        if (!(expr instanceof AbstractFunctionCallExpression)
                || ((AbstractFunctionCallExpression) expr).getArguments().size() != 2) {
            return false;
        }
        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expr;
        boolean byIndex = funcExpr.getFunctionIdentifier().equals(BuiltinFunctions.FIELD_ACCESS_BY_INDEX);
        boolean byName = funcExpr.getFunctionIdentifier().equals(BuiltinFunctions.FIELD_ACCESS_BY_NAME);
        ILogicalExpression recordExpr = funcExpr.getArguments().get(0).getValue();
        if (!(byIndex || byName) || recordExpr.getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            return false;
        }
        ILogicalOperator current = assignOp.getInputs().get(0).getValue();
        while (current.getOperatorTag() != LogicalOperatorTag.DATASOURCESCAN) {
            if (!isRowWise(current.getOperatorTag())) {
                return false;
            }
            current = current.getInputs().get(0).getValue();
        }
        DataSourceScanOperator scanOp = (DataSourceScanOperator) current;
        IProjectionFiltrationInfo info = scanOp.getProjectionFiltrationInfo();
        // the field must be one of the record's, not of a meta part: the scan's row filter reads the record only
        if (!(scanOp.getDataSource() instanceof DatasetDataSource)
                || !((VariableReferenceExpression) recordExpr).getVariableReference().equals(
                        ((DatasetDataSource) scanOp.getDataSource()).getDataRecordVariable(scanOp.getVariables()))) {
            return false;
        }
        DatasetDataSource ds = (DatasetDataSource) scanOp.getDataSource();
        String fieldName = byName ? ConstantExpressionUtil.getStringArgument(funcExpr, 1) : null;
        if (byIndex) {
            Integer fieldIndex = ConstantExpressionUtil.getIntArgument(funcExpr, 1);
            IAType itemType = ds.getItemType();
            if (fieldIndex == null || !(itemType instanceof ARecordType) || fieldIndex < 0
                    || fieldIndex >= ((ARecordType) itemType).getFieldNames().length) {
                return false;
            }
            fieldName = ((ARecordType) itemType).getFieldNames()[fieldIndex];
        }
        if (fieldName == null) {
            return false;
        }
        if (info instanceof ColumnDatasetProjectionFiltrationInfo) {
            ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueRowTest(handle, isMax, new ARecordType(
                    "plaque_row_test_path", new String[] { fieldName }, new IAType[] { BuiltinType.ANY }, false));
            ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueScanFlush(scanFlush);
            return true;
        }
        if (info instanceof ExternalDatasetProjectionFiltrationInfo && byName
                && DatasetUtil.isIcebergTable(ds.getDataset())) {
            ((ExternalDatasetProjectionFiltrationInfo) info).setPlaqueScanRowTest(handle, isMax, fieldName);
            ((ExternalDatasetProjectionFiltrationInfo) info).setPlaqueScanFlush(scanFlush);
            return true;
        }
        return false;
    }

    /**
     * Finds the ASSIGN defining var for the MAX/MIN row test, descending through row-by-row operators and through
     * both inputs of inner and left outer joins. Dropping a row whose value cannot beat the best value is safe across
     * all of them: a join output row carries the same value, and a row of a left outer join's inner side that is
     * dropped can only leave an outer row without the value, which MAX and MIN ignore. Anything else stops the search.
     */
    private AssignOperator findAssignForRowTest(ILogicalOperator op, LogicalVariable var) {
        LogicalOperatorTag tag = op.getOperatorTag();
        if (tag == LogicalOperatorTag.ASSIGN && ((AssignOperator) op).getVariables().contains(var)) {
            return (AssignOperator) op;
        }
        if (!isRowWise(tag) && tag != LogicalOperatorTag.INNERJOIN && tag != LogicalOperatorTag.LEFTOUTERJOIN) {
            return null;
        }
        for (Mutable<ILogicalOperator> input : op.getInputs()) {
            AssignOperator found = findAssignForRowTest(input.getValue(), var);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private boolean handleThetaJoin(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        AbstractLogicalOperator joinOp = (AbstractLogicalOperator) opRef.getValue();
        if (!Boolean.TRUE.equals(joinOp.getAnnotations().get("plaque-theta-join"))) {
            return false;
        }
        if (Boolean.TRUE.equals(joinOp.getAnnotations().get("plaque-page-filter-set"))) {
            return false;
        }

        String handle = (String) joinOp.getAnnotations().get("plaque-handle");
        Boolean isMax = (Boolean) joinOp.getAnnotations().get("plaque-isMax");
        LogicalVariable filteredVar = (LogicalVariable) joinOp.getAnnotations().get("plaque-filteredVar");

        if (handle == null || isMax == null || filteredVar == null) {
            return false;
        }

        // Walk the outer side (input 0) to find field name and DataSourceScan
        return attachPageFilter(joinOp, joinOp.getInputs().get(0), handle, isMax, filteredVar);
    }

    private boolean handleTopKSort(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        AbstractLogicalOperator orderOp = (AbstractLogicalOperator) opRef.getValue();

        // PushLimitIntoOrderByRule creates a new OrderOperator, losing annotations.
        // Instead, walk down from ORDER to find a join with plaque-crossexpr-done
        // and a plaque-topk- prefixed handle.
        OrderOperator order = (OrderOperator) orderOp;
        if (order.getTopK() <= 0) {
            return false;
        }
        if (Boolean.TRUE.equals(orderOp.getAnnotations().get("plaque-topk-page-filter-set"))) {
            return false;
        }

        // Walk down to find the annotated join
        ILogicalOperator current = orderOp.getInputs().get(0).getValue();
        AbstractLogicalOperator joinOp = null;
        while (current != null) {
            if (current.getOperatorTag() == LogicalOperatorTag.INNERJOIN) {
                AbstractLogicalOperator candidate = (AbstractLogicalOperator) current;
                if (Boolean.TRUE.equals(candidate.getAnnotations().get("plaque-cross-expr"))) {
                    String th = (String) candidate.getAnnotations().get("plaque-crossexpr-threshold-handle");
                    if (th != null && th.startsWith("plaque-topk-")) {
                        joinOp = candidate;
                    }
                }
                break;
            }
            if (current.getInputs().isEmpty())
                break;
            current = current.getInputs().get(0).getValue();
        }
        if (joinOp == null) {
            return false;
        }

        // Read cross-expr metadata from the join annotations
        String handle = (String) joinOp.getAnnotations().get("plaque-crossexpr-threshold-handle");
        String buildHandle = (String) joinOp.getAnnotations().get("plaque-crossexpr-build-handle");
        LogicalVariable probeVar = (LogicalVariable) joinOp.getAnnotations().get("plaque-crossexpr-probe-var");
        Object combineOpObj = joinOp.getAnnotations().get("plaque-crossexpr-combine-op");
        Object filterDirObj = joinOp.getAnnotations().get("plaque-crossexpr-filter-direction");

        if (handle == null || buildHandle == null || probeVar == null || combineOpObj == null || filterDirObj == null) {
            return false;
        }

        boolean isMax = true; // DESC Top-K = MAX direction

        boolean result = attachCrossExprPageFilter(orderOp, orderOp.getInputs().get(0), handle, isMax, probeVar,
                buildHandle, ((Enum<?>) combineOpObj).name(), ((Enum<?>) filterDirObj).name());
        if (result) {
            orderOp.getAnnotations().put("plaque-topk-page-filter-set", true);
        }
        return result;
    }

    private boolean handleGroupByPageFilter(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        GroupByOperator gByOp = (GroupByOperator) opRef.getValue();
        if (!Boolean.TRUE.equals(gByOp.getAnnotations().get("plaque-groupby-aggregate"))) {
            return false;
        }
        if (Boolean.TRUE.equals(gByOp.getAnnotations().get("plaque-page-filter-set"))) {
            return false;
        }

        String handle = (String) gByOp.getAnnotations().get("plaque-handle");
        Boolean isMax = (Boolean) gByOp.getAnnotations().get("plaque-isMax");
        LogicalVariable filteredVar = (LogicalVariable) gByOp.getAnnotations().get("plaque-filteredVar");
        LogicalVariable groupKeyVar = (LogicalVariable) gByOp.getAnnotations().get("plaque-groupKeyVar");

        if (handle == null || isMax == null || filteredVar == null || groupKeyVar == null) {
            return false;
        }

        // Find field names for both the aggregate and group key columns
        String aggFieldName = findFieldName(gByOp.getInputs().get(0), filteredVar);
        String groupFieldName = findFieldName(gByOp.getInputs().get(0), groupKeyVar);
        System.out.println("PLAQUE_GROUPBY_PAGE_FILTER: handle=" + handle + " aggField=" + aggFieldName + " groupField="
                + groupFieldName);
        if (aggFieldName == null || groupFieldName == null) {
            return false;
        }

        DataSourceScanOperator scanOp = findDataSourceScan(gByOp.getInputs().get(0));
        if (scanOp == null) {
            return false;
        }

        IProjectionFiltrationInfo info = scanOp.getProjectionFiltrationInfo();
        if (!(info instanceof ColumnDatasetProjectionFiltrationInfo)) {
            return false;
        }

        ARecordType aggColumnPath = new ARecordType("plaque_groupby_agg_path", new String[] { aggFieldName },
                new IAType[] { BuiltinType.ANY }, false);
        ARecordType groupColumnPath = new ARecordType("plaque_groupby_grp_path", new String[] { groupFieldName },
                new IAType[] { BuiltinType.ANY }, false);

        ColumnDatasetProjectionFiltrationInfo columnInfo = (ColumnDatasetProjectionFiltrationInfo) info;
        columnInfo.setPlaqueGroupByInfo(handle, isMax, aggColumnPath, groupColumnPath);
        System.out.println("PLAQUE_GROUPBY_PAGE_FILTER: SUCCESS — set on scan for aggField=" + aggFieldName
                + " groupField=" + groupFieldName);

        gByOp.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    private boolean attachCrossExprPageFilter(AbstractLogicalOperator annotatedOp, Mutable<ILogicalOperator> walkRef,
            String thresholdHandle, boolean isMax, LogicalVariable probeVar, String buildHandle, String combineOp,
            String filterDirection) throws AlgebricksException {
        // For cross-expr, the probeVar is defined in an ASSIGN above the join (e.g., $$68 from l.getField(5))
        // We need to find the field name for this variable from the Lineitem scan
        String fieldName = findFieldName(walkRef, probeVar);
        System.out.println("PLAQUE_CROSSEXPR_PAGE_FILTER: thresholdHandle=" + thresholdHandle + " buildHandle="
                + buildHandle + " probeVar=" + probeVar + " fieldName=" + fieldName);
        if (fieldName == null) {
            return false;
        }

        // Find the probe-side DataSourceScan (walk through join's input 0)
        DataSourceScanOperator scanOp = findProbeDataSourceScan(walkRef);
        System.out
                .println("PLAQUE_CROSSEXPR_PAGE_FILTER: scanOp=" + (scanOp != null ? scanOp.getDataSource() : "null"));
        if (scanOp == null) {
            return false;
        }

        IProjectionFiltrationInfo info = scanOp.getProjectionFiltrationInfo();
        if (!(info instanceof ColumnDatasetProjectionFiltrationInfo)) {
            return false;
        }

        ARecordType columnPath = new ARecordType("plaque_crossexpr_path", new String[] { fieldName },
                new IAType[] { BuiltinType.ANY }, false);

        ColumnDatasetProjectionFiltrationInfo columnInfo = (ColumnDatasetProjectionFiltrationInfo) info;
        columnInfo.setPlaqueInfo(thresholdHandle, isMax, columnPath);
        columnInfo.setPlaqueCrossExprInfo(buildHandle, combineOp, filterDirection);
        System.out.println("PLAQUE_CROSSEXPR_PAGE_FILTER: SUCCESS — set on scan for field=" + fieldName);

        annotatedOp.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    /**
     * Find the probe-side DataSourceScan by walking through the plan including through joins.
     * For cross-expr, the probe scan is below the join (input 0 of the join).
     */
    private DataSourceScanOperator findProbeDataSourceScan(Mutable<ILogicalOperator> opRef) {
        ILogicalOperator current = opRef.getValue();
        while (current != null) {
            if (current.getOperatorTag() == LogicalOperatorTag.DATASOURCESCAN) {
                return (DataSourceScanOperator) current;
            }
            if (current.getOperatorTag() == LogicalOperatorTag.INNERJOIN
                    || current.getOperatorTag() == LogicalOperatorTag.LEFTOUTERJOIN) {
                // For cross-expr, the probe side is input 0 of the join
                current = current.getInputs().get(0).getValue();
                continue;
            }
            if (current.getInputs().isEmpty()) {
                return null;
            }
            current = current.getInputs().get(0).getValue();
        }
        return null;
    }

    private boolean attachPageFilter(AbstractLogicalOperator annotatedOp, Mutable<ILogicalOperator> walkRef,
            String handle, boolean isMax, LogicalVariable filteredVar) throws AlgebricksException {
        if (attachExternalScanFilter(annotatedOp, walkRef.getValue(), handle, isMax, filteredVar)) {
            return true;
        }
        String fieldName = findFieldName(walkRef, filteredVar);
        System.out.println("PLAQUE_PAGE_FILTER: handle=" + handle + " isMax=" + isMax + " filteredVar=" + filteredVar
                + " fieldName=" + fieldName);
        if (fieldName == null) {
            return false;
        }

        DataSourceScanOperator scanOp = findDataSourceScan(walkRef);
        System.out.println("PLAQUE_PAGE_FILTER: scanOp=" + (scanOp != null ? scanOp.getDataSource() : "null"));
        if (scanOp == null) {
            return false;
        }

        IProjectionFiltrationInfo info = scanOp.getProjectionFiltrationInfo();
        if (!(info instanceof ColumnDatasetProjectionFiltrationInfo)) {
            return false;
        }

        ARecordType columnPath =
                new ARecordType("plaque_path", new String[] { fieldName }, new IAType[] { BuiltinType.ANY }, false);

        ColumnDatasetProjectionFiltrationInfo columnInfo = (ColumnDatasetProjectionFiltrationInfo) info;
        columnInfo.setPlaqueInfo(handle, isMax, columnPath);
        System.out.println(
                "PLAQUE_PAGE_FILTER: SUCCESS — set page filter on scan for field=" + fieldName + " handle=" + handle);

        annotatedOp.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    /**
     * External (Iceberg) scans: if filteredVar is a top-level field of an external scan's record
     * (scanVar.getField("name")), records handle, direction and field name on that scan so its reader
     * can skip files and row groups that cannot beat the threshold.
     */
    private boolean attachExternalScanFilter(AbstractLogicalOperator annotatedOp, ILogicalOperator root, String handle,
            boolean isMax, LogicalVariable filteredVar) {
        String[] fieldName = new String[1];
        ExternalDatasetProjectionFiltrationInfo info = findIcebergScanInfo(root, filteredVar, fieldName);
        if (info == null) {
            return false;
        }
        info.setPlaqueScanFilter(handle, isMax, fieldName[0]);
        annotatedOp.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    /**
     * DISTINCT filter on a native columnar scan: if keyVar is a top-level field of the scan's record, declared as a
     * non-nullable BIGINT or string, tells the scan so. A declared field is accessed by index at this point; an
     * undeclared one, a nullable one or one of another type is left alone, because a leaf records no null count and
     * the reader's row filter must see a single flat type.
     */
    private boolean attachDistinctToColumnScan(AbstractLogicalOperator observer, LogicalVariable keyVar, int level,
            boolean scanFlush) {
        AssignOperator assignOp = findDefiningAssign(observer.getInputs().get(0).getValue(), keyVar);
        if (assignOp == null) {
            return false;
        }
        ILogicalExpression expr = assignOp.getExpressions().get(assignOp.getVariables().indexOf(keyVar)).getValue();
        if (!(expr instanceof AbstractFunctionCallExpression)) {
            return false;
        }
        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expr;
        ILogicalExpression recordExpr =
                funcExpr.getArguments().isEmpty() ? null : funcExpr.getArguments().get(0).getValue();
        Integer fieldIndex = funcExpr.getFunctionIdentifier().equals(BuiltinFunctions.FIELD_ACCESS_BY_INDEX)
                ? ConstantExpressionUtil.getIntArgument(funcExpr, 1) : null;
        if (fieldIndex == null || recordExpr.getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            return false;
        }
        ILogicalOperator current = assignOp.getInputs().get(0).getValue();
        while (current.getOperatorTag() != LogicalOperatorTag.DATASOURCESCAN) {
            if (!isRowWise(current.getOperatorTag())) {
                return false;
            }
            current = current.getInputs().get(0).getValue();
        }
        DataSourceScanOperator scanOp = (DataSourceScanOperator) current;
        IProjectionFiltrationInfo info = scanOp.getProjectionFiltrationInfo();
        if (!scanOp.getVariables().contains(((VariableReferenceExpression) recordExpr).getVariableReference())
                || !(info instanceof ColumnDatasetProjectionFiltrationInfo)
                || !(scanOp.getDataSource() instanceof DatasetDataSource)) {
            return false;
        }
        IAType itemType = ((DatasetDataSource) scanOp.getDataSource()).getItemType();
        if (!(itemType instanceof ARecordType) || fieldIndex < 0
                || fieldIndex >= ((ARecordType) itemType).getFieldNames().length) {
            return false;
        }
        ARecordType recordType = (ARecordType) itemType;
        ATypeTag tag = recordType.getFieldTypes()[fieldIndex].getTypeTag();
        if (tag != ATypeTag.BIGINT && tag != ATypeTag.STRING) {
            return false;
        }
        ARecordType columnPath = new ARecordType("plaque_distinct_path",
                new String[] { recordType.getFieldNames()[fieldIndex] }, new IAType[] { BuiltinType.ANY }, false);
        ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueDistinctColumn(
                (String) observer.getAnnotations().get("plaque-handle"),
                (String) observer.getAnnotations().get("plaque-distinct-set"), level, columnPath,
                tag == ATypeTag.BIGINT);
        ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueScanFlush(scanFlush);
        return true;
    }

    /**
     * The projection info of the Iceberg scan of which filteredVar is a top-level field, with the field's name in
     * fieldNameOut[0]; null if there is none.
     */
    private ExternalDatasetProjectionFiltrationInfo findIcebergScanInfo(ILogicalOperator root,
            LogicalVariable filteredVar, String[] fieldNameOut) {
        AssignOperator assignOp = findDefiningAssign(root, filteredVar);
        if (assignOp == null) {
            return null;
        }
        ILogicalExpression expr =
                assignOp.getExpressions().get(assignOp.getVariables().indexOf(filteredVar)).getValue();
        if (!(expr instanceof AbstractFunctionCallExpression)) {
            return null;
        }
        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expr;
        if (!funcExpr.getFunctionIdentifier().equals(BuiltinFunctions.FIELD_ACCESS_BY_NAME)) {
            return null;
        }
        ILogicalExpression recordExpr = funcExpr.getArguments().get(0).getValue();
        String fieldName = ConstantExpressionUtil.getStringArgument(funcExpr, 1);
        if (recordExpr.getExpressionTag() != LogicalExpressionTag.VARIABLE || fieldName == null) {
            return null;
        }
        ILogicalOperator current = assignOp.getInputs().get(0).getValue();
        while (current.getOperatorTag() != LogicalOperatorTag.DATASOURCESCAN) {
            if (!isRowWise(current.getOperatorTag())) {
                return null;
            }
            current = current.getInputs().get(0).getValue();
        }
        DataSourceScanOperator scanOp = (DataSourceScanOperator) current;
        IProjectionFiltrationInfo info = scanOp.getProjectionFiltrationInfo();
        if (!scanOp.getVariables().contains(((VariableReferenceExpression) recordExpr).getVariableReference())
                || !(info instanceof ExternalDatasetProjectionFiltrationInfo)
                || !(scanOp.getDataSource() instanceof DatasetDataSource)
                || !DatasetUtil.isIcebergTable(((DatasetDataSource) scanOp.getDataSource()).getDataset())) {
            return null;
        }
        fieldNameOut[0] = fieldName;
        return (ExternalDatasetProjectionFiltrationInfo) info;
    }

    /**
     * Finds the ASSIGN defining var, descending only through operators for which removing a row below them is the
     * same as removing it above them. Anything else (ORDER, LIMIT, outer join, group-by, ...) may need rows that the
     * operator learning the threshold does not, so the search stops there.
     */
    private AssignOperator findDefiningAssign(ILogicalOperator op, LogicalVariable var) {
        LogicalOperatorTag tag = op.getOperatorTag();
        if (tag == LogicalOperatorTag.ASSIGN && ((AssignOperator) op).getVariables().contains(var)) {
            return (AssignOperator) op;
        }
        if (!isRowWise(tag) && tag != LogicalOperatorTag.INNERJOIN) {
            return null;
        }
        for (Mutable<ILogicalOperator> input : op.getInputs()) {
            AssignOperator found = findDefiningAssign(input.getValue(), var);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static boolean isRowWise(LogicalOperatorTag tag) {
        return tag == LogicalOperatorTag.ASSIGN || tag == LogicalOperatorTag.SELECT || tag == LogicalOperatorTag.PROJECT
                || tag == LogicalOperatorTag.EXCHANGE;
    }

    /**
     * Walks down the plan to find the ASSIGN that defines filteredVar,
     * extracts the field name from the field-access-by-index expression.
     */
    private String findFieldName(Mutable<ILogicalOperator> opRef, LogicalVariable filteredVar)
            throws AlgebricksException {
        ILogicalOperator current = opRef.getValue();
        while (current != null) {
            System.out.println("PLAQUE_PAGE_FILTER findFieldName: visiting " + current.getOperatorTag());
            if (current.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
                AssignOperator assignOp = (AssignOperator) current;
                int idx = assignOp.getVariables().indexOf(filteredVar);
                System.out.println("PLAQUE_PAGE_FILTER findFieldName: ASSIGN vars=" + assignOp.getVariables()
                        + " looking for " + filteredVar + " idx=" + idx);
                if (idx >= 0) {
                    ILogicalExpression expr = assignOp.getExpressions().get(idx).getValue();
                    System.out.println("PLAQUE_PAGE_FILTER findFieldName: expr=" + expr + " class="
                            + expr.getClass().getSimpleName());
                    return extractFieldName(expr, current);
                }
            }
            if (current.getInputs().isEmpty()) {
                System.out.println("PLAQUE_PAGE_FILTER findFieldName: no more inputs, returning null");
                return null;
            }
            if (current.getOperatorTag() == LogicalOperatorTag.INNERJOIN
                    || current.getOperatorTag() == LogicalOperatorTag.LEFTOUTERJOIN) {
                current = current.getInputs().get(0).getValue();
            } else {
                current = current.getInputs().get(0).getValue();
            }
        }
        return null;
    }

    /**
     * Extracts the field name from a field-access-by-index or field-access-by-name expression.
     * For field-access-by-index: the second argument is the integer index; we resolve the name
     * from the record type of the first argument.
     */
    private String extractFieldName(ILogicalExpression expr, ILogicalOperator assignOp) throws AlgebricksException {
        if (!(expr instanceof AbstractFunctionCallExpression)) {
            System.out.println("PLAQUE_PAGE_FILTER extractFieldName: not a function call, class="
                    + expr.getClass().getSimpleName());
            return null;
        }
        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expr;
        System.out.println("PLAQUE_PAGE_FILTER extractFieldName: funcId=" + funcExpr.getFunctionIdentifier());

        if (funcExpr.getFunctionIdentifier().equals(BuiltinFunctions.FIELD_ACCESS_BY_INDEX)) {
            ILogicalExpression indexExpr = funcExpr.getArguments().get(1).getValue();
            System.out.println("PLAQUE_PAGE_FILTER extractFieldName: indexExpr class="
                    + indexExpr.getClass().getSimpleName() + " val=" + indexExpr);
            if (indexExpr instanceof ConstantExpression) {
                try {
                    org.apache.asterix.om.constants.AsterixConstantValue cv =
                            (org.apache.asterix.om.constants.AsterixConstantValue) ((ConstantExpression) indexExpr)
                                    .getValue();
                    int fieldIndex = ((org.apache.asterix.om.base.AInt32) cv.getObject()).getIntegerValue();
                    System.out.println("PLAQUE_PAGE_FILTER extractFieldName: fieldIndex=" + fieldIndex);
                    // Walk down to find the DataSourceScan to get the record type
                    DataSourceScanOperator scanOp =
                            assignOp.getInputs().isEmpty() ? null : findDataSourceScan(assignOp.getInputs().get(0));
                    System.out.println("PLAQUE_PAGE_FILTER extractFieldName: scanOp from assign=" + (scanOp != null));
                    if (scanOp != null) {
                        org.apache.asterix.metadata.declared.DataSource ds =
                                (org.apache.asterix.metadata.declared.DataSource) scanOp.getDataSource();
                        IAType itemType = ds.getItemType();
                        System.out.println("PLAQUE_PAGE_FILTER extractFieldName: itemType=" + itemType);
                        if (itemType instanceof ARecordType) {
                            ARecordType recordType = (ARecordType) itemType;
                            String[] fieldNames = recordType.getFieldNames();
                            System.out.println("PLAQUE_PAGE_FILTER extractFieldName: fieldNames="
                                    + java.util.Arrays.toString(fieldNames));
                            if (fieldIndex >= 0 && fieldIndex < fieldNames.length) {
                                System.out.println(
                                        "PLAQUE_PAGE_FILTER extractFieldName: RESOLVED=" + fieldNames[fieldIndex]);
                                return fieldNames[fieldIndex];
                            }
                        }
                    }
                } catch (Exception e) {
                    System.out.println("PLAQUE_PAGE_FILTER extractFieldName: EXCEPTION=" + e);
                }
            }
        }

        // Could also handle FIELD_ACCESS_BY_NAME here if needed
        return null;
    }

    private DataSourceScanOperator findDataSourceScan(Mutable<ILogicalOperator> opRef) {
        ILogicalOperator current = opRef.getValue();
        while (current != null) {
            if (current.getOperatorTag() == LogicalOperatorTag.DATASOURCESCAN) {
                return (DataSourceScanOperator) current;
            }
            if (current.getOperatorTag() == LogicalOperatorTag.INNERJOIN
                    || current.getOperatorTag() == LogicalOperatorTag.LEFTOUTERJOIN) {
                current = current.getInputs().get(0).getValue();
                continue;
            }
            if (current.getInputs().isEmpty()) {
                return null;
            }
            current = current.getInputs().get(0).getValue();
        }
        return null;
    }
}
