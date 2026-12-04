package org.apache.asterix.optimizer.rules;

import java.util.List;

import org.apache.asterix.algebra.operators.physical.PlaqueMultiFilterPOperator;
import org.apache.asterix.metadata.declared.DatasetDataSource;
import org.apache.asterix.metadata.utils.DatasetUtil;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.typecomputer.impl.TypeComputeUtils;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.om.utils.ConstantExpressionUtil;
import org.apache.asterix.runtime.operators.plaque.PlaqueMultiFilterRuntimeFactory;
import org.apache.asterix.runtime.projection.ColumnDatasetProjectionFiltrationInfo;
import org.apache.asterix.runtime.projection.ExternalDatasetProjectionFiltrationInfo;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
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

        if (op.getOperatorTag() == LogicalOperatorTag.SELECT
                && Boolean.TRUE.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_MULTI))) {
            return handleMultiCheck(op, context.getPhysicalOptimizationConfig().getPlaqueScanFlush());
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

    /**
     * Multi-MIN combined check: if only row-by-row operators lie between it and an Iceberg scan (it is the check
     * point, not a copy above a join), the scan's reader gets the same check at the file level. A term whose column
     * is not a top-level field of that scan has no bound there and counts as not dead.
     */
    private boolean handleMultiCheck(AbstractLogicalOperator check, boolean scanFlush) {
        if (Boolean.TRUE.equals(check.getAnnotations().get("plaque-page-filter-set"))
                || !(check.getPhysicalOperator() instanceof PlaqueMultiFilterPOperator)) {
            return false;
        }
        check.getAnnotations().put("plaque-page-filter-set", true);
        ILogicalOperator below = check.getInputs().get(0).getValue();
        while (below.getOperatorTag() != LogicalOperatorTag.DATASOURCESCAN) {
            if (!isRowWise(below.getOperatorTag())) {
                return false;
            }
            below = below.getInputs().get(0).getValue();
        }
        PlaqueMultiFilterPOperator pop = (PlaqueMultiFilterPOperator) check.getPhysicalOperator();
        List<LogicalVariable> vars = pop.getVars();
        String[] fields = new String[vars.size()];
        ExternalDatasetProjectionFiltrationInfo info = null;
        for (int i = 0; i < fields.length; i++) {
            String[] name = new String[1];
            ExternalDatasetProjectionFiltrationInfo found =
                    findIcebergScanInfo(check.getInputs().get(0).getValue(), vars.get(i), name);
            if (found == null) {
                continue;
            }
            if (info != null && info != found) {
                return false;
            }
            info = found;
            // the reader's option separates terms by ';' and their parts by ','
            fields[i] = name[0].indexOf(',') >= 0 || name[0].indexOf(';') >= 0 ? null : name[0];
        }
        if (info == null) {
            return false;
        }
        info.setPlaqueMulti(PlaqueMultiFilterRuntimeFactory.Term
                .encode(pop.getTerms().toArray(new PlaqueMultiFilterRuntimeFactory.Term[0]), fields));
        info.setPlaqueScanFlush(scanFlush);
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
            return attachCrossExprPageFilter(aggOp, aggOp.getInputs().get(0).getValue(), handle, isMax, probeVar,
                    buildHandle, ((Enum<?>) combineOpObj).name(), ((Enum<?>) filterDirObj).name());
        }

        boolean attached = attachPageFilter(aggOp, aggOp.getInputs().get(0).getValue(), handle, isMax, filteredVar,
                true, context.getPhysicalOptimizationConfig().getPlaqueScanFlush());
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
        ScanField field = assignOp == null ? null : scanFieldOf(assignOp, filteredVar);
        if (field == null) {
            return false;
        }
        IProjectionFiltrationInfo info = field.scan.getProjectionFiltrationInfo();
        if (info instanceof ColumnDatasetProjectionFiltrationInfo) {
            ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueRowTest(handle, isMax, new ARecordType(
                    "plaque_row_test_path", new String[] { field.name }, new IAType[] { BuiltinType.ANY }, false));
            ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueScanFlush(scanFlush);
            return true;
        }
        if (info instanceof ExternalDatasetProjectionFiltrationInfo && field.byName
                && DatasetUtil.isIcebergTable(((DatasetDataSource) field.scan.getDataSource()).getDataset())) {
            ((ExternalDatasetProjectionFiltrationInfo) info).setPlaqueScanRowTest(handle, isMax, field.name);
            ((ExternalDatasetProjectionFiltrationInfo) info).setPlaqueScanFlush(scanFlush);
            return true;
        }
        return false;
    }

    /** A variable that is a top-level field of the record of a dataset scan. */
    private static final class ScanField {
        final DataSourceScanOperator scan;
        final String name;
        /** accessed by name: the field is not declared in the dataset's type */
        final boolean byName;

        ScanField(DataSourceScanOperator scan, String name, boolean byName) {
            this.scan = scan;
            this.name = name;
            this.byName = byName;
        }
    }

    /**
     * The scan and field behind var, if assignOp defines var as a top-level field of the record (not of a meta part)
     * of the dataset scan below it, with only row-by-row operators in between; else null.
     */
    private ScanField scanFieldOf(AssignOperator assignOp, LogicalVariable var) {
        ILogicalExpression expr = assignOp.getExpressions().get(assignOp.getVariables().indexOf(var)).getValue();
        if (!(expr instanceof AbstractFunctionCallExpression)
                || ((AbstractFunctionCallExpression) expr).getArguments().size() != 2) {
            return null;
        }
        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expr;
        boolean byIndex = funcExpr.getFunctionIdentifier().equals(BuiltinFunctions.FIELD_ACCESS_BY_INDEX);
        boolean byName = funcExpr.getFunctionIdentifier().equals(BuiltinFunctions.FIELD_ACCESS_BY_NAME);
        ILogicalExpression recordExpr = funcExpr.getArguments().get(0).getValue();
        if (!(byIndex || byName) || recordExpr.getExpressionTag() != LogicalExpressionTag.VARIABLE) {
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
        if (!(scanOp.getDataSource() instanceof DatasetDataSource)
                || !((VariableReferenceExpression) recordExpr).getVariableReference().equals(
                        ((DatasetDataSource) scanOp.getDataSource()).getDataRecordVariable(scanOp.getVariables()))) {
            return null;
        }
        String fieldName = byName ? ConstantExpressionUtil.getStringArgument(funcExpr, 1) : null;
        if (byIndex) {
            Integer fieldIndex = ConstantExpressionUtil.getIntArgument(funcExpr, 1);
            IAType itemType = ((DatasetDataSource) scanOp.getDataSource()).getItemType();
            if (fieldIndex == null || !(itemType instanceof ARecordType) || fieldIndex < 0
                    || fieldIndex >= ((ARecordType) itemType).getFieldNames().length) {
                return null;
            }
            fieldName = ((ARecordType) itemType).getFieldNames()[fieldIndex];
        }
        return fieldName == null ? null : new ScanField(scanOp, fieldName, byName);
    }

    /**
     * For the page filters of native columnar storage: the scan and field behind var, if var is a declared field of
     * a columnar dataset, not a string, and its scan is reached from root only through operators below which a row
     * may be dropped (see {@link #findDefiningAssign}; with throughLeftOuterJoin, also the outer input of a left
     * outer join); else null.
     */
    private ScanField findColumnScanField(ILogicalOperator root, LogicalVariable var, boolean throughLeftOuterJoin) {
        AssignOperator assignOp = findDefiningAssign(root, var, throughLeftOuterJoin);
        ScanField field = assignOp == null ? null : scanFieldOf(assignOp, var);
        if (field == null || field.byName
                || !(field.scan.getProjectionFiltrationInfo() instanceof ColumnDatasetProjectionFiltrationInfo)) {
            return null;
        }
        return declaredString(((DatasetDataSource) field.scan.getDataSource()).getItemType(), field.name) ? null
                : field;
    }

    /**
     * Whether the dataset type declares the top-level field as a string, nullable or not. A leaf stores only the
     * first 4 characters of a string column's min and max, so no leaf is skipped on a string column.
     */
    static boolean declaredString(IAType itemType, String fieldName) {
        IAType fieldType = ((ARecordType) itemType).getFieldType(fieldName);
        return fieldType != null && TypeComputeUtils.getActualType(fieldType).getTypeTag() == ATypeTag.STRING;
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

    /**
     * GROUP BY MAX/MIN: if the group key and the aggregated value are both top-level fields of the record of one scan,
     * reached from root through row-by-row operators, both inputs of inner joins and the outer input of left outer
     * joins, tells that scan to drop the rows whose value cannot beat the bound of their own group (with
     * {@code rowFilter}), and, for an Iceberg scan, to skip files by key range. A row dropped there removes only its
     * own results above, which carry its key and value; the inner input of a left outer join is excluded because a
     * dropped row there would leave its outer row with a null key, a group of its own.
     */
    private boolean attachGroupScanTests(ILogicalOperator root, String handle, boolean isMax,
            LogicalVariable filteredVar, LogicalVariable groupKeyVar, boolean rowFilter, boolean scanFlush) {
        AssignOperator valueAssign = findAssignForGroupRowTest(root, filteredVar);
        AssignOperator keyAssign = findAssignForGroupRowTest(root, groupKeyVar);
        ScanField value = valueAssign == null ? null : scanFieldOf(valueAssign, filteredVar);
        ScanField key = keyAssign == null ? null : scanFieldOf(keyAssign, groupKeyVar);
        if (value == null || key == null || value.scan != key.scan) {
            return false;
        }
        IProjectionFiltrationInfo info = value.scan.getProjectionFiltrationInfo();
        if (info instanceof ColumnDatasetProjectionFiltrationInfo) {
            if (!rowFilter) {
                return false;
            }
            ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueGroupRowTest(handle, isMax, path(value.name),
                    path(key.name));
            ((ColumnDatasetProjectionFiltrationInfo) info).setPlaqueScanFlush(scanFlush);
            return true;
        }
        if (info instanceof ExternalDatasetProjectionFiltrationInfo && value.byName && key.byName
                && DatasetUtil.isIcebergTable(((DatasetDataSource) value.scan.getDataSource()).getDataset())) {
            ExternalDatasetProjectionFiltrationInfo ext = (ExternalDatasetProjectionFiltrationInfo) info;
            if (rowFilter) {
                ext.setPlaqueScanRowTest(handle, isMax, value.name);
                ext.setPlaqueRowTestGroupField(key.name);
                ext.setPlaqueScanFlush(scanFlush);
            }
            ext.setPlaqueScanFilter(handle, isMax, value.name);
            ext.setPlaqueScanGroupField(key.name);
            ext.setPlaqueScanFlush(scanFlush);
            return true;
        }
        return false;
    }

    private static ARecordType path(String field) {
        return new ARecordType("plaque_row_test_path", new String[] { field }, new IAType[] { BuiltinType.ANY }, false);
    }

    /** As {@link #findAssignForRowTest}, but through the outer input only of a left outer join. */
    private AssignOperator findAssignForGroupRowTest(ILogicalOperator op, LogicalVariable var) {
        LogicalOperatorTag tag = op.getOperatorTag();
        if (tag == LogicalOperatorTag.ASSIGN && ((AssignOperator) op).getVariables().contains(var)) {
            return (AssignOperator) op;
        }
        if (!isRowWise(tag) && tag != LogicalOperatorTag.INNERJOIN && tag != LogicalOperatorTag.LEFTOUTERJOIN) {
            return null;
        }
        List<Mutable<ILogicalOperator>> inputs =
                tag == LogicalOperatorTag.LEFTOUTERJOIN ? op.getInputs().subList(0, 1) : op.getInputs();
        for (Mutable<ILogicalOperator> input : inputs) {
            AssignOperator found = findAssignForGroupRowTest(input.getValue(), var);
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

        return attachPageFilter(joinOp, joinOp.getInputs().get(0).getValue(), handle, isMax, filteredVar, false,
                context.getPhysicalOptimizationConfig().getPlaqueScanFlush());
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

        boolean result = attachCrossExprPageFilter(orderOp, orderOp.getInputs().get(0).getValue(), handle, isMax,
                probeVar, buildHandle, ((Enum<?>) combineOpObj).name(), ((Enum<?>) filterDirObj).name());
        if (result) {
            orderOp.getAnnotations().put("plaque-topk-page-filter-set", true);
        }
        return result;
    }

    /** Whether the dataset type declares the top-level field with a type that excludes null and missing. */
    static boolean neverNullOrMissing(IAType itemType, String fieldName) {
        if (itemType == null || itemType.getTypeTag() != ATypeTag.OBJECT) {
            return false;
        }
        IAType fieldType = ((ARecordType) itemType).getFieldType(fieldName);
        if (fieldType == null) {
            return false;
        }
        ATypeTag tag = fieldType.getTypeTag();
        return tag != ATypeTag.UNION && tag != ATypeTag.ANY && tag != ATypeTag.NULL && tag != ATypeTag.MISSING;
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

        // Both columns must come from one scan, with nothing in between that needs the rows of a skipped leaf
        ILogicalOperator root = gByOp.getInputs().get(0).getValue();
        // Below this GROUP BY come its own sort (not yet merged into it when this rule runs) and, if it has been
        // split, its local step, which groups by the same key. Neither needs more of a skipped leaf than it does.
        while (true) {
            LogicalOperatorTag tag = root.getOperatorTag();
            if (tag == LogicalOperatorTag.GROUP) {
                List<Pair<LogicalVariable, Mutable<ILogicalExpression>>> keys =
                        ((GroupByOperator) root).getGroupByList();
                ILogicalExpression key = keys.size() == 1 ? keys.get(0).getRight().getValue() : null;
                if (key == null || key.getExpressionTag() != LogicalExpressionTag.VARIABLE
                        || !((VariableReferenceExpression) key).getVariableReference().equals(groupKeyVar)) {
                    return false;
                }
            } else if (tag != LogicalOperatorTag.EXCHANGE
                    && !(tag == LogicalOperatorTag.ORDER && ((OrderOperator) root).getTopK() <= 0)) {
                break;
            }
            root = root.getInputs().get(0).getValue();
        }
        // The row test inside the scan (native and Iceberg) and the Iceberg file filter by key range
        boolean scanTests = attachGroupScanTests(root, handle, isMax, filteredVar, groupKeyVar,
                context.getPhysicalOptimizationConfig().getPlaqueRowFilter(),
                context.getPhysicalOptimizationConfig().getPlaqueScanFlush());
        if (scanTests) {
            gByOp.getAnnotations().put("plaque-page-filter-set", true);
        }

        ScanField aggField = findColumnScanField(root, filteredVar, false);
        ScanField groupField = findColumnScanField(root, groupKeyVar, false);
        if (aggField == null || groupField == null || aggField.scan != groupField.scan) {
            return scanTests;
        }
        String aggFieldName = aggField.name;
        String groupFieldName = groupField.name;
        DataSourceScanOperator scanOp = aggField.scan;
        IAType itemType = ((DatasetDataSource) scanOp.getDataSource()).getItemType();
        // Rows whose group key is null or missing are not part of the stored min/max of the group column, so a
        // leaf that looks like one group may also hold rows of the null group. Without a per-leaf null count,
        // only a field declared as never null or missing is safe.
        if (!neverNullOrMissing(itemType, groupFieldName)) {
            System.out.println(
                    "PLAQUE_GROUPBY_PAGE_FILTER: not set, group field " + groupFieldName + " may be null or missing");
            return scanTests;
        }

        ARecordType aggColumnPath = new ARecordType("plaque_groupby_agg_path", new String[] { aggFieldName },
                new IAType[] { BuiltinType.ANY }, false);
        ARecordType groupColumnPath = new ARecordType("plaque_groupby_grp_path", new String[] { groupFieldName },
                new IAType[] { BuiltinType.ANY }, false);

        ColumnDatasetProjectionFiltrationInfo columnInfo =
                (ColumnDatasetProjectionFiltrationInfo) scanOp.getProjectionFiltrationInfo();
        columnInfo.setPlaqueGroupByInfo(handle, isMax, aggColumnPath, groupColumnPath);
        System.out.println("PLAQUE_GROUPBY_PAGE_FILTER: SUCCESS — set on scan for aggField=" + aggFieldName
                + " groupField=" + groupFieldName);

        gByOp.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    private boolean attachCrossExprPageFilter(AbstractLogicalOperator annotatedOp, ILogicalOperator root,
            String thresholdHandle, boolean isMax, LogicalVariable probeVar, String buildHandle, String combineOp,
            String filterDirection) {
        ScanField field = findColumnScanField(root, probeVar, false);
        if (field == null) {
            return false;
        }
        ARecordType columnPath = new ARecordType("plaque_crossexpr_path", new String[] { field.name },
                new IAType[] { BuiltinType.ANY }, false);
        ColumnDatasetProjectionFiltrationInfo columnInfo =
                (ColumnDatasetProjectionFiltrationInfo) field.scan.getProjectionFiltrationInfo();
        columnInfo.setPlaqueInfo(thresholdHandle, isMax, columnPath);
        columnInfo.setPlaqueCrossExprInfo(buildHandle, combineOp, filterDirection);
        System.out.println("PLAQUE_CROSSEXPR_PAGE_FILTER: SUCCESS — set on scan for field=" + field.name);

        annotatedOp.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    private boolean attachPageFilter(AbstractLogicalOperator annotatedOp, ILogicalOperator root, String handle,
            boolean isMax, LogicalVariable filteredVar, boolean throughLeftOuterJoin, boolean scanFlush) {
        if (attachExternalScanFilter(annotatedOp, root, handle, isMax, filteredVar, scanFlush)) {
            return true;
        }
        ScanField field = findColumnScanField(root, filteredVar, throughLeftOuterJoin);
        if (field == null) {
            return false;
        }
        ARecordType columnPath =
                new ARecordType("plaque_path", new String[] { field.name }, new IAType[] { BuiltinType.ANY }, false);
        ((ColumnDatasetProjectionFiltrationInfo) field.scan.getProjectionFiltrationInfo()).setPlaqueInfo(handle, isMax,
                columnPath);
        System.out.println(
                "PLAQUE_PAGE_FILTER: SUCCESS — set page filter on scan for field=" + field.name + " handle=" + handle);

        annotatedOp.getAnnotations().put("plaque-page-filter-set", true);
        return true;
    }

    /**
     * External (Iceberg) scans: if filteredVar is a top-level field of an external scan's record
     * (scanVar.getField("name")), records handle, direction and field name on that scan so its reader
     * can skip files and row groups that cannot beat the threshold.
     */
    private boolean attachExternalScanFilter(AbstractLogicalOperator annotatedOp, ILogicalOperator root, String handle,
            boolean isMax, LogicalVariable filteredVar, boolean scanFlush) {
        String[] fieldName = new String[1];
        ExternalDatasetProjectionFiltrationInfo info = findIcebergScanInfo(root, filteredVar, fieldName);
        if (info == null) {
            return false;
        }
        info.setPlaqueScanFilter(handle, isMax, fieldName[0]);
        // the reader sends early only when it drops rows (a row test, or the per-row WHERE test)
        info.setPlaqueScanFlush(scanFlush);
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
        return findDefiningAssign(op, var, false);
    }

    /** With leftJoinOuterSide, the search also continues into the outer (first) input of a left outer join. */
    private AssignOperator findDefiningAssign(ILogicalOperator op, LogicalVariable var, boolean leftJoinOuterSide) {
        LogicalOperatorTag tag = op.getOperatorTag();
        if (tag == LogicalOperatorTag.ASSIGN && ((AssignOperator) op).getVariables().contains(var)) {
            return (AssignOperator) op;
        }
        if (tag == LogicalOperatorTag.LEFTOUTERJOIN && leftJoinOuterSide) {
            return findDefiningAssign(op.getInputs().get(0).getValue(), var, true);
        }
        if (!isRowWise(tag) && tag != LogicalOperatorTag.INNERJOIN) {
            return null;
        }
        for (Mutable<ILogicalOperator> input : op.getInputs()) {
            AssignOperator found = findDefiningAssign(input.getValue(), var, leftJoinOuterSide);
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
}
