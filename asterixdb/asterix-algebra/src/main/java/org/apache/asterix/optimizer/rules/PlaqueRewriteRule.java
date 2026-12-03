package org.apache.asterix.optimizer.rules;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.asterix.algebra.operators.physical.PlaqueAggregatePOperator;
import org.apache.asterix.algebra.operators.physical.PlaqueDistinctPOperator;
import org.apache.asterix.algebra.operators.physical.PlaqueFilterPOperator;
import org.apache.asterix.algebra.operators.physical.PlaqueGroupByAggregatePOperator;
import org.apache.asterix.algebra.operators.physical.PlaqueGroupFilterPOperator;
import org.apache.asterix.algebra.operators.physical.PlaqueThetaJoinPOperator;
import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.runtime.operators.plaque.PlaqueCrossExprExchangeFilterFactory;
import org.apache.asterix.runtime.operators.plaque.PlaqueJoinHelperFactory;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalPlan;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalExpressionTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.base.OperatorAnnotations;
import org.apache.hyracks.algebricks.core.algebra.expressions.AbstractFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.AggregateFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ConstantExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.ScalarFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.AlgebricksBuiltinFunctions;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractBinaryJoinOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractBinaryJoinOperator.JoinKind;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AssignOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.DistinctOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.GroupByOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.OrderOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SelectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.VariableUtilities;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AbstractJoinPOperator.JoinPartitioningType;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;
import org.apache.hyracks.algebricks.core.rewriter.base.PhysicalOptimizationConfig;

public class PlaqueRewriteRule implements IAlgebraicRewriteRule {

    static final String PLAQUE_FILTER = "plaque-filter";
    private static final String PLAQUE_AGGREGATE = "plaque-aggregate";
    static final String PLAQUE_HANDLE = "plaque-handle";
    private static final String PLAQUE_CROSS_EXPR = "plaque-cross-expr";
    static final String PLAQUE_DISTINCT = "plaque-distinct";

    @Override
    public boolean rewritePre(Mutable<ILogicalOperator> opRef, IOptimizationContext context) {
        return false;
    }

    @Override
    public boolean rewritePost(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {

        PhysicalOptimizationConfig physConf = context.getPhysicalOptimizationConfig();
        if (!physConf.getPlaqueEnabled()) {
            // step j of the helper structure (a Bloom filter of the join's build keys) is the comparison point
            // "PLAQUE off plus the known technique": it is attached to the same query shapes without any filter
            return "j".equals(physConf.getPlaqueHelper())
                    && rewriteHelperOnly((AbstractLogicalOperator) opRef.getValue(), context, physConf);
        }

        AbstractLogicalOperator op = (AbstractLogicalOperator) opRef.getValue();

        // Every filter keeps one state for the whole query. An operator inside a nested plan (the aggregate of a
        // GROUP BY, a correlated subquery) runs once per group or per outer row, and each run would need its own.
        if (inNestedPlan(op)) {
            return false;
        }

        // Path 2: Theta join predicate learning
        if (op.getOperatorTag() == LogicalOperatorTag.INNERJOIN) {
            return rewriteThetaJoin(opRef, context, physConf);
        }

        // Path 3: Top-K cross-table expression (LIMIT above ORDER)
        if (op.getOperatorTag() == LogicalOperatorTag.LIMIT) {
            System.out.println("PLAQUE_TOPK: visiting LIMIT operator");
            return rewriteTopKCrossTableExpression(opRef, context, physConf);
        }
        if (op.getOperatorTag() == LogicalOperatorTag.ORDER) {
            System.out.println("PLAQUE_TOPK: visiting ORDER operator");
            return rewriteTopKCrossTableExpression(opRef, context, physConf);
        }

        // Path 4: GROUP BY with MIN/MAX aggregate
        if (op.getOperatorTag() == LogicalOperatorTag.GROUP) {
            return handleGroupBy(opRef, context, physConf);
        }

        // Path 5: DISTINCT (saturation filter)
        if (op.getOperatorTag() == LogicalOperatorTag.DISTINCT) {
            return handleDistinct((DistinctOperator) op, context, physConf);
        }

        if (op.getOperatorTag() != LogicalOperatorTag.AGGREGATE) {
            return false;
        }

        AggregateOperator aggOp = (AggregateOperator) op;

        if (Boolean.TRUE.equals(aggOp.getAnnotations().get(PLAQUE_AGGREGATE))) {
            return false;
        }

        if (!allSameAggregate(aggOp.getExpressions())) {
            return false;
        }

        ILogicalExpression expr = aggOp.getExpressions().get(0).getValue();
        if (!(expr instanceof AggregateFunctionCallExpression)) {
            return false;
        }
        AggregateFunctionCallExpression aggExpr = (AggregateFunctionCallExpression) expr;
        FunctionIdentifier fid = aggExpr.getFunctionIdentifier();
        boolean isMax;
        if (fid.equals(BuiltinFunctions.LOCAL_SQL_MAX)) {
            isMax = true;
        } else if (fid.equals(BuiltinFunctions.LOCAL_SQL_MIN)) {
            isMax = false;
        } else {
            return false;
        }

        if (aggExpr.getArguments().size() != 1) {
            return false;
        }

        ILogicalExpression arg = aggExpr.getArguments().get(0).getValue();
        if (!(arg instanceof VariableReferenceExpression)) {
            return false;
        }
        LogicalVariable filteredVar = ((VariableReferenceExpression) arg).getVariableReference();

        // Try cross-table expression path first (e.g., MAX(a - b) across a join)
        if (rewriteCrossTableExpression(aggOp, filteredVar, isMax, physConf, context)) {
            return true;
        }

        boolean pushThroughJoin = physConf.getPlaquePushThroughJoin();

        // Find insertion points — deep (below join) and optionally shallow (at join's probe input)
        Mutable<ILogicalOperator>[] insertionPoints =
                findInsertionPoints(aggOp.getInputs().get(0), filteredVar, pushThroughJoin);

        Mutable<ILogicalOperator> deepRef = insertionPoints[0];
        Mutable<ILogicalOperator> shallowRef = insertionPoints[1]; // non-null if crossed a join

        if (deepRef == null) {
            return false;
        }

        String handle = "plaque-" + context.newVar();
        boolean propagationEnabled = physConf.getPlaquePropagation();
        int propagationInterval = physConf.getPlaquePropagationInterval();

        // Annotate the aggregate
        aggOp.getAnnotations().put(PLAQUE_AGGREGATE, true);
        aggOp.getAnnotations().put(PLAQUE_HANDLE, handle);
        aggOp.getAnnotations().put("plaque-isMax", isMax);
        aggOp.getAnnotations().put("plaque-filteredVar", filteredVar);
        aggOp.setPhysicalOperator(new PlaqueAggregatePOperator(handle, isMax, propagationEnabled, propagationInterval));

        // Deep filter (below exchange — opportunistic, works when pipeline overlaps)
        SelectOperator deepFilter = createPlaqueFilter(aggOp, deepRef, filteredVar, isMax, handle, false);
        ILogicalOperator belowDeep = deepRef.getValue();
        deepFilter.getInputs().add(new MutableObject<>(belowDeep));
        deepRef.setValue(deepFilter);
        context.computeAndSetTypeEnvironmentForOperator(deepFilter);

        // Shallow filter removed — redundant when deep filter is present.
        // The deep filter already prunes tuples before the hash-partition exchange.

        attachHelper(aggOp, aggOp.getInputs().get(0), filteredVar,
                isMax ? PlaqueJoinHelperFactory.MAX : PlaqueJoinHelperFactory.MIN, handle, null, physConf, context);

        context.computeAndSetTypeEnvironmentForOperator(aggOp);
        return true;
    }

    /**
     * True when the aggregate computes one value, written once or several times ({@code MIN(n.name), MIN(n.name)},
     * as in JOB 17a): every expression is the same function of the same arguments, so one best value serves all.
     */
    static boolean allSameAggregate(List<Mutable<ILogicalExpression>> exprs) {
        if (exprs.isEmpty()) {
            return false;
        }
        ILogicalExpression first = exprs.get(0).getValue();
        for (int i = 1; i < exprs.size(); i++) {
            if (!first.equals(exprs.get(i).getValue())) {
                return false;
            }
        }
        return true;
    }

    // ==================== Helper structure ====================

    /** PLAQUE is off and the helper structure is at step j: only the Bloom filter of the build keys is attached. */
    private boolean rewriteHelperOnly(AbstractLogicalOperator op, IOptimizationContext context,
            PhysicalOptimizationConfig physConf) throws AlgebricksException {
        if (inNestedPlan(op) || Boolean.TRUE.equals(op.getAnnotations().get(PlaqueHelperJobGenRule.PLAQUE_HELPER))) {
            return false;
        }
        if (op.getOperatorTag() == LogicalOperatorTag.DISTINCT) {
            DistinctOperator distinctOp = (DistinctOperator) op;
            if (distinctOp.getExpressions().size() != 1 || distinctOp.getExpressions().get(0).getValue()
                    .getExpressionTag() != LogicalExpressionTag.VARIABLE) {
                return false;
            }
            op.getAnnotations().put(PlaqueHelperJobGenRule.PLAQUE_HELPER, true);
            LogicalVariable[] keyVar = { ((VariableReferenceExpression) distinctOp.getExpressions().get(0).getValue())
                    .getVariableReference() };
            Mutable<ILogicalOperator> ref = distinctObserverPosition(distinctOp, keyVar);
            return attachHelper(op, ref, keyVar[0], PlaqueJoinHelperFactory.DISTINCT, null, null, physConf, context);
        }
        if (op.getOperatorTag() != LogicalOperatorTag.AGGREGATE) {
            return false;
        }
        AggregateOperator aggOp = (AggregateOperator) op;
        ILogicalExpression expr =
                allSameAggregate(aggOp.getExpressions()) ? aggOp.getExpressions().get(0).getValue() : null;
        if (!(expr instanceof AggregateFunctionCallExpression)) {
            return false;
        }
        AggregateFunctionCallExpression aggExpr = (AggregateFunctionCallExpression) expr;
        boolean isMax = aggExpr.getFunctionIdentifier().equals(BuiltinFunctions.LOCAL_SQL_MAX);
        if (!isMax && !aggExpr.getFunctionIdentifier().equals(BuiltinFunctions.LOCAL_SQL_MIN)
                || aggExpr.getArguments().size() != 1
                || !(aggExpr.getArguments().get(0).getValue() instanceof VariableReferenceExpression)) {
            return false;
        }
        op.getAnnotations().put(PlaqueHelperJobGenRule.PLAQUE_HELPER, true);
        return attachHelper(op, aggOp.getInputs().get(0),
                ((VariableReferenceExpression) aggExpr.getArguments().get(0).getValue()).getVariableReference(),
                isMax ? PlaqueJoinHelperFactory.MAX : PlaqueJoinHelperFactory.MIN, null, null, physConf, context);
    }

    /**
     * Helper structure: learner is a MAX / MIN-only aggregate or a single-column DISTINCT, and answerVar its column.
     * If the first join below it is an inner or left outer join on one equality whose second input (the build side
     * of a hash join) produces answerVar, the join is marked for PlaqueHelperJobGenRule and a filter on the join key
     * is put on the first input (the probe side), reading the set of dead keys the join will keep. Only operators
     * that pass every row on may lie between the learner and the join: a row the join has output must reach the
     * learner, or its key would be called dead wrongly.
     *
     * @param answerHandle the handle of the best value or of the seen-set; null when PLAQUE itself is off
     * @return whether the plan was changed
     */
    private boolean attachHelper(AbstractLogicalOperator learner, Mutable<ILogicalOperator> startRef,
            LogicalVariable answerVar, int kind, String answerHandle, String answerSetKind,
            PhysicalOptimizationConfig physConf, IOptimizationContext context) throws AlgebricksException {
        String step = physConf.getPlaqueHelper();
        if (!"j".equals(step) && !"b".equals(step) && !"c1".equals(step) && !"c2".equals(step)) {
            return false;
        }
        ILogicalOperator op = startRef.getValue();
        while (true) {
            LogicalOperatorTag tag = op.getOperatorTag();
            boolean own =
                    tag == LogicalOperatorTag.SELECT && (Boolean.TRUE.equals(op.getAnnotations().get(PLAQUE_FILTER))
                            || Boolean.TRUE.equals(op.getAnnotations().get(PLAQUE_DISTINCT)));
            if (tag != LogicalOperatorTag.ASSIGN && tag != LogicalOperatorTag.PROJECT
                    && tag != LogicalOperatorTag.EXCHANGE && !own) {
                break;
            }
            op = op.getInputs().get(0).getValue();
        }
        if (op.getOperatorTag() != LogicalOperatorTag.INNERJOIN
                && op.getOperatorTag() != LogicalOperatorTag.LEFTOUTERJOIN) {
            return false;
        }
        AbstractBinaryJoinOperator joinOp = (AbstractBinaryJoinOperator) op;
        if (joinOp.getAnnotations().containsKey(PLAQUE_CROSS_EXPR)
                || joinOp.getAnnotations().containsKey(PLAQUE_THETA_JOIN)
                || joinOp.getAnnotations().containsKey(PlaqueHelperJobGenRule.PLAQUE_HELPER)
                || !variableProducedBelow(joinOp.getInputs().get(1).getValue(), answerVar)) {
            return false;
        }
        // one equality between a column of each input, so that a probe row meets every build row with its key
        ILogicalExpression cond = joinOp.getCondition().getValue();
        if (cond.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
            return false;
        }
        AbstractFunctionCallExpression eq = (AbstractFunctionCallExpression) cond;
        if (!eq.getFunctionIdentifier().equals(AlgebricksBuiltinFunctions.EQ) || eq.getArguments().size() != 2
                || eq.getArguments().get(0).getValue().getExpressionTag() != LogicalExpressionTag.VARIABLE
                || eq.getArguments().get(1).getValue().getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            return false;
        }
        LogicalVariable v0 = ((VariableReferenceExpression) eq.getArguments().get(0).getValue()).getVariableReference();
        LogicalVariable v1 = ((VariableReferenceExpression) eq.getArguments().get(1).getValue()).getVariableReference();
        ILogicalOperator probeInput = joinOp.getInputs().get(0).getValue();
        ILogicalOperator buildInput = joinOp.getInputs().get(1).getValue();
        LogicalVariable probeKey;
        LogicalVariable buildKey;
        if (variableProducedBelow(probeInput, v0) && variableProducedBelow(buildInput, v1)) {
            probeKey = v0;
            buildKey = v1;
        } else if (variableProducedBelow(probeInput, v1) && variableProducedBelow(buildInput, v0)) {
            probeKey = v1;
            buildKey = v0;
        } else {
            return false;
        }
        Mutable<ILogicalOperator> keyRef = findProbeKeyPosition(joinOp.getInputs().get(0), probeKey);
        if (keyRef == null) {
            return false;
        }

        String deadHandle = "plaque-helper-" + context.newVar();
        String setKind = physConf.getPlaqueDistinctSet();
        PlaqueHelperJobGenRule.Info info = new PlaqueHelperJobGenRule.Info();
        info.answerVar = answerVar;
        info.probeKey = probeKey;
        info.buildKey = buildKey;
        info.config.step = step;
        info.config.kind = kind;
        info.config.answerHandle = answerHandle;
        info.config.answerSetKind = answerSetKind;
        info.config.deadHandle = deadHandle;
        info.config.deadSetKind = setKind;
        info.config.leftOuter = joinOp.getJoinKind() == JoinKind.LEFT_OUTER;
        info.config.walkEvery = physConf.getPlaqueHelperWalk();
        info.config.maxKeys = physConf.getPlaqueHelperMaxKeys();
        info.config.maxList = physConf.getPlaqueHelperMaxList();
        info.config.bloomBits = physConf.getPlaqueHelperBloomBits();
        info.config.propagation = physConf.getPlaquePropagation();
        info.config.propagationInterval = physConf.getPlaquePropagationInterval();
        joinOp.getAnnotations().put(PlaqueHelperJobGenRule.PLAQUE_HELPER, info);
        // joined rows must reach the learner without waiting in the join's result frame: it is the learner that
        // makes build rows dead
        String flush = physConf.getPlaqueDistinctFlush();
        if (!"j".equals(step)) {
            joinOp.getAnnotations().put(OperatorAnnotations.FLUSH_PROBE_OUTPUT, flush.contains("j"));
        }

        // the DISTINCT tuple filter on the probe side's join key, reading the set of dead keys; the annotations make
        // PlaquePageFilterRule give the scan below it the DISTINCT row drop and page / file skipping on that key
        SelectOperator filter = createPlaqueDistinctSelect(learner, keyRef, probeKey, deadHandle, setKind, false,
                flush.contains("f"), physConf);
        filter.getAnnotations().put("plaque-distinct-var", probeKey);
        filter.getAnnotations().put("plaque-distinct-set", setKind);
        filter.getAnnotations().put("plaque-distinct-level", physConf.getPlaqueDistinctLevel());
        filter.getAnnotations().put("plaque-distinct-notinmax", physConf.getPlaqueDistinctNotInMax());
        context.computeAndSetTypeEnvironmentForOperator(filter);
        return true;
    }

    /**
     * Where the probe side's join key first exists: the reference to the ASSIGN or scan that produces it, reached
     * from the join's probe input through operators below which a row with a dead key may be dropped (row-by-row
     * operators and inner joins); null if another operator is on the way.
     */
    private Mutable<ILogicalOperator> findProbeKeyPosition(Mutable<ILogicalOperator> startRef, LogicalVariable key)
            throws AlgebricksException {
        Mutable<ILogicalOperator> ref = startRef;
        while (true) {
            ILogicalOperator op = ref.getValue();
            Mutable<ILogicalOperator> next = op.getInputs().isEmpty() ? null : op.getInputs().get(0);
            switch (op.getOperatorTag()) {
                case ASSIGN:
                    if (((AssignOperator) op).getVariables().contains(key)) {
                        return ref;
                    }
                    break;
                case DATASOURCESCAN:
                    return ref;
                case PROJECT:
                case EXCHANGE:
                case SELECT:
                    break;
                case INNERJOIN:
                    if (!variableProducedBelow(next.getValue(), key)) {
                        next = op.getInputs().get(1);
                    }
                    break;
                default:
                    return null;
            }
            if (next == null) {
                return null;
            }
            ref = next;
        }
    }

    private SelectOperator createPlaqueFilter(AggregateOperator aggOp, Mutable<ILogicalOperator> insertionRef,
            LogicalVariable filteredVar, boolean isMax, String handle, boolean requiresPartitioning) {
        SelectOperator filter = new SelectOperator(new MutableObject<>(ConstantExpression.TRUE));
        filter.setSourceLocation(aggOp.getSourceLocation());
        filter.setExecutionMode(((AbstractLogicalOperator) insertionRef.getValue()).getExecutionMode());
        filter.getAnnotations().put(PLAQUE_FILTER, true);
        filter.getAnnotations().put(PLAQUE_HANDLE, handle);
        // strict: a value equal to the best MAX/MIN seen so far cannot change the aggregate
        filter.setPhysicalOperator(new PlaqueFilterPOperator(filteredVar, isMax, handle, requiresPartitioning, true));
        return filter;
    }

    /**
     * Returns a 2-element array: [deepRef, shallowRef].
     * deepRef = insertion point below join (near scan). Always non-null on success.
     * shallowRef = join's probe input ref (for above-exchange filter). Non-null only if a join was crossed.
     */
    @SuppressWarnings("unchecked")
    private Mutable<ILogicalOperator>[] findInsertionPoints(Mutable<ILogicalOperator> startRef,
            LogicalVariable filteredVar, boolean pushThroughJoin) throws AlgebricksException {

        Mutable<ILogicalOperator> currentRef = startRef;
        Mutable<ILogicalOperator> joinProbeRef = null;

        while (true) {
            ILogicalOperator current = currentRef.getValue();
            LogicalOperatorTag tag = current.getOperatorTag();

            if (tag == LogicalOperatorTag.ASSIGN) {
                AssignOperator assignOp = (AssignOperator) current;
                if (assignOp.getVariables().contains(filteredVar)) {
                    return new Mutable[] { currentRef, joinProbeRef };
                }
            } else if (tag == LogicalOperatorTag.PROJECT || tag == LogicalOperatorTag.EXCHANGE) {
                // Safe to walk through
            } else if ((tag == LogicalOperatorTag.INNERJOIN || tag == LogicalOperatorTag.LEFTOUTERJOIN)
                    && pushThroughJoin) {
                AbstractLogicalOperator joinOp = (AbstractLogicalOperator) current;
                if (!variableProducedBelow(joinOp.getInputs().get(0).getValue(), filteredVar)) {
                    // Variable from build side — weak filter above join
                    return new Mutable[] { currentRef, null };
                }
                // Save the join's probe input for the shallow (above-exchange) filter
                joinProbeRef = joinOp.getInputs().get(0);
                // rows the filter keeps must reach the aggregate without waiting in the join's result frame
                joinOp.getAnnotations().put(OperatorAnnotations.FLUSH_PROBE_OUTPUT, true);
                currentRef = joinProbeRef;
                continue;
            } else if (tag == LogicalOperatorTag.DATASOURCESCAN || tag == LogicalOperatorTag.SELECT) {
                return new Mutable[] { currentRef, joinProbeRef };
            } else {
                // Unknown operator — stop and insert above it
                return new Mutable[] { currentRef, joinProbeRef };
            }

            if (current.getInputs().isEmpty()) {
                break;
            }
            currentRef = current.getInputs().get(0);
        }

        return new Mutable[] { null, null };
    }

    /** Whether op is part of a nested plan: its inputs lead to that plan's NESTEDTUPLESOURCE. */
    static boolean inNestedPlan(ILogicalOperator op) {
        for (Mutable<ILogicalOperator> input : op.getInputs()) {
            if (inNestedPlan(input.getValue())) {
                return true;
            }
        }
        return op.getOperatorTag() == LogicalOperatorTag.NESTEDTUPLESOURCE;
    }

    /**
     * Whether rows may be dropped below op for the sake of an operator above it: op hands each row of its first
     * input on, drops it or pairs it with rows of the other input, so removing a row below removes only that row's
     * results above. ORDER, LIMIT, GROUP, a window and the like can need rows the operator above does not.
     */
    static boolean passesRowsThrough(ILogicalOperator op) {
        switch (op.getOperatorTag()) {
            case ASSIGN:
            case SELECT:
            case PROJECT:
            case EXCHANGE:
            case INNERJOIN:
            case LEFTOUTERJOIN:
                return true;
            default:
                return false;
        }
    }

    private boolean variableProducedBelow(ILogicalOperator op, LogicalVariable var) throws AlgebricksException {
        Set<LogicalVariable> liveVars = new HashSet<>();
        VariableUtilities.getLiveVariables(op, liveVars);
        return liveVars.contains(var);
    }

    // ---- Theta Join Predicate Learning ----

    private static final String PLAQUE_THETA_JOIN = "plaque-theta-join";

    private boolean rewriteThetaJoin(Mutable<ILogicalOperator> opRef, IOptimizationContext context,
            PhysicalOptimizationConfig physConf) throws AlgebricksException {
        AbstractBinaryJoinOperator joinOp = (AbstractBinaryJoinOperator) opRef.getValue();

        // Don't rewrite twice
        if (Boolean.TRUE.equals(joinOp.getAnnotations().get(PLAQUE_THETA_JOIN))) {
            return false;
        }

        // Check condition is a simple theta comparison: a op b
        ILogicalExpression condExpr = joinOp.getCondition().getValue();
        if (condExpr.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
            return false;
        }
        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) condExpr;
        FunctionIdentifier fid = funcExpr.getFunctionIdentifier();

        // Determine comparison kind and direction
        boolean isMax;
        boolean strictComparison;
        if (fid.equals(AlgebricksBuiltinFunctions.GT)) {
            // a > b: outer needs a > max_failed, so filter is isMax=true, strict
            isMax = true;
            strictComparison = true;
        } else if (fid.equals(AlgebricksBuiltinFunctions.GE)) {
            // a >= b: outer needs a >= max_failed, isMax=true, non-strict
            isMax = true;
            strictComparison = false;
        } else if (fid.equals(AlgebricksBuiltinFunctions.LT)) {
            // a < b: outer needs a < min_failed, isMax=false, strict
            isMax = false;
            strictComparison = true;
        } else if (fid.equals(AlgebricksBuiltinFunctions.LE)) {
            // a <= b: outer needs a <= min_failed, isMax=false, non-strict
            isMax = false;
            strictComparison = false;
        } else {
            return false;
        }

        // Both arguments must be variable references
        List<Mutable<ILogicalExpression>> args = funcExpr.getArguments();
        if (args.size() != 2) {
            return false;
        }
        ILogicalExpression arg0 = args.get(0).getValue();
        ILogicalExpression arg1 = args.get(1).getValue();
        if (!(arg0 instanceof VariableReferenceExpression) || !(arg1 instanceof VariableReferenceExpression)) {
            return false;
        }
        LogicalVariable leftVar = ((VariableReferenceExpression) arg0).getVariableReference();
        LogicalVariable rightVar = ((VariableReferenceExpression) arg1).getVariableReference();

        // Determine which variable is from the outer (input 0 = probe/left) side
        // NLJ: input 0 = outer/probe, input 1 = inner/build (broadcast)
        ILogicalOperator leftInput = joinOp.getInputs().get(0).getValue();
        ILogicalOperator rightInput = joinOp.getInputs().get(1).getValue();

        Set<LogicalVariable> leftLiveVars = new HashSet<>();
        VariableUtilities.getLiveVariables(leftInput, leftLiveVars);
        Set<LogicalVariable> rightLiveVars = new HashSet<>();
        VariableUtilities.getLiveVariables(rightInput, rightLiveVars);

        LogicalVariable outerJoinVar;
        if (leftLiveVars.contains(leftVar) && rightLiveVars.contains(rightVar)) {
            // a op b where a is from outer (left), b is from inner (right)
            outerJoinVar = leftVar;
        } else if (leftLiveVars.contains(rightVar) && rightLiveVars.contains(leftVar)) {
            // a op b where b is from outer (left), a is from inner (right)
            // Flip the comparison direction: if inner.a > outer.b, the filter is on outer.b
            outerJoinVar = rightVar;
            isMax = !isMax;
            // strictness stays the same
        } else {
            return false;
        }

        // Find the insertion point for the filter on the outer side
        Mutable<ILogicalOperator> filterInsertionRef =
                findFilterInsertionOnOuterSide(joinOp.getInputs().get(0), outerJoinVar);
        if (filterInsertionRef == null) {
            return false;
        }

        String handle = "plaque-theta-" + context.newVar();

        // Create and insert the PLAQUE filter on the outer side
        SelectOperator plaqueFilter = new SelectOperator(new MutableObject<>(ConstantExpression.TRUE));
        plaqueFilter.setSourceLocation(joinOp.getSourceLocation());
        plaqueFilter.setExecutionMode(((AbstractLogicalOperator) filterInsertionRef.getValue()).getExecutionMode());
        plaqueFilter.getAnnotations().put(PLAQUE_FILTER, true);
        plaqueFilter.getAnnotations().put(PLAQUE_HANDLE, handle);
        plaqueFilter
                .setPhysicalOperator(new PlaqueFilterPOperator(outerJoinVar, isMax, handle, false, strictComparison));
        ILogicalOperator below = filterInsertionRef.getValue();
        plaqueFilter.getInputs().add(new MutableObject<>(below));
        filterInsertionRef.setValue(plaqueFilter);
        context.computeAndSetTypeEnvironmentForOperator(plaqueFilter);

        // Pre-assign the PLAQUE theta join physical operator
        joinOp.getAnnotations().put(PLAQUE_THETA_JOIN, true);
        joinOp.getAnnotations().put(PLAQUE_HANDLE, handle);
        joinOp.getAnnotations().put("plaque-isMax", isMax);
        joinOp.getAnnotations().put("plaque-filteredVar", outerJoinVar);
        int eagerBatchSize = context.getPhysicalOptimizationConfig().getPlaqueEagerBatchSize();
        joinOp.setPhysicalOperator(new PlaqueThetaJoinPOperator(joinOp.getJoinKind(), JoinPartitioningType.BROADCAST,
                handle, isMax, strictComparison, outerJoinVar, eagerBatchSize));

        context.computeAndSetTypeEnvironmentForOperator(joinOp);
        return true;
    }

    /**
     * Walk down the outer (probe) side to find where to insert the PLAQUE filter.
     * Walks through ASSIGN, PROJECT, EXCHANGE, stops at DATASOURCE_SCAN, SELECT, or unknown.
     */
    private Mutable<ILogicalOperator> findFilterInsertionOnOuterSide(Mutable<ILogicalOperator> startRef,
            LogicalVariable filteredVar) throws AlgebricksException {
        Mutable<ILogicalOperator> currentRef = startRef;
        while (true) {
            ILogicalOperator current = currentRef.getValue();
            LogicalOperatorTag tag = current.getOperatorTag();

            if (tag == LogicalOperatorTag.ASSIGN) {
                AssignOperator assignOp = (AssignOperator) current;
                if (assignOp.getVariables().contains(filteredVar)) {
                    return currentRef;
                }
            } else if (tag == LogicalOperatorTag.PROJECT || tag == LogicalOperatorTag.EXCHANGE) {
                // Safe to walk through
            } else if (tag == LogicalOperatorTag.DATASOURCESCAN || tag == LogicalOperatorTag.SELECT) {
                return currentRef;
            } else {
                return currentRef;
            }

            if (current.getInputs().isEmpty()) {
                break;
            }
            currentRef = current.getInputs().get(0);
        }
        return null;
    }

    // ==================== Cross-Table Expression Path ====================

    /** How the bound on the probe column a is built from the best value t and the build column b. */
    static final class CrossExprBound {
        final PlaqueCrossExprExchangeFilterFactory.CombineOp combineOp;
        /** whether the bound uses min(b); otherwise max(b) */
        final boolean trackMin;
        final PlaqueCrossExprExchangeFilterFactory.FilterDirection filterDirection;

        CrossExprBound(PlaqueCrossExprExchangeFilterFactory.CombineOp combineOp, boolean trackMin,
                PlaqueCrossExprExchangeFilterFactory.FilterDirection filterDirection) {
            this.combineOp = combineOp;
            this.trackMin = trackMin;
            this.filterDirection = filterDirection;
        }
    }

    /**
     * A probe row can only improve the best value t if its a passes the bound, whatever b it joins with:
     * <pre>
     * MAX(a - b): a > t + min(b)    MIN(a - b): a < t + max(b)
     * MAX(a + b): a > t - max(b)    MIN(a + b): a < t - min(b)
     * MAX(b - a): a < max(b) - t    MIN(b - a): a > min(b) - t
     * </pre>
     */
    static CrossExprBound crossExprBound(boolean isSubtract, boolean buildIsFirstArg, boolean isMax) {
        PlaqueCrossExprExchangeFilterFactory.FilterDirection greaterForMax =
                isMax ? PlaqueCrossExprExchangeFilterFactory.FilterDirection.GREATER
                        : PlaqueCrossExprExchangeFilterFactory.FilterDirection.LESS;
        PlaqueCrossExprExchangeFilterFactory.FilterDirection lessForMax =
                isMax ? PlaqueCrossExprExchangeFilterFactory.FilterDirection.LESS
                        : PlaqueCrossExprExchangeFilterFactory.FilterDirection.GREATER;
        if (!isSubtract) {
            return new CrossExprBound(PlaqueCrossExprExchangeFilterFactory.CombineOp.SUBTRACT, !isMax, greaterForMax);
        }
        if (buildIsFirstArg) {
            return new CrossExprBound(PlaqueCrossExprExchangeFilterFactory.CombineOp.REVERSE_SUBTRACT, !isMax,
                    lessForMax);
        }
        return new CrossExprBound(PlaqueCrossExprExchangeFilterFactory.CombineOp.ADD, isMax, greaterForMax);
    }

    /**
     * Detects MAX(subtract(probeVar, buildVar)) or similar cross-table expressions
     * above a hash join. If found, injects build-side observer on the join and
     * exchange filter on the probe-side exchange.
     */
    private boolean rewriteCrossTableExpression(AggregateOperator aggOp, LogicalVariable filteredVar, boolean isMax,
            PhysicalOptimizationConfig physConf, IOptimizationContext context) throws AlgebricksException {

        // Walk down from aggregate to find the ASSIGN defining filteredVar
        ILogicalOperator current = aggOp.getInputs().get(0).getValue();
        AssignOperator exprAssign = null;
        while (current != null) {
            System.out.println("PLAQUE_CROSSEXPR_TRACE: walking " + current.getOperatorTag());
            if (current.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
                AssignOperator assign = (AssignOperator) current;
                if (assign.getVariables().contains(filteredVar)) {
                    exprAssign = assign;
                    break;
                }
            }
            if (!passesRowsThrough(current))
                break;
            current = current.getInputs().get(0).getValue();
        }
        if (exprAssign == null) {
            System.out.println("PLAQUE_CROSSEXPR: no ASSIGN found for " + filteredVar);
            return false;
        }

        // Check if the expression is a binary arithmetic (subtract, add, multiply, divide)
        int idx = exprAssign.getVariables().indexOf(filteredVar);
        ILogicalExpression expr = exprAssign.getExpressions().get(idx).getValue();
        if (!(expr instanceof AbstractFunctionCallExpression))
            return false;

        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expr;
        FunctionIdentifier fid = funcExpr.getFunctionIdentifier();

        boolean isSubtract = fid.equals(BuiltinFunctions.NUMERIC_SUBTRACT);
        if (!isSubtract && !fid.equals(BuiltinFunctions.NUMERIC_ADD)) {
            System.out.println("PLAQUE_CROSSEXPR: unsupported function " + fid);
            return false; // Only subtract and add for now
        }

        if (funcExpr.getArguments().size() != 2)
            return false;
        ILogicalExpression arg0 = funcExpr.getArguments().get(0).getValue();
        ILogicalExpression arg1 = funcExpr.getArguments().get(1).getValue();
        if (!(arg0 instanceof VariableReferenceExpression) || !(arg1 instanceof VariableReferenceExpression)) {
            System.out.println("PLAQUE_CROSSEXPR: subtract args not var refs: " + arg0.getClass().getSimpleName() + ", "
                    + arg1.getClass().getSimpleName());
            return false;
        }
        LogicalVariable var0 = ((VariableReferenceExpression) arg0).getVariableReference();
        LogicalVariable var1 = ((VariableReferenceExpression) arg1).getVariableReference();
        System.out.println("PLAQUE_CROSSEXPR: var0=" + var0 + " var1=" + var1);

        // Walk down to find the hash join
        current = exprAssign.getInputs().get(0).getValue();
        AbstractBinaryJoinOperator joinOp = null;
        while (current != null) {
            if (current.getOperatorTag() == LogicalOperatorTag.INNERJOIN
                    || current.getOperatorTag() == LogicalOperatorTag.LEFTOUTERJOIN) {
                joinOp = (AbstractBinaryJoinOperator) current;
                break;
            }
            if (!passesRowsThrough(current))
                break;
            current = current.getInputs().get(0).getValue();
        }
        if (joinOp == null) {
            System.out.println("PLAQUE_CROSSEXPR: no join found below ASSIGN");
            return false;
        }
        System.out.println("PLAQUE_CROSSEXPR: found join kind=" + joinOp.getJoinKind());

        // Must be an inner join with an equi-join condition (will become hash join)
        if (joinOp.getJoinKind() != JoinKind.INNER)
            return false;

        // Determine which variable comes from which side of the join
        // In AsterixDB's plan: input 0 (first child) = PROBE side (Lineitem)
        //                      input 1 (second child) = BUILD side (Partsupp)
        // Descriptor maps: addSourceEdge(1, build, 0) — plan's second child feeds the build activity
        //                   addSourceEdge(0, probe, 0) — plan's first child feeds the probe activity
        Set<LogicalVariable> probeInputVars = new HashSet<>(); // input 0 = probe
        Set<LogicalVariable> buildInputVars = new HashSet<>(); // input 1 = build
        VariableUtilities.getLiveVariables(joinOp.getInputs().get(0).getValue(), probeInputVars);
        VariableUtilities.getLiveVariables(joinOp.getInputs().get(1).getValue(), buildInputVars);

        LogicalVariable probeVar, buildVar;
        if (probeInputVars.contains(var0) && buildInputVars.contains(var1)) {
            // var0 is from probe, var1 is from build
            probeVar = var0;
            buildVar = var1;
        } else if (buildInputVars.contains(var0) && probeInputVars.contains(var1)) {
            // var0 is from build, var1 is from probe → swap
            probeVar = var1;
            buildVar = var0;
        } else {
            return false; // Both from same side — not a cross-table expression
        }
        CrossExprBound crossExprBound = crossExprBound(isSubtract, buildVar == var0, isMax);
        PlaqueCrossExprExchangeFilterFactory.CombineOp combineOp = crossExprBound.combineOp;
        boolean trackMin = crossExprBound.trackMin;
        PlaqueCrossExprExchangeFilterFactory.FilterDirection filterDirection = crossExprBound.filterDirection;

        // Generate handles
        String thresholdHandle = "plaque-crossexpr-t-" + context.newVar();
        String buildSideHandle = "plaque-crossexpr-b-" + context.newVar();

        boolean propagationEnabled = physConf.getPlaquePropagation();
        int propagationInterval = physConf.getPlaquePropagationInterval();

        // 1. Annotate the aggregate with PLAQUE (for threshold t learning)
        aggOp.getAnnotations().put(PLAQUE_AGGREGATE, true);
        aggOp.getAnnotations().put(PLAQUE_HANDLE, thresholdHandle);
        aggOp.getAnnotations().put(PLAQUE_CROSS_EXPR, true);
        aggOp.getAnnotations().put("plaque-isMax", isMax);
        aggOp.getAnnotations().put("plaque-filteredVar", filteredVar);
        // Cross-expr page filter needs the probe variable and build-side info
        aggOp.getAnnotations().put("plaque-crossexpr-probe-var", probeVar);
        aggOp.getAnnotations().put("plaque-crossexpr-build-handle", buildSideHandle);
        aggOp.getAnnotations().put("plaque-crossexpr-combine-op", combineOp);
        aggOp.getAnnotations().put("plaque-crossexpr-filter-direction", filterDirection);
        aggOp.setPhysicalOperator(
                new PlaqueAggregatePOperator(thresholdHandle, isMax, propagationEnabled, propagationInterval));

        // 2. Annotate the join with ALL cross-expr metadata.
        // Exchanges don't exist yet (EnforceStructuralPropertiesRule runs later).
        // PlaqueCrossExprJobGenRule (in prepareForJobGenRewrites) will read these annotations
        // and apply them to the join's physical operator and the probe-side exchange.
        int numPartitions = 4; // number of NCs
        joinOp.getAnnotations().put(PLAQUE_CROSS_EXPR, true);
        joinOp.getAnnotations().put("plaque-crossexpr-build-handle", buildSideHandle);
        joinOp.getAnnotations().put("plaque-crossexpr-build-var", buildVar);
        joinOp.getAnnotations().put("plaque-crossexpr-track-min", trackMin);
        joinOp.getAnnotations().put("plaque-crossexpr-num-partitions", numPartitions);
        joinOp.getAnnotations().put("plaque-crossexpr-threshold-handle", thresholdHandle);
        joinOp.getAnnotations().put("plaque-crossexpr-probe-var", probeVar);
        joinOp.getAnnotations().put("plaque-crossexpr-combine-op", combineOp);
        joinOp.getAnnotations().put("plaque-crossexpr-filter-direction", filterDirection);

        System.out.println(
                "PLAQUE_CROSSEXPR: annotations set on join and aggregate. " + "thresholdHandle=" + thresholdHandle
                        + " buildSideHandle=" + buildSideHandle + " probeVar=" + probeVar + " buildVar=" + buildVar);

        context.computeAndSetTypeEnvironmentForOperator(aggOp);
        return true;
    }

    /**
     * Detect ORDER BY subtract(probeVar, buildVar) DESC LIMIT K above a hash join.
     * Annotates the ORDER and JOIN operators for PlaqueCrossExprJobGenRule.
     */
    private boolean rewriteTopKCrossTableExpression(Mutable<ILogicalOperator> opRef, IOptimizationContext context,
            PhysicalOptimizationConfig physConf) throws AlgebricksException {
        AbstractLogicalOperator limitOrOrderOp = (AbstractLogicalOperator) opRef.getValue();

        // Detect LIMIT above ORDER pattern (PushLimitIntoOrderByRule hasn't run yet)
        OrderOperator orderOp;
        if (limitOrOrderOp.getOperatorTag() == LogicalOperatorTag.LIMIT) {
            // Walk down from LIMIT skipping PROJECT/ASSIGN/EXCHANGE until we find ORDER
            ILogicalOperator below = limitOrOrderOp.getInputs().get(0).getValue();
            int depth = 0;
            while (below != null && depth < 5) {
                System.out.println("PLAQUE_TOPK_DETECT: LIMIT walk depth=" + depth + " tag=" + below.getOperatorTag());
                if (below.getOperatorTag() == LogicalOperatorTag.ORDER) {
                    break;
                }
                // anything that drops or adds rows between the two makes it something other than a Top-K
                LogicalOperatorTag belowTag = below.getOperatorTag();
                if (belowTag != LogicalOperatorTag.ASSIGN && belowTag != LogicalOperatorTag.PROJECT
                        && belowTag != LogicalOperatorTag.EXCHANGE) {
                    below = null;
                    break;
                }
                below = below.getInputs().get(0).getValue();
                depth++;
            }
            if (below == null || below.getOperatorTag() != LogicalOperatorTag.ORDER) {
                return false;
            }
            orderOp = (OrderOperator) below;
        } else if (limitOrOrderOp.getOperatorTag() == LogicalOperatorTag.ORDER) {
            orderOp = (OrderOperator) limitOrOrderOp;
            if (orderOp.getTopK() <= 0) {
                return false;
            }
        } else {
            return false;
        }

        if (Boolean.TRUE.equals(orderOp.getAnnotations().get("plaque-topk-sort"))) {
            return false;
        }

        // Must be a single sort key
        if (orderOp.getOrderExpressions().size() != 1) {
            return false;
        }

        // Must be DESC (for Top-K largest)
        OrderOperator.IOrder order = orderOp.getOrderExpressions().get(0).getLeft();
        if (order.getKind() != OrderOperator.IOrder.OrderKind.DESC) {
            return false;
        }

        // Extract sort key variable
        ILogicalExpression sortKeyExpr = orderOp.getOrderExpressions().get(0).getRight().getValue();
        if (sortKeyExpr.getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            return false;
        }
        LogicalVariable sortKeyVar = ((VariableReferenceExpression) sortKeyExpr).getVariableReference();

        // Walk down to find the ASSIGN defining sortKeyVar
        ILogicalOperator current = orderOp.getInputs().get(0).getValue();
        AssignOperator exprAssign = null;
        while (current != null) {
            if (current.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
                AssignOperator assign = (AssignOperator) current;
                if (assign.getVariables().contains(sortKeyVar)) {
                    exprAssign = assign;
                    break;
                }
            }
            if (!passesRowsThrough(current))
                break;
            current = current.getInputs().get(0).getValue();
        }
        if (exprAssign == null) {
            return false;
        }

        // Check if the expression is binary arithmetic
        int idx = exprAssign.getVariables().indexOf(sortKeyVar);
        ILogicalExpression expr = exprAssign.getExpressions().get(idx).getValue();
        if (!(expr instanceof AbstractFunctionCallExpression))
            return false;

        AbstractFunctionCallExpression funcExpr = (AbstractFunctionCallExpression) expr;
        FunctionIdentifier fid = funcExpr.getFunctionIdentifier();

        boolean isSubtract = fid.equals(BuiltinFunctions.NUMERIC_SUBTRACT);
        if (!isSubtract && !fid.equals(BuiltinFunctions.NUMERIC_ADD)) {
            return false;
        }

        // DESC Top-K = MAX direction
        boolean isMax = true;

        if (funcExpr.getArguments().size() != 2)
            return false;
        ILogicalExpression arg0 = funcExpr.getArguments().get(0).getValue();
        ILogicalExpression arg1 = funcExpr.getArguments().get(1).getValue();
        if (!(arg0 instanceof VariableReferenceExpression) || !(arg1 instanceof VariableReferenceExpression)) {
            return false;
        }
        LogicalVariable var0 = ((VariableReferenceExpression) arg0).getVariableReference();
        LogicalVariable var1 = ((VariableReferenceExpression) arg1).getVariableReference();

        // Walk down to find the hash join
        current = exprAssign.getInputs().get(0).getValue();
        AbstractBinaryJoinOperator joinOp = null;
        while (current != null) {
            if (current.getOperatorTag() == LogicalOperatorTag.INNERJOIN
                    || current.getOperatorTag() == LogicalOperatorTag.LEFTOUTERJOIN) {
                joinOp = (AbstractBinaryJoinOperator) current;
                break;
            }
            if (!passesRowsThrough(current))
                break;
            current = current.getInputs().get(0).getValue();
        }
        if (joinOp == null || joinOp.getJoinKind() != JoinKind.INNER) {
            return false;
        }

        // Determine which variable comes from which side of the join
        Set<LogicalVariable> input0Vars = new HashSet<>();
        Set<LogicalVariable> input1Vars = new HashSet<>();
        VariableUtilities.getLiveVariables(joinOp.getInputs().get(0).getValue(), input0Vars);
        VariableUtilities.getLiveVariables(joinOp.getInputs().get(1).getValue(), input1Vars);

        // Verify each variable comes from a different join input
        boolean var0InInput0 = input0Vars.contains(var0);
        boolean var1InInput0 = input0Vars.contains(var1);
        if (var0InInput0 == var1InInput0) {
            // Both from the same input — not a cross-table expression
            return false;
        }

        // Determine probe/build based on hash join semantics:
        // In AsterixDB's hash join, input 0 maps to probe, input 1 maps to build.
        // The BUILD side is observed (MIN/MAX), the PROBE side is filtered.
        LogicalVariable probeVar, buildVar;
        if (var0InInput0) {
            // var0 is in input 0 (probe), var1 is in input 1 (build)
            probeVar = var0;
            buildVar = var1;
        } else {
            // var0 is in input 1 (build), var1 is in input 0 (probe)
            probeVar = var1;
            buildVar = var0;
        }
        CrossExprBound crossExprBound = crossExprBound(isSubtract, buildVar == var0, isMax);
        PlaqueCrossExprExchangeFilterFactory.CombineOp combineOp = crossExprBound.combineOp;
        boolean trackMin = crossExprBound.trackMin;
        PlaqueCrossExprExchangeFilterFactory.FilterDirection filterDirection = crossExprBound.filterDirection;

        // Generate handles
        String thresholdHandle = "plaque-topk-t-" + context.newVar();
        String buildSideHandle = "plaque-topk-b-" + context.newVar();

        // Annotate the ORDER operator
        orderOp.getAnnotations().put("plaque-topk-sort", true);
        orderOp.getAnnotations().put(PLAQUE_HANDLE, thresholdHandle);
        orderOp.getAnnotations().put("plaque-isMax", isMax);
        orderOp.getAnnotations().put("plaque-filteredVar", sortKeyVar);
        orderOp.getAnnotations().put(PLAQUE_CROSS_EXPR, true);
        orderOp.getAnnotations().put("plaque-crossexpr-probe-var", probeVar);
        orderOp.getAnnotations().put("plaque-crossexpr-build-handle", buildSideHandle);
        orderOp.getAnnotations().put("plaque-crossexpr-combine-op", combineOp);
        orderOp.getAnnotations().put("plaque-crossexpr-filter-direction", filterDirection);

        // Annotate the JOIN (same as MAX cross-expr)
        int numPartitions = 4;
        joinOp.getAnnotations().put(PLAQUE_CROSS_EXPR, true);
        joinOp.getAnnotations().put("plaque-crossexpr-build-handle", buildSideHandle);
        joinOp.getAnnotations().put("plaque-crossexpr-build-var", buildVar);
        joinOp.getAnnotations().put("plaque-crossexpr-track-min", trackMin);
        joinOp.getAnnotations().put("plaque-crossexpr-num-partitions", numPartitions);
        joinOp.getAnnotations().put("plaque-crossexpr-threshold-handle", thresholdHandle);
        joinOp.getAnnotations().put("plaque-crossexpr-probe-var", probeVar);
        joinOp.getAnnotations().put("plaque-crossexpr-combine-op", combineOp);
        joinOp.getAnnotations().put("plaque-crossexpr-filter-direction", filterDirection);

        System.out.println("PLAQUE_TOPK_CROSSEXPR: annotations set on order and join. " + "topK=" + orderOp.getTopK()
                + " thresholdHandle=" + thresholdHandle + " buildSideHandle=" + buildSideHandle + " probeVar="
                + probeVar + " buildVar=" + buildVar);

        return true;
    }

    // ==================== GROUP BY Path ====================

    private boolean handleGroupBy(Mutable<ILogicalOperator> opRef, IOptimizationContext context,
            PhysicalOptimizationConfig physConf) throws AlgebricksException {
        GroupByOperator gByOp = (GroupByOperator) opRef.getValue();

        // Don't rewrite twice
        if (Boolean.TRUE.equals(gByOp.getAnnotations().get("plaque-groupby-aggregate"))) {
            return false;
        }

        // Need exactly 1 group key that is a variable reference
        if (gByOp.getGroupByList().size() != 1) {
            return false;
        }
        ILogicalExpression gByExpr = gByOp.getGroupByList().get(0).getRight().getValue();
        if (!(gByExpr instanceof VariableReferenceExpression)) {
            return false;
        }
        LogicalVariable groupKeyVar = ((VariableReferenceExpression) gByExpr).getVariableReference();

        // Walk into nested plan to find the aggregate
        if (gByOp.getNestedPlans().isEmpty()) {
            return false;
        }
        ILogicalPlan nestedPlan = gByOp.getNestedPlans().get(0);
        if (nestedPlan.getRoots().isEmpty()) {
            return false;
        }
        ILogicalOperator nestedRoot = nestedPlan.getRoots().get(0).getValue();
        if (nestedRoot.getOperatorTag() != LogicalOperatorTag.AGGREGATE) {
            return false;
        }
        AggregateOperator nestedAgg = (AggregateOperator) nestedRoot;
        // Rows are dropped because they cannot change one MAX/MIN. Any other aggregate of the group (COUNT, SUM,
        // a second MAX/MIN) would be computed over the rows that are left.
        if (gByOp.getNestedPlans().size() != 1 || nestedPlan.getRoots().size() != 1
                || nestedAgg.getExpressions().size() != 1) {
            return false;
        }

        // Find a LOCAL_SQL_MAX or LOCAL_SQL_MIN in the nested aggregate
        int eligibleIdx = -1;
        boolean isMax = false;
        LogicalVariable filteredVar = null;
        for (int i = 0; i < nestedAgg.getExpressions().size(); i++) {
            ILogicalExpression expr = nestedAgg.getExpressions().get(i).getValue();
            if (!(expr instanceof AggregateFunctionCallExpression))
                continue;
            AggregateFunctionCallExpression aggExpr = (AggregateFunctionCallExpression) expr;
            FunctionIdentifier fid = aggExpr.getFunctionIdentifier();
            if (fid.equals(BuiltinFunctions.LOCAL_SQL_MAX) || fid.equals(BuiltinFunctions.LOCAL_SQL_MIN)) {
                if (aggExpr.getArguments().size() == 1
                        && aggExpr.getArguments().get(0).getValue() instanceof VariableReferenceExpression) {
                    eligibleIdx = i;
                    isMax = fid.equals(BuiltinFunctions.LOCAL_SQL_MAX);
                    filteredVar = ((VariableReferenceExpression) aggExpr.getArguments().get(0).getValue())
                            .getVariableReference();
                    break;
                }
            }
        }
        if (eligibleIdx < 0 || filteredVar == null) {
            return false;
        }

        String handle = "plaque-groupby-" + context.newVar();
        // GROUP BY bounds are not shared between nodes: each node sees a share of every group's rows
        int memoryLimit = physConf.getPlaqueGroupByMemory();

        // Annotate the GROUP BY operator
        gByOp.getAnnotations().put("plaque-groupby-aggregate", true);
        gByOp.getAnnotations().put(PLAQUE_HANDLE, handle);
        gByOp.getAnnotations().put("plaque-isMax", isMax);
        gByOp.getAnnotations().put("plaque-filteredVar", filteredVar);
        gByOp.getAnnotations().put("plaque-groupKeyVar", groupKeyVar);

        // Set physical operator on the nested aggregate
        nestedAgg.setPhysicalOperator(new PlaqueGroupByAggregatePOperator(handle, isMax, memoryLimit, groupKeyVar));

        // Find filter insertion point below the GROUP BY's input
        boolean pushThroughJoin = physConf.getPlaquePushThroughJoin();
        Mutable<ILogicalOperator>[] insertionPoints =
                findInsertionPoints(gByOp.getInputs().get(0), filteredVar, pushThroughJoin);
        Mutable<ILogicalOperator> deepRef = insertionPoints[0];

        if (deepRef != null) {
            // Verify groupKeyVar is also live at the insertion point
            Set<LogicalVariable> liveVars = new HashSet<>();
            VariableUtilities.getLiveVariables(deepRef.getValue(), liveVars);
            if (liveVars.contains(groupKeyVar)) {
                SelectOperator groupFilter =
                        createPlaqueGroupFilter(gByOp, deepRef, filteredVar, groupKeyVar, isMax, handle, memoryLimit);
                ILogicalOperator below = deepRef.getValue();
                groupFilter.getInputs().add(new MutableObject<>(below));
                deepRef.setValue(groupFilter);
                context.computeAndSetTypeEnvironmentForOperator(groupFilter);
            }
        }

        context.computeAndSetTypeEnvironmentForOperator(gByOp);
        return true;
    }

    private SelectOperator createPlaqueGroupFilter(GroupByOperator gByOp, Mutable<ILogicalOperator> insertionRef,
            LogicalVariable filteredVar, LogicalVariable groupKeyVar, boolean isMax, String handle, int memoryLimit) {
        SelectOperator filter = new SelectOperator(new MutableObject<>(ConstantExpression.TRUE));
        filter.setSourceLocation(gByOp.getSourceLocation());
        filter.setExecutionMode(((AbstractLogicalOperator) insertionRef.getValue()).getExecutionMode());
        filter.getAnnotations().put("plaque-group-filter", true);
        filter.getAnnotations().put(PLAQUE_HANDLE, handle);
        filter.setPhysicalOperator(
                new PlaqueGroupFilterPOperator(filteredVar, groupKeyVar, isMax, handle, memoryLimit));
        return filter;
    }

    // ==================== DISTINCT Path ====================

    /**
     * Single-column DISTINCT. Inserts an observer below the DISTINCT that records each value and drops duplicates
     * before the sort, and (level >= 1) a filter above the scan that drops rows whose value is already recorded,
     * when there are joins in between.
     */
    private boolean handleDistinct(DistinctOperator distinctOp, IOptimizationContext context,
            PhysicalOptimizationConfig physConf) throws AlgebricksException {
        if (Boolean.TRUE.equals(distinctOp.getAnnotations().get(PLAQUE_DISTINCT))
                || distinctOp.getExpressions().size() != 1) {
            return false;
        }
        ILogicalExpression distinctExpr = distinctOp.getExpressions().get(0).getValue();
        if (distinctExpr.getExpressionTag() != LogicalExpressionTag.VARIABLE) {
            return false;
        }
        LogicalVariable[] keyVarOut = { ((VariableReferenceExpression) distinctExpr).getVariableReference() };
        Mutable<ILogicalOperator> observerRef = distinctObserverPosition(distinctOp, keyVarOut);
        LogicalVariable keyVar = keyVarOut[0];
        if (!variableProducedBelow(observerRef.getValue(), keyVar)) {
            return false;
        }

        String handle = "plaque-distinct-" + context.newVar();
        String kind = physConf.getPlaqueDistinctSet();
        // early sends: f = filter, j = joins, o = observer passes them on
        String flush = physConf.getPlaqueDistinctFlush();
        distinctOp.getAnnotations().put(PLAQUE_DISTINCT, true);
        SelectOperator observer = createPlaqueDistinctSelect(distinctOp, observerRef, keyVar, handle, kind, true,
                flush.contains("o"), physConf);
        context.computeAndSetTypeEnvironmentForOperator(observer);

        int level = physConf.getPlaqueDistinctLevel();
        List<ILogicalOperator> joins = new ArrayList<>();
        Mutable<ILogicalOperator> assignRef = findDistinctKeyAssign(observer.getInputs().get(0), keyVar, joins);
        if (assignRef != null) {
            // for PlaquePageFilterRule: the scan below supplies the column's range to the seen-set at every level
            // and may skip files and row groups (levels 2 and 3)
            observer.getAnnotations().put("plaque-distinct-var", keyVar);
            observer.getAnnotations().put("plaque-distinct-set", kind);
            observer.getAnnotations().put("plaque-distinct-level", level);
            observer.getAnnotations().put("plaque-distinct-notinmax", physConf.getPlaqueDistinctNotInMax());
            // directly under the observer a tuple filter would only repeat it
            if (level >= 1 && assignRef != observer.getInputs().get(0)) {
                SelectOperator filter = createPlaqueDistinctSelect(distinctOp, assignRef, keyVar, handle, kind, false,
                        flush.contains("f"), physConf);
                context.computeAndSetTypeEnvironmentForOperator(filter);
                // rows the filter keeps must reach the observer without waiting in the joins' result frames
                for (ILogicalOperator join : joins) {
                    join.getAnnotations().put(OperatorAnnotations.FLUSH_PROBE_OUTPUT, flush.contains("j"));
                }
            }
        }
        attachHelper(distinctOp, observer.getInputs().get(0), keyVar, PlaqueJoinHelperFactory.DISTINCT, handle, kind,
                physConf, context);
        context.computeAndSetTypeEnvironmentForOperator(distinctOp);
        return true;
    }

    /**
     * Observer position: as low as ASSIGN and PROJECT allow. SELECT DISTINCT x is a DISTINCT over the record
     * {"x": $v}; observing $v instead is equivalent and is the value the scan filter can test.
     *
     * @param keyVar in: the DISTINCT's variable; out: the variable to observe at the returned position
     */
    private Mutable<ILogicalOperator> distinctObserverPosition(DistinctOperator distinctOp, LogicalVariable[] keyVar) {
        Mutable<ILogicalOperator> observerRef = distinctOp.getInputs().get(0);
        while (true) {
            ILogicalOperator op = observerRef.getValue();
            if (op.getOperatorTag() == LogicalOperatorTag.ASSIGN) {
                AssignOperator assignOp = (AssignOperator) op;
                int idx = assignOp.getVariables().indexOf(keyVar[0]);
                if (idx >= 0) {
                    LogicalVariable fieldVar = singleFieldRecordVariable(assignOp.getExpressions().get(idx).getValue());
                    if (fieldVar == null) {
                        break;
                    }
                    keyVar[0] = fieldVar;
                }
            } else if (op.getOperatorTag() != LogicalOperatorTag.PROJECT) {
                break;
            }
            observerRef = op.getInputs().get(0);
        }
        return observerRef;
    }

    /** $v if expr is a record constructor with the single field {"name": $v}, else null. */
    private static LogicalVariable singleFieldRecordVariable(ILogicalExpression expr) {
        if (expr.getExpressionTag() != LogicalExpressionTag.FUNCTION_CALL) {
            return null;
        }
        AbstractFunctionCallExpression f = (AbstractFunctionCallExpression) expr;
        FunctionIdentifier fid = f.getFunctionIdentifier();
        if (!fid.equals(BuiltinFunctions.OPEN_RECORD_CONSTRUCTOR)
                && !fid.equals(BuiltinFunctions.CLOSED_RECORD_CONSTRUCTOR) || f.getArguments().size() != 2) {
            return null;
        }
        ILogicalExpression value = f.getArguments().get(1).getValue();
        return value.getExpressionTag() == LogicalExpressionTag.VARIABLE
                ? ((VariableReferenceExpression) value).getVariableReference() : null;
    }

    /**
     * The ASSIGN that defines keyVar, reached from startRef through row-wise operators and inner joins; null if any
     * other operator is on the way. Dropping a row there removes only join results that carry its value of keyVar.
     * Which join input is the probe is decided by later rules: on a build input the filter and the scan skipping are
     * correct but idle, because nothing is observed until that scan is over. The joins on the way are added to joins.
     */
    private Mutable<ILogicalOperator> findDistinctKeyAssign(Mutable<ILogicalOperator> startRef, LogicalVariable keyVar,
            List<ILogicalOperator> joins) throws AlgebricksException {
        Mutable<ILogicalOperator> ref = startRef;
        while (true) {
            ILogicalOperator op = ref.getValue();
            Mutable<ILogicalOperator> next = op.getInputs().isEmpty() ? null : op.getInputs().get(0);
            switch (op.getOperatorTag()) {
                case ASSIGN:
                    if (((AssignOperator) op).getVariables().contains(keyVar)) {
                        return ref;
                    }
                    break;
                case PROJECT:
                case EXCHANGE:
                case SELECT:
                    break;
                case INNERJOIN:
                    joins.add(op);
                    if (!variableProducedBelow(next.getValue(), keyVar)) {
                        next = op.getInputs().get(1);
                    }
                    break;
                default:
                    return null;
            }
            ref = next;
        }
    }

    /** Inserts the observer or the filter above the operator at insertionRef. */
    private SelectOperator createPlaqueDistinctSelect(AbstractLogicalOperator distinctOp,
            Mutable<ILogicalOperator> insertionRef, LogicalVariable keyVar, String handle, String kind,
            boolean observer, boolean flush, PhysicalOptimizationConfig physConf) {
        ILogicalOperator below = insertionRef.getValue();
        // The runtime does not evaluate the condition. It only has to mention keyVar, so that the optimizer sees the
        // variable as used here and keeps it as a column of its own, and it has to be true for every value in case a
        // rule acts on it: is-missing() and is-unknown() return a boolean, so the outer test of that boolean is false.
        // Observer and filter nest the two in opposite order so that they share no subexpression; otherwise
        // common-subexpression extraction computes it as a column and carries it through the join.
        FunctionIdentifier inner = observer ? BuiltinFunctions.IS_UNKNOWN : BuiltinFunctions.IS_MISSING;
        FunctionIdentifier outer = observer ? BuiltinFunctions.IS_MISSING : BuiltinFunctions.IS_UNKNOWN;
        ILogicalExpression innerCall = new ScalarFunctionCallExpression(BuiltinFunctions.getBuiltinFunctionInfo(inner),
                new MutableObject<>(new VariableReferenceExpression(keyVar)));
        ILogicalExpression outerCall = new ScalarFunctionCallExpression(BuiltinFunctions.getBuiltinFunctionInfo(outer),
                new MutableObject<>(innerCall));
        SelectOperator select = new SelectOperator(new MutableObject<>(new ScalarFunctionCallExpression(
                BuiltinFunctions.getBuiltinFunctionInfo(BuiltinFunctions.NOT), new MutableObject<>(outerCall))));
        select.setSourceLocation(distinctOp.getSourceLocation());
        select.setExecutionMode(((AbstractLogicalOperator) below).getExecutionMode());
        select.getAnnotations().put(PLAQUE_DISTINCT, true);
        select.getAnnotations().put(PLAQUE_HANDLE, handle);
        select.setPhysicalOperator(new PlaqueDistinctPOperator(keyVar, handle, kind, observer, flush,
                physConf.getPlaquePropagation(), physConf.getPlaquePropagationInterval()));
        select.getInputs().add(new MutableObject<>(below));
        insertionRef.setValue(select);
        return select;
    }
}
