package org.apache.asterix.algebra.operators.physical;

import java.util.List;

import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.operators.plaque.PlaqueLocalAggregateEvaluatorFactory;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.IHyracksJobBuilder;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.expressions.AggregateFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.IExpressionRuntimeProvider;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AggregateOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.IOperatorSchema;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AggregatePOperator;
import org.apache.hyracks.algebricks.core.jobgen.impl.JobGenContext;
import org.apache.hyracks.algebricks.core.jobgen.impl.JobGenHelper;
import org.apache.hyracks.algebricks.runtime.base.IAggregateEvaluatorFactory;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.algebricks.runtime.operators.aggreg.AggregateRuntimeFactory;
import org.apache.hyracks.api.dataflow.value.RecordDescriptor;

public class PlaqueAggregatePOperator extends AggregatePOperator {

    private final String handle;
    private final boolean isMax;
    private final boolean propagationEnabled;
    private final int propagationInterval;

    /** multi-MIN: per expression its handle, or null for a plain aggregate (a repeat); null for one MIN / MAX */
    private final String[] handles;
    private final boolean[] isMaxes;
    /** multi-MIN: the column each expression was found to aggregate, checked again at job generation */
    private final org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable[] handleVars;

    public PlaqueAggregatePOperator(String handle, boolean isMax, boolean propagationEnabled, int propagationInterval) {
        this.handle = handle;
        this.isMax = isMax;
        this.propagationEnabled = propagationEnabled;
        this.propagationInterval = propagationInterval;
        this.handles = null;
        this.isMaxes = null;
        this.handleVars = null;
    }

    /** One aggregate with several MIN / MAX, each learning its own best value under its own handle. */
    public PlaqueAggregatePOperator(String[] handles, boolean[] isMaxes,
            org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable[] handleVars, boolean propagationEnabled,
            int propagationInterval) {
        this.handle = null;
        this.isMax = false;
        this.handles = handles;
        this.isMaxes = isMaxes;
        this.handleVars = handleVars;
        this.propagationEnabled = propagationEnabled;
        this.propagationInterval = propagationInterval;
    }

    private boolean handlesFit(List<Mutable<ILogicalExpression>> expressions) {
        boolean fit = expressions.size() == handles.length;
        for (int i = 0; fit && i < handles.length; i++) {
            ILogicalExpression e = expressions.get(i).getValue();
            if (!(e instanceof AggregateFunctionCallExpression)) {
                fit = false;
                break;
            }
            AggregateFunctionCallExpression f = (AggregateFunctionCallExpression) e;
            FunctionIdentifier fid = f.getFunctionIdentifier();
            ILogicalExpression arg = f.getArguments().isEmpty() ? null : f.getArguments().get(0).getValue();
            fit = (isMaxes[i] ? fid.equals(BuiltinFunctions.LOCAL_SQL_MAX) : fid.equals(BuiltinFunctions.LOCAL_SQL_MIN))
                    && arg instanceof org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression
                    && ((org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression) arg)
                            .getVariableReference().equals(handleVars[i]);
        }
        if (!fit) {
            java.util.logging.Logger.getLogger(PlaqueAggregatePOperator.class.getName()).warning(
                    "PLAQUE_MULTI aggregate learns nothing: its expressions changed after the rewrite: " + expressions);
        }
        return fit;
    }

    @Override
    public void contributeRuntimeOperator(IHyracksJobBuilder builder, JobGenContext context, ILogicalOperator op,
            IOperatorSchema opSchema, IOperatorSchema[] inputSchemas, IOperatorSchema outerPlanSchema)
            throws AlgebricksException {

        AggregateOperator aggOp = (AggregateOperator) op;
        List<Mutable<ILogicalExpression>> expressions = aggOp.getExpressions();
        IAggregateEvaluatorFactory[] aggFactories = new IAggregateEvaluatorFactory[expressions.size()];

        IExpressionRuntimeProvider exprProvider = context.getExpressionRuntimeProvider();
        ILogicalOperator inputOp = aggOp.getInputs().get(0).getValue();
        // multi-MIN: if a rule changed the expressions since the handles were given out, a handle could learn from
        // another column than the one the checks judge by it; then no expression learns (every check then drops
        // only rows whose key has no build row, which is right whatever the aggregate)
        boolean learn = handles == null || handlesFit(expressions);

        for (int i = 0; i < aggFactories.length; i++) {
            AggregateFunctionCallExpression aggFun = (AggregateFunctionCallExpression) expressions.get(i).getValue();
            if (handles != null && (handles[i] == null || !learn)) {
                // multi-MIN: a repeat of an earlier expression, which learns for both
                aggFactories[i] = exprProvider.createAggregateFunctionFactory(aggFun,
                        context.getTypeEnvironment(inputOp), inputSchemas, context);
                continue;
            }
            if (handles == null && i > 0) {
                // the rule attaches only when every expression repeats the first (MIN(x), MIN(x)): the first one
                // learns the best value, the repeats are plain aggregates so the best value is not reported twice.
                // Any other aggregate here would see rows the filter removed, so it is refused, not computed.
                if (!aggFun.equals(expressions.get(0).getValue())) {
                    throw new AlgebricksException("PLAQUE aggregate " + handle + " has an expression that differs from "
                            + "its first one: " + aggFun);
                }
                aggFactories[i] = exprProvider.createAggregateFunctionFactory(aggFun,
                        context.getTypeEnvironment(inputOp), inputSchemas, context);
                continue;
            }

            FunctionIdentifier fid = aggFun.getFunctionIdentifier();
            boolean isMin = fid.equals(BuiltinFunctions.LOCAL_SQL_MIN);

            IScalarEvaluatorFactory[] scalarArgs = new IScalarEvaluatorFactory[aggFun.getArguments().size()];
            for (int j = 0; j < scalarArgs.length; j++) {
                scalarArgs[j] = exprProvider.createEvaluatorFactory(aggFun.getArguments().get(j).getValue(),
                        context.getTypeEnvironment(inputOp), inputSchemas, context);
            }

            IAType aggFieldType =
                    (IAType) context.getTypeEnvironment(inputOp).getType(aggFun.getArguments().get(0).getValue());

            aggFactories[i] = new PlaqueLocalAggregateEvaluatorFactory(scalarArgs, isMin, aggFun.getSourceLocation(),
                    aggFieldType, handles == null ? handle : handles[i], handles == null ? isMax : isMaxes[i],
                    propagationEnabled, propagationInterval);
        }

        AggregateRuntimeFactory runtime = new AggregateRuntimeFactory(aggFactories);
        RecordDescriptor recDesc = JobGenHelper.mkRecordDescriptor(context.getTypeEnvironment(op), opSchema, context);
        builder.contributeMicroOperator(aggOp, runtime, recDesc);
        ILogicalOperator src = aggOp.getInputs().get(0).getValue();
        builder.contributeGraphEdge(src, 0, aggOp, 0);
    }

    @Override
    public String toString() {
        if (handles != null) {
            return "PLAQUE_AGGREGATE(multi " + java.util.Arrays.toString(handles) + ")";
        }
        return "PLAQUE_AGGREGATE(" + (isMax ? "MAX" : "MIN") + ", " + handle + ")";
    }
}
