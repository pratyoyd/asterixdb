package org.apache.asterix.algebra.operators.physical;

import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctRuntimeFactory;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.IHyracksJobBuilder;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.base.PhysicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.IOperatorSchema;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SelectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AbstractPhysicalOperator;
import org.apache.hyracks.algebricks.core.algebra.properties.IPhysicalPropertiesVector;
import org.apache.hyracks.algebricks.core.algebra.properties.PhysicalRequirements;
import org.apache.hyracks.algebricks.core.jobgen.impl.JobGenContext;
import org.apache.hyracks.algebricks.core.jobgen.impl.JobGenHelper;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.operators.std.StreamProjectRuntimeFactory;
import org.apache.hyracks.api.dataflow.value.RecordDescriptor;

/**
 * Physical operator of the PLAQUE DISTINCT observer and of its tuple filter; see
 * {@link PlaqueDistinctRuntimeFactory}.
 */
public class PlaqueDistinctPOperator extends AbstractPhysicalOperator {

    private final LogicalVariable keyVar;
    private final String handle;
    private final String kind;
    private final boolean observer;
    private final boolean flush;
    private final boolean propagationEnabled;
    private final int propagationInterval;

    /**
     * @param flush filter: send what it kept after each frame; observer: pass early sends on
     * @param propagationEnabled observer: send newly recorded values to the other nodes through the CC
     * @param propagationInterval observer: input rows between two such sends
     */
    public PlaqueDistinctPOperator(LogicalVariable keyVar, String handle, String kind, boolean observer, boolean flush,
            boolean propagationEnabled, int propagationInterval) {
        this.keyVar = keyVar;
        this.handle = handle;
        this.kind = kind;
        this.observer = observer;
        this.flush = flush;
        this.propagationEnabled = propagationEnabled;
        this.propagationInterval = propagationInterval;
    }

    @Override
    public PhysicalOperatorTag getOperatorTag() {
        return observer ? PhysicalOperatorTag.PLAQUE_DISTINCT_OBSERVER : PhysicalOperatorTag.PLAQUE_DISTINCT_FILTER;
    }

    @Override
    public boolean isMicroOperator() {
        return true;
    }

    @Override
    public void computeDeliveredProperties(ILogicalOperator op, IOptimizationContext context) {
        ILogicalOperator child = op.getInputs().get(0).getValue();
        deliveredProperties = ((AbstractLogicalOperator) child).getDeliveredPhysicalProperties();
    }

    @Override
    public PhysicalRequirements getRequiredPropertiesForChildren(ILogicalOperator op,
            IPhysicalPropertiesVector reqdByParent, IOptimizationContext context) {
        return emptyUnaryRequirements();
    }

    @Override
    public void contributeRuntimeOperator(IHyracksJobBuilder builder, JobGenContext context, ILogicalOperator op,
            IOperatorSchema opSchema, IOperatorSchema[] inputSchemas, IOperatorSchema outerPlanSchema)
            throws AlgebricksException {
        int columnIdx = inputSchemas[0].findVariable(keyVar);
        // a later rule may have pushed a projection into this SELECT; the runtime then has to apply it
        SelectOperator select = (SelectOperator) op;
        int[] projection = select.isProjectPushed()
                ? JobGenHelper.projectVariables(inputSchemas[0], select.getProjectVariables()) : null;
        // the variable is missing when a CBO sampling query has cloned and reshaped the plan: pass rows through
        IPushRuntimeFactory runtime = columnIdx < 0
                ? new StreamProjectRuntimeFactory(
                        projection != null ? projection : JobGenHelper.projectAllVariables(inputSchemas[0]))
                : new PlaqueDistinctRuntimeFactory(columnIdx, handle, kind, observer, flush, propagationEnabled,
                        propagationInterval, projection);
        RecordDescriptor recDesc = JobGenHelper.mkRecordDescriptor(context.getTypeEnvironment(op), opSchema, context);
        builder.contributeMicroOperator(op, runtime, recDesc);
        builder.contributeGraphEdge(op.getInputs().get(0).getValue(), 0, op, 0);
    }

    @Override
    public boolean expensiveThanMaterialization() {
        return false;
    }

    @Override
    public String toString() {
        return getOperatorTag() + "(" + keyVar + ", " + kind + ", " + handle + ")";
    }
}
