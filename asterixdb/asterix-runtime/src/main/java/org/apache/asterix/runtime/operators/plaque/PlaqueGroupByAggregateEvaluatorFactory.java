package org.apache.asterix.runtime.operators.plaque;

import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.aggregates.std.PlaqueGroupByMinMaxAggregateFunction;
import org.apache.hyracks.algebricks.runtime.base.IAggregateEvaluator;
import org.apache.hyracks.algebricks.runtime.base.IAggregateEvaluatorFactory;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.api.job.JobId;

/**
 * Factory for PLAQUE GROUP BY aggregate evaluator. Creates PlaqueGroupByMinMaxAggregateFunction
 * which tracks per-group thresholds in PlaqueGroupThresholdState. The bounds are not sent to other nodes: every
 * node sees a share of every group's rows and learns bounds from them.
 */
public class PlaqueGroupByAggregateEvaluatorFactory implements IAggregateEvaluatorFactory {

    private static final long serialVersionUID = 1L;

    private final IScalarEvaluatorFactory[] args;
    private final boolean isMin;
    private final SourceLocation sourceLoc;
    private final IAType aggFieldType;
    private final String handle;
    private final boolean isMax;
    private final int memoryLimit;
    private final int groupKeyColumnIndex;
    // the store of the last job this factory made an evaluator for: one evaluator is made per group, so the registry
    // is asked once per job rather than once per group
    private transient volatile Object[] cached;

    public PlaqueGroupByAggregateEvaluatorFactory(IScalarEvaluatorFactory[] args, boolean isMin,
            SourceLocation sourceLoc, IAType aggFieldType, String handle, boolean isMax, int memoryLimit,
            int groupKeyColumnIndex) {
        this.args = args;
        this.isMin = isMin;
        this.sourceLoc = sourceLoc;
        this.aggFieldType = aggFieldType;
        this.handle = handle;
        this.isMax = isMax;
        this.memoryLimit = memoryLimit;
        this.groupKeyColumnIndex = groupKeyColumnIndex;
    }

    @Override
    public IAggregateEvaluator createAggregateEvaluator(IEvaluatorContext ctx) throws HyracksDataException {
        JobId jobId = ctx.getTaskContext().getJobletContext().getJobId();
        Object[] c = cached;
        PlaqueGroupThresholdState state;
        if (c != null && c[0].equals(jobId)) {
            state = (PlaqueGroupThresholdState) c[1];
        } else {
            state = PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(jobId, handle, isMax, memoryLimit);
            cached = new Object[] { jobId, state };
        }
        return new PlaqueGroupByMinMaxAggregateFunction(args, ctx, isMin, sourceLoc, aggFieldType, state,
                groupKeyColumnIndex);
    }
}
