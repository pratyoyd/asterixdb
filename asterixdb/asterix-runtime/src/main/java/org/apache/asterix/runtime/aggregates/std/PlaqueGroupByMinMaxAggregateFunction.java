package org.apache.asterix.runtime.aggregates.std;

import org.apache.asterix.om.types.IAType;
import org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.api.context.IEvaluatorContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.exceptions.SourceLocation;
import org.apache.hyracks.dataflow.common.data.accessors.IFrameTupleReference;

/**
 * PLAQUE observer aggregate for GROUP BY MIN/MAX queries.
 * Extends SqlMinMaxAggregateFunction and offers each improvement of a group's MIN/MAX to the node's
 * PlaqueGroupThresholdState.
 *
 * Key design: saves the current tuple's group key bytes BEFORE calling super.step(),
 * so that when onMinMaxChanged() fires, the group key is available.
 */
public class PlaqueGroupByMinMaxAggregateFunction extends SqlMinMaxAggregateFunction {

    private final PlaqueGroupThresholdState groupThresholdState;
    private final int groupKeyColumnIndex;

    // Saved group key from current tuple (set before super.step(), read in onMinMaxChanged())
    private byte[] lastGroupKeyData;
    private int lastGroupKeyStart;
    private int lastGroupKeyLen;

    public PlaqueGroupByMinMaxAggregateFunction(IScalarEvaluatorFactory[] args, IEvaluatorContext context,
            boolean isMin, SourceLocation sourceLoc, IAType aggFieldType, PlaqueGroupThresholdState groupThresholdState,
            int groupKeyColumnIndex) throws HyracksDataException {
        super(args, context, isMin, Type.LOCAL, sourceLoc, aggFieldType);
        this.groupThresholdState = groupThresholdState;
        this.groupKeyColumnIndex = groupKeyColumnIndex;
    }

    @Override
    public void step(IFrameTupleReference tuple) throws HyracksDataException {
        // Save group key BEFORE super.step() so onMinMaxChanged() can access it
        lastGroupKeyData = tuple.getFieldData(groupKeyColumnIndex);
        lastGroupKeyStart = tuple.getFieldStart(groupKeyColumnIndex);
        lastGroupKeyLen = tuple.getFieldLength(groupKeyColumnIndex);
        super.step(tuple);
    }

    @Override
    protected void onMinMaxChanged() throws HyracksDataException {
        groupThresholdState.update(lastGroupKeyData, lastGroupKeyStart, lastGroupKeyLen, outputVal.getByteArray(),
                outputVal.getStartOffset(), outputVal.getLength());
    }
}
