package org.apache.asterix.runtime.message;

import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.messaging.api.INcAddressedMessage;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;

/** CC to every NC: values of a PLAQUE DISTINCT seen-set that some node's observer has recorded. */
public class PlaqueDistinctBroadcastMessage implements INcAddressedMessage {
    private static final long serialVersionUID = 1L;

    private final JobId jobId;
    private final String handle;
    private final PlaqueDistinctState.Delta delta;

    public PlaqueDistinctBroadcastMessage(JobId jobId, String handle, PlaqueDistinctState.Delta delta) {
        this.jobId = jobId;
        this.handle = handle;
        this.delta = delta;
    }

    @Override
    public void handle(INcApplicationContext appCtx) throws HyracksDataException, InterruptedException {
        PlaqueThresholdRegistry.INSTANCE.mergeGlobalDistinct(jobId, handle, appCtx.getServiceContext().getNodeId(),
                delta);
    }

    @Override
    public String toString() {
        return "PlaqueDistinctBroadcastMessage[job=" + jobId + ",handle=" + handle + "," + delta + "]";
    }
}
