package org.apache.asterix.runtime.message;

import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.messaging.api.INcAddressedMessage;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;

/**
 * CC to every other NC: something one copy of a join with a PLAQUE helper has to tell the scans of its probe side.
 * See {@link PlaqueHelperUpdateMessage}.
 */
public class PlaqueHelperBroadcastMessage implements INcAddressedMessage {
    private static final long serialVersionUID = 1L;

    private final JobId jobId;
    private final PlaqueHelperUpdateMessage update;

    public PlaqueHelperBroadcastMessage(JobId jobId, PlaqueHelperUpdateMessage update) {
        this.jobId = jobId;
        this.update = update;
    }

    @Override
    public void handle(INcApplicationContext appCtx) throws HyracksDataException, InterruptedException {
        update.apply(PlaqueThresholdRegistry.INSTANCE.distinctStateForMessage(jobId, update.handle,
                appCtx.getServiceContext().getNodeId(), update.setKind));
    }

    @Override
    public String toString() {
        return "PlaqueHelperBroadcastMessage[job=" + jobId + "," + update + "]";
    }
}
