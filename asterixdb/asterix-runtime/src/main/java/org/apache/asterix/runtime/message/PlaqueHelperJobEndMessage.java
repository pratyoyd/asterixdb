package org.apache.asterix.runtime.message;

import org.apache.asterix.common.api.INcApplicationContext;
import org.apache.asterix.common.messaging.api.INcAddressedMessage;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;

/**
 * CC to every NC when a job that sent {@link PlaqueHelperUpdateMessage}s ends: such a message makes a node create
 * the job's set of dead join keys, also a node that runs no operator of the job and so would never drop it.
 */
public class PlaqueHelperJobEndMessage implements INcAddressedMessage {
    private static final long serialVersionUID = 1L;

    private final JobId jobId;

    public PlaqueHelperJobEndMessage(JobId jobId) {
        this.jobId = jobId;
    }

    @Override
    public void handle(INcApplicationContext appCtx) throws HyracksDataException, InterruptedException {
        PlaqueThresholdRegistry.INSTANCE.endJob(jobId);
    }

    @Override
    public String toString() {
        return "PlaqueHelperJobEndMessage[job=" + jobId + "]";
    }
}
