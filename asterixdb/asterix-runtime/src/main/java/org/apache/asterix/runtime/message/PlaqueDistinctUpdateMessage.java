package org.apache.asterix.runtime.message;

import java.util.Set;

import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.messaging.api.ICCMessageBroker;
import org.apache.asterix.common.messaging.api.ICcAddressedMessage;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdCCState;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;

/**
 * NC to CC: values a PLAQUE DISTINCT observer has newly recorded. The CC passes those it has not seen yet on to every
 * node, as {@link PlaqueThresholdUpdateMessage} does for a threshold.
 */
public class PlaqueDistinctUpdateMessage implements ICcAddressedMessage {
    private static final long serialVersionUID = 1L;

    private final JobId jobId;
    private final String handle;
    private final String sender;
    private final PlaqueDistinctState.Delta delta;

    public PlaqueDistinctUpdateMessage(JobId jobId, String handle, String sender, PlaqueDistinctState.Delta delta) {
        this.jobId = jobId;
        this.handle = handle;
        this.sender = sender;
        this.delta = delta;
    }

    @Override
    public void handle(ICcApplicationContext appCtx) throws HyracksDataException, InterruptedException {
        try {
            PlaqueDistinctState.Delta fresh = PlaqueThresholdCCState.INSTANCE.updateDistinct(jobId, handle, delta);
            if (fresh != null) {
                ICCMessageBroker broker = (ICCMessageBroker) appCtx.getServiceContext().getMessageBroker();
                PlaqueDistinctBroadcastMessage broadcast = new PlaqueDistinctBroadcastMessage(jobId, handle, fresh);
                Set<String> nodes = appCtx.getClusterStateManager().getParticipantNodes();
                for (String nodeId : nodes) {
                    if (nodeId.equals(sender)) {
                        continue; // it recorded these values itself
                    }
                    try {
                        broker.sendApplicationMessageToNC(broadcast, nodeId);
                    } catch (Exception e) {
                        // Node may have left the cluster
                    }
                }
            }
        } catch (Exception e) {
            throw HyracksDataException.create(e);
        }
    }

    @Override
    public String toString() {
        return "PlaqueDistinctUpdateMessage[job=" + jobId + ",handle=" + handle + "," + delta + "]";
    }
}
