package org.apache.asterix.runtime.message;

import java.util.Set;

import org.apache.asterix.common.dataflow.ICcApplicationContext;
import org.apache.asterix.common.messaging.api.ICCMessageBroker;
import org.apache.asterix.common.messaging.api.ICcAddressedMessage;
import org.apache.asterix.runtime.operators.plaque.PlaqueDistinctState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdCCState;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

/**
 * NC to CC, passed on to every other NC: one copy of a join with a PLAQUE helper reports the Bloom filter of its
 * build keys, that all its build rows are dead, or that it has output a row without partner. The receiving node
 * records it on its set of dead join keys. Losing one costs filtering, not correctness.
 */
public class PlaqueHelperUpdateMessage implements ICcAddressedMessage {
    private static final long serialVersionUID = 1L;

    public static final int BLOOM = 0;
    public static final int DONE = 1;
    public static final int UNMATCHED = 2;
    public static final int KEYS = 3;

    private final JobId jobId;
    final String handle;
    final String setKind;
    private final String sender;
    private final int what;
    private final int part;
    private final int nParts;
    private final boolean gated;
    private final long[] bits;
    private final Roaring64NavigableMap keys;

    public PlaqueHelperUpdateMessage(JobId jobId, String handle, String setKind, String sender, int what, int part,
            int nParts, boolean gated, long[] bits) {
        this(jobId, handle, setKind, sender, what, part, nParts, gated, bits, null);
    }

    /** @param keys for KEYS: the build keys of the copy, or null if they are not all BIGINT */
    public PlaqueHelperUpdateMessage(JobId jobId, String handle, String setKind, String sender, int what, int part,
            int nParts, boolean gated, long[] bits, Roaring64NavigableMap keys) {
        this.jobId = jobId;
        this.handle = handle;
        this.setKind = setKind;
        this.sender = sender;
        this.what = what;
        this.part = part;
        this.nParts = nParts;
        this.gated = gated;
        this.bits = bits;
        this.keys = keys;
    }

    /** Records the report on a node's set of dead join keys; state is null once the query is over there. */
    public void apply(PlaqueDistinctState state) {
        if (state == null) {
            return;
        }
        switch (what) {
            case BLOOM:
                state.setBloomPart(part, nParts, bits, gated);
                break;
            case DONE:
                state.setPartDone(part, nParts, gated);
                break;
            case KEYS:
                state.setKeysPart(part, nParts, keys, gated);
                break;
            default:
                state.setUnmatchedSeen();
                break;
        }
    }

    @Override
    public void handle(ICcApplicationContext appCtx) throws HyracksDataException, InterruptedException {
        ICCMessageBroker broker = (ICCMessageBroker) appCtx.getServiceContext().getMessageBroker();
        PlaqueHelperBroadcastMessage broadcast = new PlaqueHelperBroadcastMessage(jobId, this);
        Set<String> nodes = appCtx.getClusterStateManager().getParticipantNodes();
        // a node that runs no operator of the job creates the set for this message and has nothing that drops it
        boolean running = PlaqueThresholdCCState.INSTANCE.atJobEnd(jobId, () -> {
            PlaqueHelperJobEndMessage end = new PlaqueHelperJobEndMessage(jobId);
            for (String nodeId : appCtx.getClusterStateManager().getParticipantNodes()) {
                try {
                    broker.sendApplicationMessageToNC(end, nodeId);
                } catch (Exception e) {
                    // Node may have left the cluster
                }
            }
        });
        if (!running) {
            return;
        }
        for (String nodeId : nodes) {
            if (nodeId.equals(sender)) {
                continue; // it recorded this itself
            }
            try {
                broker.sendApplicationMessageToNC(broadcast, nodeId);
            } catch (Exception e) {
                // Node may have left the cluster
            }
        }
    }

    @Override
    public String toString() {
        return "PlaqueHelperUpdateMessage[job=" + jobId + ",handle=" + handle + ",what=" + what + ",part=" + part + "/"
                + nParts + "]";
    }
}
