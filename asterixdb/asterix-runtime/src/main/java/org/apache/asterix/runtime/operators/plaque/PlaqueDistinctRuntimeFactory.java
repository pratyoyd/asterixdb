package org.apache.asterix.runtime.operators.plaque;

import java.nio.ByteBuffer;
import java.util.logging.Logger;

import org.apache.asterix.common.messaging.api.INCMessageBroker;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.message.PlaqueDistinctUpdateMessage;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntime;
import org.apache.hyracks.algebricks.runtime.base.IPushRuntimeFactory;
import org.apache.hyracks.algebricks.runtime.operators.base.AbstractOneInputOneOutputOneFramePushRuntime;
import org.apache.hyracks.api.application.INCServiceContext;
import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;

/**
 * The two row-level operators of the PLAQUE DISTINCT filter, which share one seen-set per job.
 * <ul>
 * <li>Observer (above the join, below the sort that feeds the DISTINCT): records each value and drops a row whose
 * value is already recorded. Every row it lets through reaches the DISTINCT, so a recorded value is in the answer.</li>
 * <li>Filter (above the scan): drops a row whose value is recorded. It never records.</li>
 * </ul>
 * NULL and MISSING are never recorded and always pass.
 */
public class PlaqueDistinctRuntimeFactory implements IPushRuntimeFactory {

    private static final long serialVersionUID = 1L;
    private static final Logger LOGGER = Logger.getLogger(PlaqueDistinctRuntimeFactory.class.getName());

    private final int columnIdx;
    private final String handle;
    private final String kind;
    private final boolean observer;
    private final boolean flush;
    private final boolean propagationEnabled;
    private final int propagationInterval;
    private final int[] projection;

    /**
     * @param flush filter: send what it kept after each input frame; observer: pass early sends on
     * @param propagationEnabled observer: send newly recorded values to the other nodes through the CC
     * @param propagationInterval observer: input rows between two such sends
     * @param projection the columns to output, or {@code null} for all input columns
     */
    public PlaqueDistinctRuntimeFactory(int columnIdx, String handle, String kind, boolean observer, boolean flush,
            boolean propagationEnabled, int propagationInterval, int[] projection) {
        this.columnIdx = columnIdx;
        this.handle = handle;
        this.kind = kind;
        this.observer = observer;
        this.flush = flush;
        this.propagationEnabled = propagationEnabled;
        this.propagationInterval = propagationInterval;
        this.projection = projection;
    }

    @Override
    public IPushRuntime[] createPushRuntime(IHyracksTaskContext ctx) throws HyracksDataException {
        return new IPushRuntime[] { new AbstractOneInputOneOutputOneFramePushRuntime() {
            private PlaqueDistinctState state;
            private JobId jobId;
            private String nodeId;
            private long total;
            private long dropped;
            private long framesIn;
            private long flushesIn;
            private long earlySends;
            private FrameCounter out;
            private INCMessageBroker broker;
            private long sinceSend;
            private long deltasSent;

            @Override
            public void open() throws HyracksDataException {
                initAccessAppendRef(ctx);
                jobId = ctx.getJobletContext().getJobId();
                nodeId = ctx.getJobletContext().getServiceContext().getNodeId();
                state = PlaqueThresholdRegistry.INSTANCE.getOrCreateDistinctState(jobId, handle, nodeId, kind);
                if (observer) {
                    state.observers.incrementAndGet();
                }
                if (observer && propagationEnabled) {
                    try {
                        broker = (INCMessageBroker) ((INCServiceContext) ctx.getJobletContext().getServiceContext())
                                .getMessageBroker();
                        state.trackNew();
                    } catch (ClassCastException e) {
                        // Test environment without AsterixDB messaging
                    }
                }
                out = new FrameCounter(writer);
                writer = out;
                super.open();
            }

            @Override
            public void nextFrame(ByteBuffer buffer) throws HyracksDataException {
                tAccess.reset(buffer);
                int nTuple = tAccess.getTupleCount();
                framesIn++;
                total += nTuple;
                // Dead keys of a join whose scan tests each row itself: the same test here would only repeat it.
                boolean test = observer || !state.testedInScan();
                for (int t = 0; t < nTuple; t++) {
                    tRef.reset(tAccess, t);
                    byte[] b = tRef.getFieldData(columnIdx);
                    int start = tRef.getFieldStart(columnIdx);
                    int len = tRef.getFieldLength(columnIdx);
                    boolean keep = len <= 0 || b[start] == ATypeTag.SERIALIZED_NULL_TYPE_TAG
                            || b[start] == ATypeTag.SERIALIZED_MISSING_TYPE_TAG
                            || b[start] == ATypeTag.SERIALIZED_SYSTEM_NULL_TYPE_TAG || !test
                            || (observer ? state.add(b, start, len) : !state.drops(b, start, len));
                    if (!keep) {
                        dropped++;
                    } else if (projection == null) {
                        appendTupleToFrame(t);
                    } else {
                        appendProjectionToFrame(t, projection);
                    }
                }
                // The filter passes on what it kept right away: a kept row may carry the last value the observer
                // has not seen, and the scan below cannot skip a file until the observer has it.
                if (!observer && flush && appender.getTupleCount() > 0) {
                    earlySends++;
                    appender.flush(writer);
                }
                sinceSend += nTuple;
                if (sinceSend >= propagationInterval) {
                    sinceSend = 0;
                    propagate();
                }
            }

            /** Sends the values recorded on this node since the last send to the CC, which passes them on. */
            private void propagate() {
                PlaqueDistinctState.Delta delta = broker == null ? null : state.takeDelta();
                if (delta == null) {
                    return;
                }
                try {
                    broker.sendMessageToPrimaryCC(new PlaqueDistinctUpdateMessage(jobId, handle, nodeId, delta));
                    deltasSent++;
                } catch (Exception e) {
                    // As for thresholds: a lost update costs filtering, not correctness
                }
            }

            @Override
            public void close() throws HyracksDataException {
                propagate();
                LOGGER.warning(String.format(
                        "PLAQUE_DISTINCT_%s_STATS [job=%s, handle=%s, task=%s] total=%d, dropped=%d, "
                                + "framesIn=%d, flushesIn=%d, framesOut=%d, earlySends=%d, flush=%b, deltasSent=%d, mergedDeltas=%d, mergedValues=%d, scanLeaves=%d, scanLeavesSkipped=%d, scanRowsDropped=%d, set=%s",
                        observer ? "OBSERVER" : "FILTER", jobId, handle, ctx.getTaskAttemptId(), total, dropped,
                        framesIn, flushesIn, out == null ? 0 : out.frames, earlySends, flush, deltasSent,
                        state.mergedDeltas.get(), state.mergedValues.get(), state.scanLeaves.sum(),
                        state.scanLeavesSkipped.sum(), state.scanRowsDropped.sum(), state));
                try {
                    super.close();
                } finally {
                    if (observer) {
                        PlaqueThresholdRegistry.INSTANCE.releaseDistinctState(jobId, handle, nodeId, state);
                    }
                }
            }

            @Override
            public void flush() throws HyracksDataException {
                // An early send arriving from below. The filter passes it on; the observer only when told to:
                // early sending exists to bring rows to the observer, and above it nothing waits for them.
                flushesIn++;
                if (!observer || flush) {
                    if (appender.getTupleCount() > 0) {
                        earlySends++;
                    }
                    appender.flush(writer);
                }
            }
        } };
    }

    /** Counts the frames an operator hands to the next one. */
    private static final class FrameCounter implements IFrameWriter {
        private final IFrameWriter writer;
        private long frames;

        FrameCounter(IFrameWriter writer) {
            this.writer = writer;
        }

        @Override
        public void open() throws HyracksDataException {
            writer.open();
        }

        @Override
        public void nextFrame(ByteBuffer buffer) throws HyracksDataException {
            frames++;
            writer.nextFrame(buffer);
        }

        @Override
        public void flush() throws HyracksDataException {
            writer.flush();
        }

        @Override
        public void fail() throws HyracksDataException {
            writer.fail();
        }

        @Override
        public void close() throws HyracksDataException {
            writer.close();
        }
    }

    @Override
    public String toString() {
        return "plaque-distinct-" + (observer ? "observer" : "filter") + " [col=" + columnIdx + ", set=" + kind + ", h="
                + handle + "]";
    }
}
