package org.apache.asterix.runtime.operators.plaque;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

import org.apache.hyracks.api.job.JobId;

public final class PlaqueThresholdRegistry {

    private static final Logger LOGGER = Logger.getLogger(PlaqueThresholdRegistry.class.getName());

    public static final PlaqueThresholdRegistry INSTANCE = new PlaqueThresholdRegistry();

    private final ConcurrentHashMap<String, PlaqueThresholdState> states = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PlaqueBuildSideMinState> buildSideStates = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PlaqueGroupThresholdState> groupStates = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, PlaqueDistinctState> distinctStates = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Integer> openFilters = new ConcurrentHashMap<>();
    private final java.util.Set<String> retiredDistinctStates = ConcurrentHashMap.newKeySet();
    private final java.util.Set<String> retiredGroupStates = ConcurrentHashMap.newKeySet();

    private PlaqueThresholdRegistry() {
    }

    public PlaqueThresholdState getOrCreate(JobId jobId, String handle, boolean isMax) {
        return getOrCreate(jobId, handle, isMax, false);
    }

    public PlaqueThresholdState getOrCreate(JobId jobId, String handle, boolean isMax, boolean strictComparison) {
        String key = makeKey(jobId, handle);
        return states.computeIfAbsent(key, k -> new PlaqueThresholdState(isMax, strictComparison));
    }

    public PlaqueThresholdState get(JobId jobId, String handle) {
        return states.get(makeKey(jobId, handle));
    }

    public PlaqueBuildSideMinState getOrCreateBuildSideMinState(JobId jobId, String handle, int numPartitions,
            boolean trackMin) {
        String key = makeKey(jobId, handle);
        return buildSideStates.computeIfAbsent(key, k -> new PlaqueBuildSideMinState(numPartitions, trackMin));
    }

    public PlaqueBuildSideMinState getBuildSideMinState(JobId jobId, String handle) {
        return buildSideStates.get(makeKey(jobId, handle));
    }

    /**
     * The node's group-bound store of a query; {@code memoryLimit} 0 or less if the caller does not know it. Once the
     * node's store of the query has been dropped, a caller that comes later (a group aggregated after the last row
     * filter closed) gets a store that keeps nothing, so the dropped store is not created again and never freed.
     */
    public PlaqueGroupThresholdState getOrCreateGroupState(JobId jobId, String handle, boolean isMax,
            long memoryLimit) {
        String key = makeKey(jobId, handle);
        PlaqueGroupThresholdState state = groupStates.get(key);
        if (state == null) {
            if (retiredGroupStates.contains(key)) {
                return PlaqueGroupThresholdState.discarding(isMax);
            }
            state = groupStates.computeIfAbsent(key, k -> new PlaqueGroupThresholdState(isMax));
        }
        state.setMemoryLimit(memoryLimit);
        return state;
    }

    public PlaqueGroupThresholdState getGroupState(JobId jobId, String handle) {
        return groupStates.get(makeKey(jobId, handle));
    }

    public void mergeGlobalGroup(JobId jobId, String handle, byte[] groupKey, int gLen, byte[] thresholdBytes, int tLen,
            boolean isMax) throws org.apache.hyracks.api.exceptions.HyracksDataException {
        PlaqueGroupThresholdState state = getOrCreateGroupState(jobId, handle, isMax, 0);
        state.update(groupKey, 0, gLen, thresholdBytes, 0, tLen);
    }

    /**
     * The seen-set of one node. Nodes do not share it, also when several run in one JVM: values recorded on other
     * nodes arrive through {@link #mergeGlobalDistinct} only.
     */
    public PlaqueDistinctState getOrCreateDistinctState(JobId jobId, String handle, String nodeId, String kind) {
        return distinctStates.computeIfAbsent(makeKey(jobId, handle) + ":" + nodeId,
                k -> PlaqueDistinctState.create(kind));
    }

    /** Called by an observer at close. Drops the node's seen-set once its last observer has closed. */
    public void releaseDistinctState(JobId jobId, String handle, String nodeId, PlaqueDistinctState state) {
        if (state.observers.decrementAndGet() == 0) {
            String key = makeKey(jobId, handle) + ":" + nodeId;
            if (retiredDistinctStates.size() > 10000) {
                retiredDistinctStates.clear();
            }
            retiredDistinctStates.add(key);
            distinctStates.remove(key, state);
        }
    }

    /**
     * The node's set for a message from another node that must not be lost if it arrives before the node's own
     * operators have opened: created if it is not there yet. Null once the node's last observer has closed, so that
     * a late message does not bring the set back for good.
     */
    public PlaqueDistinctState distinctStateForMessage(JobId jobId, String handle, String nodeId, String kind) {
        String key = makeKey(jobId, handle) + ":" + nodeId;
        synchronized (endedJobs) {
            if (endedJobs.contains(jobId.toString())) {
                return null;
            }
        }
        return retiredDistinctStates.contains(key) ? null
                : distinctStates.computeIfAbsent(key, k -> PlaqueDistinctState.create(kind));
    }

    /** Values the observers of other nodes have passed; ignored once the job's state is gone. */
    public void mergeGlobalDistinct(JobId jobId, String handle, String nodeId, PlaqueDistinctState.Delta delta) {
        PlaqueDistinctState state = distinctStates.get(makeKey(jobId, handle) + ":" + nodeId);
        if (state != null) {
            state.merge(delta);
        }
    }

    /** Called by a PLAQUE tuple filter when it opens; see {@link #releaseFilter}. */
    public void openFilter(JobId jobId) {
        openFilters.merge(jobId.toString(), 1, Integer::sum);
    }

    /**
     * Called by a PLAQUE tuple filter when it closes. The job's state is dropped once its last tuple filter on this
     * process has closed: scans of other partitions may still be reading it.
     */
    public void releaseFilter(JobId jobId) {
        if (openFilters.compute(jobId.toString(), (k, n) -> n == null || n <= 1 ? null : n - 1) == null) {
            removeJob(jobId);
        }
    }

    private final java.util.ArrayDeque<String> endedJobs = new java.util.ArrayDeque<>();

    /** The cluster controller's word that the job is over: its state is dropped and no message brings it back. */
    public void endJob(JobId jobId) {
        synchronized (endedJobs) {
            if (endedJobs.size() == 1024) {
                endedJobs.removeFirst();
            }
            endedJobs.addLast(jobId.toString());
        }
        removeJob(jobId);
    }

    public void removeJob(JobId jobId) {
        String prefix = jobId.toString() + ":";
        distinctStates.entrySet().removeIf(e -> e.getKey().startsWith(prefix));
        states.entrySet().removeIf(e -> e.getKey().startsWith(prefix));
        buildSideStates.entrySet().removeIf(e -> e.getKey().startsWith(prefix));
        for (Map.Entry<String, PlaqueGroupThresholdState> e : groupStates.entrySet()) {
            if (e.getKey().startsWith(prefix) && groupStates.remove(e.getKey(), e.getValue())) {
                if (retiredGroupStates.size() > 10000) {
                    retiredGroupStates.clear();
                }
                retiredGroupStates.add(e.getKey());
                LOGGER.warning("PLAQUE_GROUP_STORE_STATS [" + e.getKey() + "] " + e.getValue().statsLine());
            }
        }
    }

    public void mergeGlobal(JobId jobId, String handle, byte[] thresholdBytes, int len, boolean isMax)
            throws org.apache.hyracks.api.exceptions.HyracksDataException {
        PlaqueThresholdState state = getOrCreate(jobId, handle, isMax);
        state.mergeGlobal(thresholdBytes, 0, len);
    }

    private static String makeKey(JobId jobId, String handle) {
        return jobId.toString() + ":" + handle;
    }
}
