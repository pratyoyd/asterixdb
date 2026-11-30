package org.apache.hyracks.dataflow.std.join;

import org.apache.hyracks.api.comm.IFrameTupleAccessor;
import org.apache.hyracks.api.exceptions.HyracksDataException;

/**
 * Lets a query feature follow one partition of a hybrid hash join: the build rows as they are read, the probe rows
 * that are joined against the in-memory part of the build side, and the build rows held in memory. Build rows that
 * went to disk, and the probe rows written to disk for them, are joined later without the helper.
 */
public interface IHashJoinHelper {

    /** Every build row that enters the join, before it can go to disk. */
    void buildRow(IFrameTupleAccessor accessor, int tIndex) throws HyracksDataException;

    /** The build side has been read. @param anyOnDisk whether part of it is not held in memory */
    void buildDone(boolean anyOnDisk) throws HyracksDataException;

    /** Whether {@link #isDead} is to be asked for matching build rows. */
    boolean checksDead();

    /** Whether this in-memory build row can no longer change the answer; the join then leaves it out. */
    boolean isDead(IFrameTupleAccessor buildAccessor, int tIndex) throws HyracksDataException;

    /**
     * A probe row has been joined against the in-memory build rows.
     * @param matched whether any build row had its key
     */
    void joined(IFrameTupleAccessor probeAccessor, int tIndex, boolean matched) throws HyracksDataException;

    /** Whether the join should now show the helper all in-memory build rows, slot by slot of its hash table. */
    boolean wantsWalk();

    void walkSlotBegin();

    /** One build row of the current slot. All rows with one key are in one slot. */
    void walkRow(IFrameTupleAccessor buildAccessor, int tIndex) throws HyracksDataException;

    void walkSlotEnd() throws HyracksDataException;

    void walkDone();

    /** A probe input frame has been processed. */
    void frameDone() throws HyracksDataException;

    void close();
}
