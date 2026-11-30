package org.apache.hyracks.dataflow.std.join;

import static org.junit.Assert.assertEquals;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.hyracks.api.comm.IFrameTupleAccessor;
import org.apache.hyracks.api.comm.IFrameWriter;
import org.apache.hyracks.api.comm.VSizeFrame;
import org.apache.hyracks.api.context.IHyracksFrameMgrContext;
import org.apache.hyracks.api.dataflow.value.IMissingWriter;
import org.apache.hyracks.api.dataflow.value.ISerializerDeserializer;
import org.apache.hyracks.api.dataflow.value.ITuplePartitionComputer;
import org.apache.hyracks.api.dataflow.value.RecordDescriptor;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.control.nc.resources.memory.FrameManager;
import org.apache.hyracks.data.std.primitive.IntegerPointable;
import org.apache.hyracks.dataflow.common.comm.io.ArrayTupleBuilder;
import org.apache.hyracks.dataflow.common.comm.io.FrameTupleAccessor;
import org.apache.hyracks.dataflow.common.comm.io.FrameTupleAppender;
import org.apache.hyracks.dataflow.common.data.marshalling.IntegerSerializerDeserializer;
import org.apache.hyracks.dataflow.std.buffermanager.DeallocatableFramePool;
import org.apache.hyracks.dataflow.std.buffermanager.FramePoolBackedFrameBufferManager;
import org.apache.hyracks.dataflow.std.buffermanager.ISimpleFrameBufferManager;
import org.apache.hyracks.dataflow.std.structures.SerializableHashTable;
import org.junit.Test;

/** What an {@link IHashJoinHelper} sees of an in-memory hash join and what its answers do to the join's output. */
public class InMemoryHashJoinHelperTest {

    private static final RecordDescriptor TWO_INTS = new RecordDescriptor(new ISerializerDeserializer[] {
            IntegerSerializerDeserializer.INSTANCE, IntegerSerializerDeserializer.INSTANCE });

    private final IHyracksFrameMgrContext ctx = new FrameManager(4096);

    private static int field(IFrameTupleAccessor acc, int t, int f) {
        return IntegerPointable.getInteger(acc.getBuffer().array(), acc.getAbsoluteFieldStartOffset(t, f));
    }

    private ByteBuffer frame(int[][] rows) throws HyracksDataException {
        FrameTupleAppender appender = new FrameTupleAppender(new VSizeFrame(ctx));
        ArrayTupleBuilder tb = new ArrayTupleBuilder(2);
        for (int[] row : rows) {
            tb.reset();
            tb.addField(IntegerSerializerDeserializer.INSTANCE, row[0]);
            tb.addField(IntegerSerializerDeserializer.INSTANCE, row[1]);
            appender.append(tb.getFieldEndOffsets(), tb.getByteArray(), 0, tb.getSize());
        }
        return appender.getBuffer();
    }

    /** Records every call; build rows whose second column is below deadBelow are dead. */
    private static final class Recorder implements IHashJoinHelper {
        final List<String> calls = new ArrayList<>();
        int deadBelow = Integer.MIN_VALUE;
        boolean walkNext;

        @Override
        public void buildRow(IFrameTupleAccessor accessor, int tIndex) {
        }

        @Override
        public void buildDone(boolean anyOnDisk) {
        }

        @Override
        public boolean checksDead() {
            return true;
        }

        @Override
        public boolean isDead(IFrameTupleAccessor acc, int t) {
            return field(acc, t, 1) < deadBelow;
        }

        @Override
        public void joined(IFrameTupleAccessor acc, int t, boolean matched) {
            calls.add("joined " + field(acc, t, 0) + " " + matched);
        }

        @Override
        public boolean wantsWalk() {
            boolean w = walkNext;
            walkNext = false;
            return w;
        }

        @Override
        public void walkSlotBegin() {
            calls.add("slot");
        }

        @Override
        public void walkRow(IFrameTupleAccessor acc, int t) {
            calls.add("row " + field(acc, t, 0) + " " + field(acc, t, 1));
        }

        @Override
        public void walkSlotEnd() {
            calls.add("end");
        }

        @Override
        public void walkDone() {
            calls.add("walked");
        }

        @Override
        public void frameDone() {
        }

        @Override
        public void close() {
        }
    }

    /** Joins probe rows (key, x) with build rows (key, a) on the key; returns the result rows as "key x key a". */
    private List<String> join(int[][] build, int[][] probe, boolean leftOuter, Recorder helper)
            throws HyracksDataException {
        ISimpleFrameBufferManager bufferManager =
                new FramePoolBackedFrameBufferManager(new DeallocatableFramePool(ctx, ctx.getInitialFrameSize() * 64));
        ITuplePartitionComputer byKey = (acc, t, n) -> Math.floorMod(field(acc, t, 0), n);
        IMissingWriter missing = out -> {
            try {
                out.writeInt(-1);
            } catch (java.io.IOException e) {
                throw HyracksDataException.create(e);
            }
        };
        InMemoryHashJoin joiner =
                new InMemoryHashJoin(ctx, new FrameTupleAccessor(TWO_INTS), byKey, new FrameTupleAccessor(TWO_INTS),
                        TWO_INTS, byKey, leftOuter, leftOuter ? new IMissingWriter[] { missing, missing } : null,
                        new SerializableHashTable(7, ctx, bufferManager), bufferManager);
        joiner.setComparator((outer, o, inner, i) -> Integer.compare(field(outer, o, 0), field(inner, i, 0)));
        joiner.build(frame(build));
        joiner.setHelper(helper);
        List<String> out = new ArrayList<>();
        RecordDescriptor four = new RecordDescriptor(new ISerializerDeserializer[] {
                IntegerSerializerDeserializer.INSTANCE, IntegerSerializerDeserializer.INSTANCE,
                IntegerSerializerDeserializer.INSTANCE, IntegerSerializerDeserializer.INSTANCE });
        IFrameWriter writer = new IFrameWriter() {
            @Override
            public void open() {
            }

            @Override
            public void nextFrame(ByteBuffer buffer) {
                FrameTupleAccessor acc = new FrameTupleAccessor(four);
                acc.reset(buffer);
                for (int t = 0; t < acc.getTupleCount(); t++) {
                    out.add(field(acc, t, 0) + " " + field(acc, t, 1) + " " + field(acc, t, 2) + " "
                            + field(acc, t, 3));
                }
            }

            @Override
            public void fail() {
            }

            @Override
            public void close() {
            }
        };
        joiner.join(frame(probe), writer);
        joiner.completeJoin(writer);
        return out;
    }

    @Test
    public void deadBuildRowsAreLeftOut() throws Exception {
        Recorder helper = new Recorder();
        helper.deadBelow = 50;
        List<String> out = join(new int[][] { { 7, 30 }, { 7, 90 }, { 9, 40 } }, new int[][] { { 7, 1 }, { 9, 2 } },
                false, helper);
        assertEquals(List.of("7 1 7 90"), out);
        assertEquals(List.of("joined 7 true", "joined 9 true"), helper.calls);
    }

    @Test
    public void withoutHelperNothingChanges() throws Exception {
        List<String> out = join(new int[][] { { 7, 30 }, { 9, 40 } }, new int[][] { { 7, 1 }, { 5, 2 } }, false, null);
        assertEquals(List.of("7 1 7 30"), out);
    }

    /** A probe row whose matches are all dead must not turn into a row without partner. */
    @Test
    public void leftOuterRowWithOnlyDeadMatchesGivesNothing() throws Exception {
        Recorder helper = new Recorder();
        helper.deadBelow = 50;
        List<String> out = join(new int[][] { { 9, 40 } }, new int[][] { { 9, 2 }, { 5, 3 } }, true, helper);
        assertEquals(List.of("5 3 -1 -1"), out);
        assertEquals(List.of("joined 9 true", "joined 5 false"), helper.calls);
    }

    /** A walk shows every build row once, with all rows of one key inside one slot. */
    @Test
    public void walkShowsRowsOfOneKeyInOneSlot() throws Exception {
        Recorder helper = new Recorder();
        helper.walkNext = true;
        join(new int[][] { { 7, 30 }, { 9, 40 }, { 7, 90 } }, new int[][] { { 5, 0 } }, false, helper);
        assertEquals("joined 5 false", helper.calls.get(0));
        assertEquals("walked", helper.calls.get(helper.calls.size() - 1));
        List<String> rows = new ArrayList<>();
        String sevens = "";
        for (String c : helper.calls) {
            if (c.startsWith("row")) {
                rows.add(c);
            }
            if (c.equals("slot")) {
                sevens = "";
            } else if (c.startsWith("row 7")) {
                sevens += "x";
            } else if (c.equals("end") && !sevens.isEmpty()) {
                assertEquals("xx", sevens);
            }
        }
        rows.sort(null);
        assertEquals(List.of("row 7 30", "row 7 90", "row 9 40"), rows);
    }
}
