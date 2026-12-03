/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.asterix.runtime.operators.plaque;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;

import org.apache.hyracks.util.string.UTF8StringUtil;

/**
 * {@link PlaqueGroupSlots} for string best values: slot i belongs to the whole-number key base + i and holds the
 * group's bound as a serialized string value (type tag, then the string), or null while the group has none. Strings
 * are ordered as AsterixDB orders them ({@link UTF8StringUtil#compareTo}).
 * <p>
 * Writers do not lock: a bound only ever gets better, and a stored array is never changed, so a reader sees either
 * the old bound or the new one, both real values of the group.
 * <p>
 * For the file test by key range, blocks of 64 slots and super blocks of 64 blocks remember the weakest bound in them
 * (MAX: the lowest) once all their slots have one, exactly as {@link PlaqueGroupSlots} does: a remembered bound is
 * one read from a slot at some moment and is only ever replaced by a stronger one, so every group of the block has a
 * value at least as good. A writer refreshes a block when the bound it replaced equalled the remembered one, and a
 * refresh repeats until a second reading of the slots finds nothing stronger.
 */
final class PlaqueGroupStringSlots {
    /** Counted per stored bound on top of its bytes: the array header and its slot's share of the summaries. */
    static final int BOUND_OVERHEAD = 16;

    final long base;
    final int size;
    private final boolean isMax;
    private final AtomicReferenceArray<byte[]> bounds;
    // block b holds slots [64b, 64b + 64); super block s holds blocks [64s, 64s + 64); null until all are bounded
    private final AtomicReferenceArray<byte[]> blockWeakest;
    private final AtomicReferenceArray<byte[]> superWeakest;
    private final LongAdder boundBytes = new LongAdder();

    PlaqueGroupStringSlots(long base, int size, boolean isMax) {
        this.base = base;
        this.size = size;
        this.isMax = isMax;
        this.bounds = new AtomicReferenceArray<>(size);
        int blocks = (size + 63) >>> 6;
        this.blockWeakest = new AtomicReferenceArray<>(blocks);
        this.superWeakest = new AtomicReferenceArray<>((blocks + 63) >>> 6);
    }

    /** The slot of a key, or -1 if it lies outside the range. */
    int index(long key) {
        if (key < base) {
            return -1;
        }
        long offset = key - base;
        return offset >= 0 && offset < size ? (int) offset : -1;
    }

    /** The bound of slot i as a serialized string value, or null if the group has none. */
    byte[] bound(int i) {
        return bounds.get(i);
    }

    /** Whether the serialized string at {@code value[start]} would change a MAX / MIN whose best value is bound. */
    boolean better(byte[] value, int start, byte[] bound) {
        int cmp = UTF8StringUtil.compareTo(value, start + 1, bound, 1);
        return isMax ? cmp > 0 : cmp < 0;
    }

    /** Keeps a copy of the serialized string as the bound of slot i if the slot is empty or the string is better. */
    void offer(int i, byte[] value, int start, int len) {
        offer(i, value, start, len, Long.MAX_VALUE);
    }

    /**
     * As {@link #offer(int, byte[], int, int)}, but a bound that needs more bytes than the slot holds now is refused
     * once the slots use {@code limit} bytes: the slot keeps what it has, which is still a real value of its group.
     * Returns false if the bound was refused.
     */
    boolean offer(int i, byte[] value, int start, int len, long limit) {
        byte[] copy = null;
        while (true) {
            byte[] cur = bounds.get(i);
            if (cur != null && !better(value, start, cur)) {
                return true;
            }
            int more = cur == null ? len + BOUND_OVERHEAD : len - cur.length;
            if (more > 0 && limit != Long.MAX_VALUE && bytes() + more > limit) {
                return false;
            }
            if (copy == null) {
                copy = Arrays.copyOfRange(value, start, start + len);
            }
            if (bounds.compareAndSet(i, cur, copy)) {
                boundBytes.add(cur == null ? len + BOUND_OVERHEAD : len - cur.length);
                int b = i >>> 6;
                byte[] remembered = blockWeakest.get(b);
                // the block may now be full, or the slot held a bound equal to the remembered weakest, which may
                // have got better. Equal strings, not the same array: two slots can hold equal bounds.
                if (cur == null || remembered != null && !better(cur, 0, remembered)) {
                    refreshBlock(b);
                }
                return true;
            }
        }
    }

    private byte[] weaker(byte[] a, byte[] b) {
        return better(a, 0, b) ? b : a;
    }

    /** Keeps {@code v} as the remembered weakest of entry i unless the remembered one is already stronger. */
    private void raise(AtomicReferenceArray<byte[]> weakest, int i, byte[] v) {
        while (true) {
            byte[] cur = weakest.get(i);
            if (cur != null && !better(v, 0, cur) || weakest.compareAndSet(i, cur, v)) {
                return;
            }
        }
    }

    private void refreshBlock(int b) {
        byte[] w = blockScan(b);
        if (w == null) {
            return; // some slot of the block has no bound yet
        }
        while (true) {
            raise(blockWeakest, b, w);
            byte[] again = blockScan(b);
            if (!better(again, 0, w)) {
                break;
            }
            w = again;
        }
        refreshSuper(b >>> 6);
    }

    private void refreshSuper(int s) {
        byte[] w = superScan(s);
        if (w == null) {
            return;
        }
        while (true) {
            raise(superWeakest, s, w);
            byte[] again = superScan(s);
            if (!better(again, 0, w)) {
                return;
            }
            w = again;
        }
    }

    /** The weakest bound of block b, or null if one of its slots has none. */
    private byte[] blockScan(int b) {
        return scan(bounds, b << 6, Math.min((b << 6) + 64, size));
    }

    /** The weakest remembered bound of the blocks of super block s, or null if one of them is not full. */
    private byte[] superScan(int s) {
        return scan(blockWeakest, s << 6, Math.min((s << 6) + 64, blockWeakest.length()));
    }

    private byte[] scan(AtomicReferenceArray<byte[]> a, int from, int to) {
        byte[] w = null;
        for (int i = from; i < to; i++) {
            byte[] v = a.get(i);
            if (v == null) {
                return null;
            }
            w = w == null ? v : weaker(w, v);
        }
        return w;
    }

    /**
     * The weakest bound over the slots lo..hi (inclusive, inside the range) as a serialized string value, or null if
     * some slot has no bound. It is at most as strong as the true weakest bound.
     */
    byte[] weakest(int lo, int hi) {
        byte[] w = null;
        int i = lo;
        while (i <= hi) {
            byte[] v;
            int step;
            if ((i & 4095) == 0 && i + 4095 <= hi) {
                v = superWeakest.get(i >>> 12);
                step = 4096;
            } else if ((i & 63) == 0 && i + 63 <= hi) {
                v = blockWeakest.get(i >>> 6);
                step = 64;
            } else {
                v = bounds.get(i);
                step = 1;
            }
            if (v == null) {
                return null;
            }
            w = w == null ? v : weaker(w, v);
            i += step;
        }
        return w;
    }

    /** Copies every bound into {@code to}, whose range must contain this one. */
    void copyTo(PlaqueGroupStringSlots to) {
        int shift = (int) (base - to.base);
        for (int i = 0; i < size; i++) {
            byte[] v = bounds.get(i);
            if (v != null) {
                to.offer(i + shift, v, 0, v.length);
            }
        }
    }

    int count() {
        int n = 0;
        for (int i = 0; i < size; i++) {
            if (bounds.get(i) != null) {
                n++;
            }
        }
        return n;
    }

    /** Bytes used: a reference per slot and per summary entry, and the stored bounds. */
    long bytes() {
        return 8L * (size + blockWeakest.length() + superWeakest.length()) + boundBytes.sum();
    }
}
