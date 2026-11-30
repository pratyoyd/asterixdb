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

import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.LongBinaryOperator;

import org.apache.asterix.dataflow.data.nontagged.comparators.ComparatorUtil;

/**
 * Best values of the groups whose keys are whole numbers in [base, base + size): slot i belongs to key base + i.
 * A bound is the normalized form of a value of one type (see {@link PlaqueGroupThresholdState#normalize}); a bit per
 * slot says whether it holds one. Writers do not lock: a bound only ever gets better, and a write that loses a race
 * leaves a weaker but real bound, which only filters less. The bound is written before its bit, and both are read
 * with volatile semantics, so a reader that sees the bit sees a written bound.
 * <p>
 * For the page and file tests by key range, blocks of 64 slots and super blocks of 64 blocks remember the weakest
 * bound in them (MAX: the lowest) once all their slots have one. A remembered value is the weakest of bounds read at
 * some moment, each a real value of its group, and is only ever replaced by a stronger one. So every group of the
 * block really has a value at least as good, and a page whose best value is not better cannot change any of them;
 * a stale value only lets fewer pages be skipped. A writer refreshes a block when the slot it improved held the
 * remembered value, and a refresh repeats until a second reading of the slots finds nothing stronger, so a write
 * that raced with the refresh is not left out for good.
 */
final class PlaqueGroupSlots {
    private static final LongBinaryOperator OR = (a, b) -> a | b;

    final long base;
    final int size;
    private final boolean isMax;
    private final boolean doubles;
    private final AtomicLongArray bounds;
    private final AtomicLongArray has;
    // block b holds slots [64b, 64b + 64); super block s holds blocks [64s, 64s + 64)
    private final AtomicLongArray blockWeakest;
    private final AtomicLongArray blockFull;
    private final AtomicLongArray superWeakest;
    private final AtomicLongArray superFull;

    PlaqueGroupSlots(long base, int size, boolean isMax, boolean doubles) {
        this.base = base;
        this.size = size;
        this.isMax = isMax;
        this.doubles = doubles;
        this.bounds = new AtomicLongArray(size);
        int blocks = (size + 63) >>> 6;
        int supers = (blocks + 63) >>> 6;
        this.has = new AtomicLongArray(blocks);
        this.blockWeakest = new AtomicLongArray(blocks);
        this.blockFull = new AtomicLongArray(supers);
        this.superWeakest = new AtomicLongArray(supers);
        this.superFull = new AtomicLongArray((supers + 63) >>> 6);
    }

    /** The slot of a key, or -1 if it lies outside the range. */
    int index(long key) {
        if (key < base) {
            return -1;
        }
        long offset = key - base;
        return offset >= 0 && offset < size ? (int) offset : -1;
    }

    boolean has(int i) {
        return (has.get(i >>> 6) & (1L << (i & 63))) != 0;
    }

    long bound(int i) {
        return bounds.get(i);
    }

    /** Whether {@code value} would change the MAX / MIN of a group whose best value is {@code bound}. */
    boolean better(long value, long bound) {
        int cmp =
                doubles ? ComparatorUtil.compareDoubles(Double.longBitsToDouble(value), Double.longBitsToDouble(bound))
                        : Long.compare(value, bound);
        return isMax ? cmp > 0 : cmp < 0;
    }

    /** Keeps {@code value} as the bound of slot i if the slot is empty or the value is better. */
    void offer(int i, long value) {
        while (true) {
            boolean set = has(i);
            long cur = bounds.get(i);
            if (set && !better(value, cur)) {
                return;
            }
            if (bounds.compareAndSet(i, cur, value)) {
                int b = i >>> 6;
                if (!set) {
                    has.accumulateAndGet(b, 1L << (i & 63), OR);
                    refreshBlock(b); // the block may now be full
                } else if (isSet(blockFull, b) && cur == blockWeakest.get(b)) {
                    refreshBlock(b); // the slot held the remembered weakest: it may have got better
                }
                return;
            }
        }
    }

    private static boolean isSet(AtomicLongArray bits, int i) {
        return (bits.get(i >>> 6) & (1L << (i & 63))) != 0;
    }

    /** The bits of word w that stand for existing entries, when there are n entries in all. */
    private static long mask(int w, int n) {
        int rest = n - (w << 6);
        return rest >= 64 ? -1L : (1L << rest) - 1;
    }

    private long weaker(long a, long b) {
        return better(a, b) ? b : a;
    }

    /** Keeps {@code v} as the remembered weakest of entry i unless the remembered one is already stronger. */
    private void raise(AtomicLongArray weakest, AtomicLongArray full, int i, long v) {
        if (!isSet(full, i)) {
            weakest.set(i, v);
            full.accumulateAndGet(i >>> 6, 1L << (i & 63), OR);
            return;
        }
        while (true) {
            long cur = weakest.get(i);
            if (!better(v, cur) || weakest.compareAndSet(i, cur, v)) {
                return;
            }
        }
    }

    private void refreshBlock(int b) {
        if (has.get(b) != mask(b, size)) {
            return; // some slot of the block has no bound yet
        }
        long w = blockScan(b);
        while (true) {
            raise(blockWeakest, blockFull, b, w);
            long again = blockScan(b);
            if (!better(again, w)) {
                break;
            }
            w = again;
        }
        refreshSuper(b >>> 6);
    }

    private void refreshSuper(int s) {
        int blocks = has.length();
        if (blockFull.get(s) != mask(s, blocks)) {
            return;
        }
        long w = superScan(s);
        while (true) {
            raise(superWeakest, superFull, s, w);
            long again = superScan(s);
            if (!better(again, w)) {
                return;
            }
            w = again;
        }
    }

    private long blockScan(int b) {
        int from = b << 6;
        int to = Math.min(from + 64, size);
        long w = bounds.get(from);
        for (int i = from + 1; i < to; i++) {
            w = weaker(w, bounds.get(i));
        }
        return w;
    }

    private long superScan(int s) {
        int from = s << 6;
        int to = Math.min(from + 64, has.length());
        long w = blockWeakest.get(from);
        for (int b = from + 1; b < to; b++) {
            w = weaker(w, blockWeakest.get(b));
        }
        return w;
    }

    /**
     * Whether the weakest bound over the slots lo..hi (inclusive, inside the range) is known: every slot has a bound.
     * If so it is written to {@code out[0]}; it is at most as strong as the true weakest bound.
     */
    boolean weakest(int lo, int hi, long[] out) {
        boolean any = false;
        long w = 0;
        int i = lo;
        while (i <= hi) {
            long v;
            int step;
            if ((i & 4095) == 0 && i + 4095 <= hi) {
                int s = i >>> 12;
                if (!isSet(superFull, s)) {
                    return false;
                }
                v = superWeakest.get(s);
                step = 4096;
            } else if ((i & 63) == 0 && i + 63 <= hi) {
                int b = i >>> 6;
                if (!isSet(blockFull, b)) {
                    return false;
                }
                v = blockWeakest.get(b);
                step = 64;
            } else {
                if (!has(i)) {
                    return false;
                }
                v = bounds.get(i);
                step = 1;
            }
            w = any ? weaker(w, v) : v;
            any = true;
            i += step;
        }
        out[0] = w;
        return any;
    }

    /** Copies every bound into {@code to}, whose range must contain this one. */
    void copyTo(PlaqueGroupSlots to) {
        int shift = (int) (base - to.base);
        for (int i = 0; i < size; i++) {
            if (has(i)) {
                to.offer(i + shift, bounds.get(i));
            }
        }
    }

    int count() {
        int n = 0;
        for (int w = 0; w < has.length(); w++) {
            n += Long.bitCount(has.get(w));
        }
        return n;
    }

    long bytes() {
        return 8L * size + 16L * has.length() + 8L * (blockFull.length() + superWeakest.length() + superFull.length());
    }
}
