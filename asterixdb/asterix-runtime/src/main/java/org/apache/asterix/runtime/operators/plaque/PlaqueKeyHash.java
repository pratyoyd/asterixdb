package org.apache.asterix.runtime.operators.plaque;

import org.apache.hyracks.data.std.primitive.DoublePointable;
import org.apache.hyracks.data.std.primitive.FloatPointable;
import org.apache.hyracks.data.std.primitive.IntegerPointable;
import org.apache.hyracks.data.std.primitive.LongPointable;
import org.apache.hyracks.data.std.primitive.ShortPointable;

/**
 * Hash of a serialized join key (type tag first) for the Bloom filter of a join's build keys. Two keys the join
 * treats as equal must hash alike whatever their type: every number hashes by its value as a double, which is how
 * the join compares numbers of different types; strings hash by their bytes. Other types are not supported: the caller must then
 * keep the row.
 */
public final class PlaqueKeyHash {

    // ATypeTag's serialized tags, as constants so that they can label a switch
    private static final byte TINYINT = 1;
    private static final byte SMALLINT = 2;
    private static final byte INTEGER = 3;
    private static final byte BIGINT = 4;
    private static final byte FLOAT = 11;
    private static final byte DOUBLE = 12;
    private static final byte STRING = 13;

    private PlaqueKeyHash() {
    }

    public static boolean supported(byte[] b, int start, int len) {
        if (len <= 0) {
            return false;
        }
        switch (b[start]) {
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case STRING:
                return true;
            default:
                return false;
        }
    }

    /** Only for a key that is {@link #supported}. */
    public static long hash(byte[] b, int start, int len) {
        switch (b[start]) {
            case TINYINT:
                return ofDouble(b[start + 1]);
            case SMALLINT:
                return ofDouble(ShortPointable.getShort(b, start + 1));
            case INTEGER:
                return ofDouble(IntegerPointable.getInteger(b, start + 1));
            case BIGINT:
                return ofDouble(LongPointable.getLong(b, start + 1));
            case FLOAT:
                return ofDouble(FloatPointable.getFloat(b, start + 1));
            case DOUBLE:
                return ofDouble(DoublePointable.getDouble(b, start + 1));
            default:
                long h = 1125899906842597L;
                for (int i = start + 1; i < start + len; i++) {
                    h = 31 * h + b[i];
                }
                return mix(h ^ 0x5bd1e9955bd1e995L);
        }
    }

    /**
     * The join compares numbers of different types as doubles, so that is what is hashed: a large BIGINT and the
     * double it rounds to are one key for the join and must be one key here. 0.0 and -0.0 are equal as well.
     */
    private static long ofDouble(double d) {
        return mix(Double.doubleToLongBits(d == 0.0 ? 0.0 : d));
    }

    /** The second of the two hashes a key sets in the filter. */
    public static long second(long h) {
        return mix(h + 0x9e3779b97f4a7c15L);
    }

    private static long mix(long k) {
        k ^= k >>> 33;
        k *= 0xff51afd7ed558ccdL;
        k ^= k >>> 33;
        k *= 0xc4ceb9fe1a85ec53L;
        k ^= k >>> 33;
        return k;
    }
}
