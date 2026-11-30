package org.apache.asterix.runtime.operators.plaque;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.Assert;
import org.junit.Test;

public class PlaqueKeyHashTest {

    static byte[] tagged(int tag, byte[] body) {
        return ByteBuffer.allocate(1 + body.length).put((byte) tag).put(body).array();
    }

    static byte[] bigint(long v) {
        return tagged(4, ByteBuffer.allocate(8).putLong(v).array());
    }

    static byte[] string(String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        return tagged(13, ByteBuffer.allocate(1 + utf8.length).put((byte) utf8.length).put(utf8).array());
    }

    private static long hash(byte[] b) {
        Assert.assertTrue(PlaqueKeyHash.supported(b, 0, b.length));
        return PlaqueKeyHash.hash(b, 0, b.length);
    }

    /** The join treats 5 of any numeric type as one key, so all of them must set the same bits. */
    @Test
    public void equalNumbersOfDifferentTypesHashAlike() {
        long h = hash(bigint(5));
        Assert.assertEquals(h, hash(tagged(1, new byte[] { 5 })));
        Assert.assertEquals(h, hash(tagged(2, ByteBuffer.allocate(2).putShort((short) 5).array())));
        Assert.assertEquals(h, hash(tagged(3, ByteBuffer.allocate(4).putInt(5).array())));
        Assert.assertEquals(h, hash(tagged(11, ByteBuffer.allocate(4).putFloat(5f).array())));
        Assert.assertEquals(h, hash(tagged(12, ByteBuffer.allocate(8).putDouble(5.0).array())));
        Assert.assertNotEquals(h, hash(bigint(6)));
        Assert.assertNotEquals(h, hash(tagged(12, ByteBuffer.allocate(8).putDouble(5.5).array())));
    }

    /**
     * Above 2^53 a double cannot hold every integer. The join compares a BIGINT with a DOUBLE as doubles, so
     * 2^53 + 1 and 2^53 as a double are one key for it; a filter that hashed them apart would drop a needed row.
     */
    @Test
    public void largeIntegerAndTheDoubleItRoundsToHashAlike() {
        long big = (1L << 53) + 1;
        Assert.assertEquals(hash(tagged(12, ByteBuffer.allocate(8).putDouble((double) (1L << 53)).array())),
                hash(bigint(big)));
        Assert.assertEquals(hash(tagged(12, ByteBuffer.allocate(8).putDouble(9.2e18).array())),
                hash(bigint((long) 9.2e18)));
        Assert.assertEquals(hash(tagged(12, ByteBuffer.allocate(8).putDouble(-0.0).array())), hash(bigint(0)));
    }

    @Test
    public void stringsHashByContent() {
        Assert.assertEquals(hash(string("Brand#11")), hash(string("Brand#11")));
        Assert.assertNotEquals(hash(string("Brand#11")), hash(string("Brand#12")));
    }

    /** A type the hash does not know must be reported, so that the caller keeps the row. */
    @Test
    public void otherTypesAreNotSupported() {
        byte[] date = tagged(17, new byte[] { 0, 0, 0, 1 });
        Assert.assertFalse(PlaqueKeyHash.supported(date, 0, date.length));
        Assert.assertFalse(PlaqueKeyHash.supported(date, 0, 0));
    }
}
