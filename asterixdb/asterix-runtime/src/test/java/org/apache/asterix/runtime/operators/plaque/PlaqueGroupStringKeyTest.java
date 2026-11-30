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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.apache.asterix.om.types.ATypeTag;
import org.junit.Assert;
import org.junit.Test;

public class PlaqueGroupStringKeyTest {

    /** "Brand#11" and "Brand#55" share the stored 4-character prefix: neither best value may reach the page filter. */
    @Test
    public void longStringKeyIsNotLookedUpByItsPrefix() throws Exception {
        PlaqueGroupThresholdState state = new PlaqueGroupThresholdState(true);
        update(state, "Brand#11", 100);
        Assert.assertEquals(norm("Brand#11"), norm("Brand#55"));
        Assert.assertNull(state.getNormalizedThreshold(norm("Brand#55")));
    }

    /** No string key reaches the page filter, however short: the stored form is a prefix. */
    @Test
    public void shortStringKeyIsNotLookedUp() throws Exception {
        PlaqueGroupThresholdState state = new PlaqueGroupThresholdState(true);
        update(state, "AIR", 100);
        update(state, "R", 7);
        Assert.assertNull(state.getNormalizedThreshold(norm("AIR")));
        Assert.assertNull(state.getNormalizedThreshold(norm("R")));
    }

    @Test
    public void numberKeyIsLookedUp() throws Exception {
        PlaqueGroupThresholdState state = new PlaqueGroupThresholdState(true);
        byte[] k = number(42);
        byte[] v = number(100);
        state.update(k, 0, k.length, v, 0, v.length);
        Assert.assertEquals(Long.valueOf(100), state.getNormalizedThreshold(42));
    }

    private static void update(PlaqueGroupThresholdState state, String key, long best) throws Exception {
        byte[] k = string(key);
        byte[] v = number(best);
        state.update(k, 0, k.length, v, 0, v.length);
    }

    private static byte[] number(long n) {
        return ByteBuffer.allocate(9).put(ATypeTag.SERIALIZED_INT64_TYPE_TAG).putLong(n).array();
    }

    private static long norm(String key) {
        byte[] k = string(key);
        return PlaqueGroupThresholdState.normalize(k, 0, k.length);
    }

    private static byte[] string(String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.US_ASCII);
        return ByteBuffer.allocate(2 + utf8.length).put(ATypeTag.SERIALIZED_STRING_TYPE_TAG).put((byte) utf8.length)
                .put(utf8).array();
    }
}
