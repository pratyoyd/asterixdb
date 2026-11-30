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

import org.apache.hyracks.api.job.JobId;
import org.junit.Assert;
import org.junit.Test;

/** The node's group bounds stay while any drop step of the query is open, and go when the last one closes. */
public class PlaqueGroupFilterLifetimeTest {

    @Test
    public void storeOutlivesTheFirstClose() throws Exception {
        PlaqueThresholdRegistry reg = PlaqueThresholdRegistry.INSTANCE;
        JobId job = new JobId(987_654_321L);
        PlaqueGroupThresholdState store = reg.getOrCreateGroupState(job, "h", true, 1000);
        reg.openFilter(job); // partition 1
        reg.openFilter(job); // partition 2
        byte[] k = PlaqueGroupThresholdStateTest.big(1);
        byte[] v = PlaqueGroupThresholdStateTest.big(10);
        store.update(k, 0, k.length, v, 0, v.length);

        reg.releaseFilter(job); // partition 1 done
        Assert.assertSame(store, reg.getGroupState(job, "h"));
        Assert.assertSame(store, reg.getOrCreateGroupState(job, "h", true, 0)); // e.g. a page filter opening late

        reg.releaseFilter(job); // partition 2 done
        Assert.assertNull(reg.getGroupState(job, "h"));

        // a group aggregated after the last close gets a store that keeps nothing, and nothing is registered again
        PlaqueGroupThresholdState late = reg.getOrCreateGroupState(job, "h", true, 1000);
        Assert.assertEquals("discard", late.form());
        late.update(k, 0, k.length, v, 0, v.length);
        Assert.assertFalse(late.isInitialized());
        Assert.assertNull(reg.getGroupState(job, "h"));
    }

    @Test
    public void memoryLimitIsKeptWhenALaterCallerDoesNotKnowIt() {
        PlaqueThresholdRegistry reg = PlaqueThresholdRegistry.INSTANCE;
        JobId job = new JobId(987_654_322L);
        PlaqueGroupThresholdState store = reg.getOrCreateGroupState(job, "h", true, 0);
        reg.getOrCreateGroupState(job, "h", true, 5000);
        reg.getOrCreateGroupState(job, "h", true, 0);
        Assert.assertTrue(store.statsLine().contains("memoryLimit=5000"));
        reg.removeJob(job);
    }
}
