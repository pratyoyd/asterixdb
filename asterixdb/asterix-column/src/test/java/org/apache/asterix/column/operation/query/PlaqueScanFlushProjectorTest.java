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
package org.apache.asterix.column.operation.query;

import java.util.List;

import org.apache.asterix.column.filter.iterable.IColumnIterableFilterEvaluatorFactory;
import org.apache.asterix.column.filter.iterable.evaluator.PlaqueRowFilterEvaluatorFactory;
import org.apache.hyracks.api.util.HyracksThrowingAction;
import org.apache.hyracks.storage.am.lsm.btree.column.api.projection.ColumnProjectorType;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * PLAQUE scan flush: the scan hands its "send what you have" call to its projector, which keeps it only when its row
 * filter drops rows and asks for it; the leaves of every component then call it before their skip decision.
 */
public class PlaqueScanFlushProjectorTest {

    private static final HyracksThrowingAction FLUSH = () -> {
    };

    @Test
    public void keptWhenTheRowFilterAsksForIt() {
        QueryColumnTupleProjector p = projector(new PlaqueRowFilterEvaluatorFactory(null, List.of(), true));
        p.setEarlyFlush(FLUSH);
        Assert.assertSame(FLUSH, p.earlyFlush);
    }

    @Test
    public void ignoredWhenTheRowFilterDoesNotAsk() {
        // keep-all test (row test off), DISTINCT levels 2-3, or compiler.plaque.scanflush off
        QueryColumnTupleProjector p = projector(new PlaqueRowFilterEvaluatorFactory(null, List.of(), false));
        p.setEarlyFlush(FLUSH);
        Assert.assertNull(p.earlyFlush);
    }

    @Test
    public void ignoredForAnyOtherRowFilter() {
        QueryColumnTupleProjector p = projector(Mockito.mock(IColumnIterableFilterEvaluatorFactory.class));
        p.setEarlyFlush(FLUSH);
        Assert.assertNull(p.earlyFlush);
        QueryColumnWithMetaTupleProjector m = new QueryColumnWithMetaTupleProjector(null, null, 1, null, null, null,
                null, new PlaqueRowFilterEvaluatorFactory(null, List.of(), true), null, null,
                ColumnProjectorType.QUERY);
        m.setEarlyFlush(FLUSH);
        Assert.assertSame("the with-meta projector inherits the same rule", FLUSH, m.earlyFlush);
    }

    private static QueryColumnTupleProjector projector(IColumnIterableFilterEvaluatorFactory rowFilter) {
        return new QueryColumnTupleProjector(null, 1, null, null, null, rowFilter, null, null,
                ColumnProjectorType.QUERY);
    }
}
