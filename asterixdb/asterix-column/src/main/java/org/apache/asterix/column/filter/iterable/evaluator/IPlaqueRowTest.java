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
package org.apache.asterix.column.filter.iterable.evaluator;

import java.io.Serializable;

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluator;
import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;

/**
 * One PLAQUE test that a native columnar scan applies to each row, inside {@link PlaqueRowFilterEvaluatorFactory}
 * and after the query's own pushed-down WHERE.
 */
public interface IPlaqueRowTest extends Serializable {
    /**
     * @param ctx the scan's task context, {@code null} where the scan has none
     * @return an evaluator that writes boolean true to keep the current row and false to drop it, or {@code null}
     *         when the test cannot be used on this component (every row is then kept); the columns it reads are
     *         registered with the provider
     */
    IScalarEvaluator create(FilterAccessorProvider provider, IHyracksTaskContext ctx) throws HyracksDataException;
}
