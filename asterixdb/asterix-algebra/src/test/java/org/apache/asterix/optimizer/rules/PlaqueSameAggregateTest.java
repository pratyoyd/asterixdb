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
package org.apache.asterix.optimizer.rules;

import java.util.ArrayList;
import java.util.List;

import org.apache.asterix.om.functions.BuiltinFunctions;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalExpression;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.expressions.AggregateFunctionCallExpression;
import org.apache.hyracks.algebricks.core.algebra.expressions.VariableReferenceExpression;
import org.apache.hyracks.algebricks.core.algebra.functions.FunctionIdentifier;
import org.junit.Assert;
import org.junit.Test;

/** The MAX / MIN filter attaches when the aggregate is one value, written once or repeated (JOB 17a). */
public class PlaqueSameAggregateTest {
    private static final LogicalVariable X = new LogicalVariable(1);
    private static final LogicalVariable Y = new LogicalVariable(2);
    private static final FunctionIdentifier MIN = BuiltinFunctions.LOCAL_SQL_MIN;
    private static final FunctionIdentifier MAX = BuiltinFunctions.LOCAL_SQL_MAX;

    private static Mutable<ILogicalExpression> agg(FunctionIdentifier fid, LogicalVariable v) {
        List<Mutable<ILogicalExpression>> args = new ArrayList<>();
        args.add(new MutableObject<>(new VariableReferenceExpression(v)));
        return new MutableObject<>(
                new AggregateFunctionCallExpression(BuiltinFunctions.getBuiltinFunctionInfo(fid), false, args));
    }

    @SafeVarargs
    private static boolean same(Mutable<ILogicalExpression>... exprs) {
        return PlaqueRewriteRule.allSameAggregate(List.of(exprs));
    }

    @Test
    public void oneOrRepeatedSameAggregateAttaches() {
        Assert.assertTrue(same(agg(MIN, X)));
        Assert.assertTrue(same(agg(MIN, X), agg(MIN, X)));
        Assert.assertTrue(same(agg(MAX, Y), agg(MAX, Y), agg(MAX, Y)));
    }

    @Test
    public void differentAggregatesDoNotAttach() {
        // another column: a row useless for MIN(x) may still improve MIN(y)
        Assert.assertFalse(same(agg(MIN, X), agg(MIN, Y)));
        // same column, other direction: a row useless for MIN(x) may still improve MAX(x)
        Assert.assertFalse(same(agg(MIN, X), agg(MAX, X)));
        // another aggregate of the same column would see filtered rows
        Assert.assertFalse(same(agg(MIN, X), agg(BuiltinFunctions.LOCAL_SQL_SUM, X)));
        // a repeat that is not the first expression's twin
        Assert.assertFalse(same(agg(MIN, X), agg(MIN, X), agg(MIN, Y)));
        Assert.assertFalse(PlaqueRewriteRule.allSameAggregate(new ArrayList<>()));
    }
}
