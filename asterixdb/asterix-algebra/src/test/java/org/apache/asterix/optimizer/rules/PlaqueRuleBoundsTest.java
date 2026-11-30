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

import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.AUnionType;
import org.apache.asterix.om.types.BuiltinType;
import org.apache.asterix.om.types.IAType;
import org.apache.asterix.optimizer.rules.PlaqueRewriteRule.CrossExprBound;
import org.apache.asterix.runtime.operators.plaque.PlaqueCrossExprExchangeFilterFactory.FilterDirection;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.expressions.ConstantExpression;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.EmptyTupleSourceOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.LimitOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.NestedTupleSourceOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SelectOperator;
import org.junit.Assert;
import org.junit.Test;

public class PlaqueRuleBoundsTest {
    private static final double[] A = { -7, -2, 0, 3, 5, 11 };
    private static final double[] B = { -4, 1, 9 };

    /** For every expression shape and every best value t: a row that can improve t is never dropped. */
    @Test
    public void crossExprBoundKeepsEveryRowThatCanImprove() {
        for (boolean isSubtract : new boolean[] { false, true }) {
            for (boolean buildIsFirstArg : new boolean[] { false, true }) {
                for (boolean isMax : new boolean[] { false, true }) {
                    CrossExprBound bound = PlaqueRewriteRule.crossExprBound(isSubtract, buildIsFirstArg, isMax);
                    double c = bound.trackMin ? -4 : 9;
                    String shape =
                            (isMax ? "MAX" : "MIN") + (isSubtract ? (buildIsFirstArg ? "(b-a)" : "(a-b)") : "(a+b)");
                    int dropped = 0;
                    for (double t = -20; t <= 20; t++) {
                        double limit = limit(bound, t, c);
                        for (double a : A) {
                            boolean pass = bound.filterDirection == FilterDirection.GREATER ? a > limit : a < limit;
                            boolean canImprove = false;
                            for (double b : B) {
                                double v = isSubtract ? (buildIsFirstArg ? b - a : a - b) : a + b;
                                canImprove |= isMax ? v > t : v < t;
                            }
                            Assert.assertTrue(shape + " t=" + t + " a=" + a, pass || !canImprove);
                            // the bound is also tight: a row that cannot improve t with any b is dropped
                            Assert.assertTrue(shape + " t=" + t + " a=" + a, !pass || canImprove);
                            dropped += pass ? 0 : 1;
                        }
                    }
                    Assert.assertTrue(shape, dropped > 0);
                }
            }
        }
    }

    private static double limit(CrossExprBound bound, double t, double c) {
        switch (bound.combineOp) {
            case ADD:
                return t + c;
            case SUBTRACT:
                return t - c;
            case REVERSE_SUBTRACT:
                return c - t;
            default:
                throw new AssertionError(bound.combineOp);
        }
    }

    @Test
    public void groupFieldMustBeDeclaredWithoutNullOrMissing() {
        ARecordType type = new ARecordType("t", new String[] { "flag", "opt", "any" }, new IAType[] {
                BuiltinType.ASTRING, AUnionType.createUnknownableType(BuiltinType.ASTRING), BuiltinType.ANY }, true);
        Assert.assertTrue(PlaquePageFilterRule.neverNullOrMissing(type, "flag"));
        Assert.assertFalse(PlaquePageFilterRule.neverNullOrMissing(type, "opt"));
        Assert.assertFalse(PlaquePageFilterRule.neverNullOrMissing(type, "any"));
        Assert.assertFalse(PlaquePageFilterRule.neverNullOrMissing(type, "undeclared"));
        Assert.assertFalse(PlaquePageFilterRule.neverNullOrMissing(null, "flag"));
    }

    @Test
    public void stringFieldIsRecognizedNullableOrNot() {
        ARecordType type =
                new ARecordType("t", new String[] { "flag", "opt", "price" }, new IAType[] { BuiltinType.ASTRING,
                        AUnionType.createUnknownableType(BuiltinType.ASTRING), BuiltinType.ADOUBLE }, false);
        Assert.assertTrue(PlaquePageFilterRule.declaredString(type, "flag"));
        Assert.assertTrue(PlaquePageFilterRule.declaredString(type, "opt"));
        Assert.assertFalse(PlaquePageFilterRule.declaredString(type, "price"));
    }

    /** A filter's state is one per query: an operator of a GROUP BY's or a subquery's nested plan gets none. */
    @Test
    public void operatorOfNestedPlanIsRecognized() {
        Assert.assertTrue(PlaqueRewriteRule.inNestedPlan(select(new NestedTupleSourceOperator(null))));
        Assert.assertFalse(PlaqueRewriteRule.inNestedPlan(select(new EmptyTupleSourceOperator())));
    }

    @Test
    public void limitNeedsRowsTheOperatorAboveItDoesNot() {
        Assert.assertTrue(PlaqueRewriteRule.passesRowsThrough(select(new EmptyTupleSourceOperator())));
        Assert.assertFalse(PlaqueRewriteRule.passesRowsThrough(new LimitOperator(ConstantExpression.TRUE)));
    }

    private static ILogicalOperator select(ILogicalOperator input) {
        SelectOperator select = new SelectOperator(new MutableObject<>(ConstantExpression.TRUE));
        select.getInputs().add(new MutableObject<>(input));
        return select;
    }
}
