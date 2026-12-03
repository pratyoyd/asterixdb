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
package org.apache.asterix.algebra.operators.physical;

import java.util.List;

import org.apache.asterix.runtime.operators.plaque.PlaqueMultiFilterRuntimeFactory;
import org.apache.asterix.runtime.operators.plaque.PlaqueMultiFilterRuntimeFactory.Term;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.IHyracksJobBuilder;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.base.PhysicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.IOperatorSchema;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.SelectOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.AbstractPhysicalOperator;
import org.apache.hyracks.algebricks.core.algebra.properties.IPhysicalPropertiesVector;
import org.apache.hyracks.algebricks.core.algebra.properties.PhysicalRequirements;
import org.apache.hyracks.algebricks.core.jobgen.impl.JobGenContext;
import org.apache.hyracks.algebricks.core.jobgen.impl.JobGenHelper;
import org.apache.hyracks.algebricks.runtime.base.IScalarEvaluatorFactory;
import org.apache.hyracks.algebricks.runtime.operators.std.StreamSelectRuntimeFactory;
import org.apache.hyracks.api.dataflow.value.RecordDescriptor;

/**
 * The combined check of a multi-MIN aggregate (a SELECT whose condition is never evaluated). Each term reads one
 * variable of the row: its aggregate's value or a join key; see {@link PlaqueMultiFilterRuntimeFactory}.
 */
public class PlaqueMultiFilterPOperator extends AbstractPhysicalOperator {
    private static final java.util.logging.Logger LOGGER =
            java.util.logging.Logger.getLogger(PlaqueMultiFilterPOperator.class.getName());

    private final List<LogicalVariable> vars;
    /** the terms without their column, which is found at job generation */
    private final List<Term> terms;

    public PlaqueMultiFilterPOperator(List<LogicalVariable> vars, List<Term> terms) {
        this.vars = vars;
        this.terms = terms;
    }

    public List<LogicalVariable> getVars() {
        return vars;
    }

    public List<Term> getTerms() {
        return terms;
    }

    @Override
    public PhysicalOperatorTag getOperatorTag() {
        return PhysicalOperatorTag.PLAQUE_FILTER;
    }

    @Override
    public boolean isMicroOperator() {
        return true;
    }

    @Override
    public void computeDeliveredProperties(ILogicalOperator op, IOptimizationContext context) {
        ILogicalOperator child = op.getInputs().get(0).getValue();
        deliveredProperties = ((AbstractLogicalOperator) child).getDeliveredPhysicalProperties();
    }

    @Override
    public PhysicalRequirements getRequiredPropertiesForChildren(ILogicalOperator op,
            IPhysicalPropertiesVector reqdByParent, IOptimizationContext context) {
        return emptyUnaryRequirements();
    }

    @Override
    public void contributeRuntimeOperator(IHyracksJobBuilder builder, JobGenContext context, ILogicalOperator op,
            IOperatorSchema opSchema, IOperatorSchema[] inputSchemas, IOperatorSchema outerPlanSchema)
            throws AlgebricksException {
        Term[] runtimeTerms = new Term[terms.size()];
        boolean missing = false;
        for (int i = 0; i < runtimeTerms.length; i++) {
            Term t = terms.get(i);
            Term r = new Term();
            r.columnIdx = inputSchemas[0].findVariable(vars.get(i));
            r.byKey = t.byKey;
            r.tauHandle = t.tauHandle;
            r.isMax = t.isMax;
            r.saturation = t.saturation;
            r.deadHandle = t.deadHandle;
            r.deadSetKind = t.deadSetKind;
            missing |= r.columnIdx < 0;
            runtimeTerms[i] = r;
        }
        RecordDescriptor recDesc = JobGenHelper.mkRecordDescriptor(context.getTypeEnvironment(op), opSchema, context);
        ILogicalOperator src = op.getInputs().get(0).getValue();
        SelectOperator select = (SelectOperator) op;
        // a rule may have merged a WHERE of the query into this SELECT: its condition is evaluated in every case
        IScalarEvaluatorFactory cond = context.getExpressionRuntimeProvider().createEvaluatorFactory(
                select.getCondition().getValue(), context.getTypeEnvironment(op), inputSchemas, context);
        if (missing || select.getRetainMissingAsValue() != null || select.isProjectPushed()) {
            // a variable is missing when a CBO sampling query has cloned and reshaped the plan; a SELECT that
            // keeps unmatched rows or projects is not one this check handles: an ordinary SELECT, no PLAQUE
            LOGGER.warning("PLAQUE_MULTI check runs as a plain SELECT: "
                    + (missing ? "a column is missing" : "the SELECT retains missing rows or projects") + " in "
                    + this);
            int[] projectionList = select.isProjectPushed()
                    ? JobGenHelper.projectVariables(inputSchemas[0], select.getProjectVariables()) : null;
            boolean retainMissing = select.getRetainMissingAsValue() != null;
            builder.contributeMicroOperator(op, new StreamSelectRuntimeFactory(cond, projectionList,
                    context.getBinaryBooleanInspectorFactory(), retainMissing,
                    inputSchemas[0].findVariable(select.getMissingPlaceholderVariable()), retainMissing
                            ? JobGenHelper.getMissingWriterFactory(context, select.getRetainMissingAsValue()) : null),
                    recDesc);
        } else {
            builder.contributeMicroOperator(op,
                    new PlaqueMultiFilterRuntimeFactory(runtimeTerms, cond, context.getBinaryBooleanInspectorFactory()),
                    recDesc);
        }
        builder.contributeGraphEdge(src, 0, op, 0);
    }

    @Override
    public boolean expensiveThanMaterialization() {
        return false;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("PLAQUE_MULTI_FILTER(");
        for (int i = 0; i < terms.size(); i++) {
            Term t = terms.get(i);
            sb.append(i > 0 ? ", " : "").append(t.byKey ? "key " : "value ").append(vars.get(i)).append(' ')
                    .append(t.isMax ? "MAX " : "MIN ").append(t.tauHandle);
            if (t.saturation != null) {
                sb.append(" saturates");
            }
        }
        return sb.append(')').toString();
    }
}
