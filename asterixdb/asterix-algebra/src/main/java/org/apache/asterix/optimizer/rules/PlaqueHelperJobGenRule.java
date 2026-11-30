package org.apache.asterix.optimizer.rules;

import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Logger;

import org.apache.asterix.runtime.operators.plaque.PlaqueJoinHelperFactory;
import org.apache.commons.lang3.mutable.Mutable;
import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.base.ILogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.base.IOptimizationContext;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.base.LogicalVariable;
import org.apache.hyracks.algebricks.core.algebra.base.PhysicalOperatorTag;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.AbstractLogicalOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.IOperatorSchema;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.visitors.VariableUtilities;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.HybridHashJoinPOperator;
import org.apache.hyracks.algebricks.core.algebra.operators.physical.IHashJoinHelperProvider;
import org.apache.hyracks.algebricks.core.rewriter.base.IAlgebraicRewriteRule;
import org.apache.hyracks.dataflow.std.join.IHashJoinHelperFactory;

/**
 * PLAQUE helper structure, second half: PlaqueRewriteRule marked a join whose build side should carry the answer
 * column of a DISTINCT or a MAX / MIN above it. Once the physical plan is fixed, this rule checks that the join is a
 * hybrid hash join on that one key with the answer column on its build input, and that only operators which hand
 * every row on still lie between the join and the operator that learns the answer (a rule that ran in between may
 * have put another one there). Only then does the join get the helper. A join that fails a check runs as a plain
 * join; the plan shows which it is.
 */
public class PlaqueHelperJobGenRule implements IAlgebraicRewriteRule {

    static final String PLAQUE_HELPER = "plaque-helper";
    private static final String DONE = "plaque-helper-done";
    private static final Logger LOGGER = Logger.getLogger(PlaqueHelperJobGenRule.class.getName());

    /** Joins that passed their own check, by the topmost operator reached above them so far. */
    private final Map<ILogicalOperator, HybridHashJoinPOperator> pending =
            java.util.Collections.synchronizedMap(new IdentityHashMap<>());

    /** What PlaqueRewriteRule found; kept on the join until this rule runs. */
    static final class Info implements IHashJoinHelperProvider {
        final PlaqueJoinHelperFactory.Config config = new PlaqueJoinHelperFactory.Config();
        LogicalVariable answerVar;
        LogicalVariable probeKey;
        LogicalVariable buildKey;

        @Override
        public IHashJoinHelperFactory create(IOperatorSchema[] inputSchemas) {
            config.probeKeyIdx = inputSchemas[0].findVariable(probeKey);
            config.buildKeyIdx = inputSchemas[1].findVariable(buildKey);
            config.answerIdx = inputSchemas[1].findVariable(answerVar);
            // a variable is missing when a CBO sampling query has cloned and reshaped the plan
            if (config.probeKeyIdx < 0 || config.buildKeyIdx < 0
                    || config.answerHandle != null && config.answerIdx < 0) {
                LOGGER.warning("PLAQUE_HELPER not attached, column missing at job generation: " + config);
                return null;
            }
            return new PlaqueJoinHelperFactory(config);
        }

        @Override
        public String toString() {
            return "PLAQUE_HELPER(" + config + ")";
        }
    }

    @Override
    public boolean rewritePre(Mutable<ILogicalOperator> opRef, IOptimizationContext context) {
        return false;
    }

    @Override
    public boolean rewritePost(Mutable<ILogicalOperator> opRef, IOptimizationContext context)
            throws AlgebricksException {
        AbstractLogicalOperator op = (AbstractLogicalOperator) opRef.getValue();
        boolean attached = false;
        // operators are visited inputs first, so a join waiting here is followed upwards one operator at a time
        for (Mutable<ILogicalOperator> input : op.getInputs()) {
            HybridHashJoinPOperator waiting = pending.remove(input.getValue());
            if (waiting != null) {
                attached |= followUp(op, waiting);
            }
        }
        return checkJoin(op) || attached;
    }

    /** @return whether the join below op got its helper */
    private boolean followUp(AbstractLogicalOperator op, HybridHashJoinPOperator join) {
        Info info = (Info) join.getHelperProviderCandidate();
        LogicalOperatorTag tag = op.getOperatorTag();
        boolean ownDistinct = tag == LogicalOperatorTag.SELECT
                && Boolean.TRUE.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_DISTINCT));
        boolean learner = info.config.kind == PlaqueJoinHelperFactory.DISTINCT
                ? ownDistinct
                        && info.config.answerHandle.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_HANDLE))
                : tag == LogicalOperatorTag.AGGREGATE
                        && info.config.answerHandle.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_HANDLE));
        if (learner) {
            join.setHelperProvider(info);
            return true;
        }
        if (tag == LogicalOperatorTag.ASSIGN || tag == LogicalOperatorTag.PROJECT || tag == LogicalOperatorTag.EXCHANGE
                || ownDistinct || tag == LogicalOperatorTag.SELECT
                        && Boolean.TRUE.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_FILTER))) {
            pending.put(op, join);
        } else {
            LOGGER.warning("PLAQUE_HELPER not attached, " + tag + " between the join and the learner: " + info);
        }
        return false;
    }

    private boolean checkJoin(AbstractLogicalOperator op) throws AlgebricksException {
        if (op.getOperatorTag() != LogicalOperatorTag.INNERJOIN
                && op.getOperatorTag() != LogicalOperatorTag.LEFTOUTERJOIN) {
            return false;
        }
        Object marked = op.getAnnotations().get(PLAQUE_HELPER);
        if (!(marked instanceof Info) || Boolean.TRUE.equals(op.getAnnotations().get(DONE))) {
            return false;
        }
        op.getAnnotations().put(DONE, true);
        Info info = (Info) marked;
        if (op.getPhysicalOperator() == null
                || op.getPhysicalOperator().getOperatorTag() != PhysicalOperatorTag.HYBRID_HASH_JOIN) {
            return false;
        }
        HybridHashJoinPOperator join = (HybridHashJoinPOperator) op.getPhysicalOperator();
        List<LogicalVariable> probeKeys = join.getKeysLeftBranch();
        List<LogicalVariable> buildKeys = join.getKeysRightBranch();
        Set<LogicalVariable> buildVars = new HashSet<>();
        VariableUtilities.getLiveVariables(op.getInputs().get(1).getValue(), buildVars);
        // input 0 is the probe side and input 1 the build side of a hybrid hash join
        if (probeKeys.size() != 1 || buildKeys.size() != 1 || !probeKeys.get(0).equals(info.probeKey)
                || !buildKeys.get(0).equals(info.buildKey) || !buildVars.contains(info.answerVar)) {
            return false;
        }
        if (info.config.answerHandle == null) {
            // nothing is learned (step j with PLAQUE itself off): only the Bloom filter of the build keys is used
            join.setHelperProvider(info);
            return true;
        }
        join.setHelperProviderCandidate(info);
        pending.put(op, join);
        return false;
    }
}
