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

    /**
     * Joins that passed their own check, by the topmost operator reached above them so far. Several helpers of a
     * multi-MIN aggregate can wait at one operator.
     */
    private final Map<ILogicalOperator, List<HybridHashJoinPOperator>> pending =
            java.util.Collections.synchronizedMap(new IdentityHashMap<>());

    private void addPending(ILogicalOperator op, HybridHashJoinPOperator join) {
        pending.computeIfAbsent(op, k -> new java.util.ArrayList<>()).add(join);
    }

    /** What PlaqueRewriteRule found; kept on the join until this rule runs. */
    static final class Info implements IHashJoinHelperProvider {
        final PlaqueJoinHelperFactory.Config config = new PlaqueJoinHelperFactory.Config();
        LogicalVariable answerVar;
        LogicalVariable probeKey;
        LogicalVariable buildKey;
        /** multi-MIN: further MIN / MAX columns of the same build side, or null */
        List<LogicalVariable> moreAnswerVars;

        @Override
        public IHashJoinHelperFactory create(IOperatorSchema[] inputSchemas) {
            config.probeKeyIdx = inputSchemas[0].findVariable(probeKey);
            config.buildKeyIdx = inputSchemas[1].findVariable(buildKey);
            config.answerIdx = inputSchemas[1].findVariable(answerVar);
            if (moreAnswerVars != null) {
                config.moreAnswerIdx = new int[moreAnswerVars.size()];
                for (int i = 0; i < config.moreAnswerIdx.length; i++) {
                    config.moreAnswerIdx[i] = inputSchemas[1].findVariable(moreAnswerVars.get(i));
                    if (config.moreAnswerIdx[i] < 0) {
                        LOGGER.warning("PLAQUE_HELPER not attached, column missing at job generation: " + config);
                        return null;
                    }
                }
            }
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
            List<HybridHashJoinPOperator> waiting = pending.remove(input.getValue());
            if (waiting != null) {
                for (HybridHashJoinPOperator join : waiting) {
                    attached |= followUp(op, join);
                }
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
                        && (info.config.answerHandle.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_HANDLE))
                                || info.config.multi
                                        && op.getAnnotations()
                                                .get(PlaqueRewriteRule.PLAQUE_MULTI_HANDLES) instanceof java.util.Collection
                                        && ((java.util.Collection<?>) op.getAnnotations()
                                                .get(PlaqueRewriteRule.PLAQUE_MULTI_HANDLES))
                                                        .contains(info.config.answerHandle));
        if (learner) {
            join.setHelperProvider(info);
            return true;
        }
        // a multi-MIN helper below the top join kills keys by τ only, so any operator that passes rows on (another
        // join, a WHERE) may lie between it and the aggregate; with join-death only the operators that keep rows
        boolean multiPasses = info.config.multi && !info.config.joinDeath && PlaqueRewriteRule.passesRowsThrough(op)
                && tag != LogicalOperatorTag.LEFTOUTERJOIN;
        // a combined check above a join-death helper would judge the join's own term by a key its row just made
        // dead, and could drop that row before it reaches the aggregate
        boolean multiCheck = tag == LogicalOperatorTag.SELECT
                && Boolean.TRUE.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_MULTI));
        if (tag == LogicalOperatorTag.ASSIGN || tag == LogicalOperatorTag.PROJECT || tag == LogicalOperatorTag.EXCHANGE
                || ownDistinct || multiPasses
                || tag == LogicalOperatorTag.SELECT
                        && (Boolean.TRUE.equals(op.getAnnotations().get(PlaqueRewriteRule.PLAQUE_FILTER))
                                || multiCheck && !info.config.joinDeath)) {
            addPending(op, join);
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
            if (info.config.multi) {
                LOGGER.warning("PLAQUE_HELPER not attached, the join is "
                        + (op.getPhysicalOperator() == null ? null : op.getPhysicalOperator().getOperatorTag())
                        + ", not a hybrid hash join: " + info);
            }
            return false;
        }
        HybridHashJoinPOperator join = (HybridHashJoinPOperator) op.getPhysicalOperator();
        List<LogicalVariable> probeKeys = join.getKeysLeftBranch();
        List<LogicalVariable> buildKeys = join.getKeysRightBranch();
        Set<LogicalVariable> buildVars = new HashSet<>();
        VariableUtilities.getLiveVariables(op.getInputs().get(1).getValue(), buildVars);
        // input 0 is the probe side and input 1 the build side of a hybrid hash join
        // a multi-MIN helper may sit on a join with several key pairs (a repeated equality): it keys on one pair,
        // which only makes keys die later (a key dies when every build row with that one column's value is dead)
        int pair = probeKeys.indexOf(info.probeKey);
        boolean keysOk = info.config.multi
                ? pair >= 0 && pair == buildKeys.indexOf(info.buildKey) && buildKeys.size() == probeKeys.size()
                : probeKeys.size() == 1 && buildKeys.size() == 1 && probeKeys.get(0).equals(info.probeKey)
                        && buildKeys.get(0).equals(info.buildKey);
        if (info.config.multi && probeKeys.size() > 1) {
            // a joined row met only the build rows that agree on every key column, not all rows of its key
            info.config.joinDeath = false;
        }
        if (info.config.multi && keysOk) {
            for (LogicalVariable b : buildKeys) {
                keysOk &= b.equals(info.buildKey); // see PlaqueRewriteRule.multiKey: one build column only
            }
        }
        if (!keysOk || !buildVars.contains(info.answerVar)
                || info.moreAnswerVars != null && !buildVars.containsAll(info.moreAnswerVars)) {
            LOGGER.warning(
                    "PLAQUE_HELPER not attached, join keys " + probeKeys + " / " + buildKeys + " do not fit: " + info);
            return false;
        }
        if (info.config.answerHandle == null) {
            // nothing is learned (step j with PLAQUE itself off): only the Bloom filter of the build keys is used
            join.setHelperProvider(info);
            return true;
        }
        join.setHelperProviderCandidate(info);
        addPending(op, join);
        return false;
    }
}
