package org.apache.hyracks.algebricks.core.algebra.operators.physical;

import org.apache.hyracks.algebricks.common.exceptions.AlgebricksException;
import org.apache.hyracks.algebricks.core.algebra.operators.logical.IOperatorSchema;
import org.apache.hyracks.dataflow.std.join.IHashJoinHelperFactory;

/**
 * Gives a hybrid hash join its {@link org.apache.hyracks.dataflow.std.join.IHashJoinHelper} when the job is
 * generated, which is when the positions of the join's columns are known.
 */
public interface IHashJoinHelperProvider {

    /**
     * @param inputSchemas the probe input (0) and the build input (1) of the join
     * @return the factory, or null if the join is to run without a helper
     */
    IHashJoinHelperFactory create(IOperatorSchema[] inputSchemas) throws AlgebricksException;
}
