package org.apache.hyracks.dataflow.std.join;

import java.io.Serializable;

import org.apache.hyracks.api.context.IHyracksTaskContext;
import org.apache.hyracks.api.exceptions.HyracksDataException;

public interface IHashJoinHelperFactory extends Serializable {

    /**
     * @param partition this copy of the join
     * @param nPartitions the number of copies of the join
     */
    IHashJoinHelper create(IHyracksTaskContext ctx, int partition, int nPartitions) throws HyracksDataException;
}
