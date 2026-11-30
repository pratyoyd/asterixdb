package org.apache.asterix.column.filter.range.evaluator;

import java.util.logging.Logger;

import org.apache.asterix.column.filter.FilterAccessorProvider;
import org.apache.asterix.column.filter.IColumnFilterEvaluator;
import org.apache.asterix.column.filter.TrueColumnFilterEvaluator;
import org.apache.asterix.column.filter.range.IColumnRangeFilterEvaluatorFactory;
import org.apache.asterix.column.filter.range.IColumnRangeFilterValueAccessor;
import org.apache.asterix.column.filter.range.accessor.NoOpColumnRangeFilterValueAccessor;
import org.apache.asterix.om.types.ARecordType;
import org.apache.asterix.om.types.ATypeTag;
import org.apache.asterix.runtime.operators.plaque.PlaqueGroupThresholdState;
import org.apache.asterix.runtime.operators.plaque.PlaqueThresholdRegistry;
import org.apache.hyracks.api.exceptions.HyracksDataException;
import org.apache.hyracks.api.job.JobId;

/**
 * Page-level PLAQUE filter for GROUP BY MIN/MAX queries with low-cardinality group keys.
 *
 * Uses two zone maps per page:
 * 1. Group column zone map (min + max) — to check if page is single-group (min == max)
 * 2. Aggregate column zone map (max for MAX, min for MIN) — to compare against group's threshold
 *
 * For single-group pages, looks up the group's threshold in a normalized long→long map.
 * For mixed-group pages, passes through (tuple filter handles these).
 */
public class PlaqueGroupByColumnFilterEvaluatorFactory implements IColumnRangeFilterEvaluatorFactory {

    private static final long serialVersionUID = 1L;
    private final String handle;
    private final boolean isMax;
    private final ARecordType aggColumnPath;
    private final ARecordType groupColumnPath;

    public PlaqueGroupByColumnFilterEvaluatorFactory(String handle, boolean isMax, ARecordType aggColumnPath,
            ARecordType groupColumnPath) {
        this.handle = handle;
        this.isMax = isMax;
        this.aggColumnPath = aggColumnPath;
        this.groupColumnPath = groupColumnPath;
    }

    @Override
    public IColumnFilterEvaluator create(FilterAccessorProvider filterAccessorProvider) throws HyracksDataException {
        // Two accessors for the group column: min and max
        IColumnRangeFilterValueAccessor groupMinAccessor =
                filterAccessorProvider.createRangeFilterValueAccessor(groupColumnPath, true);
        IColumnRangeFilterValueAccessor groupMaxAccessor =
                filterAccessorProvider.createRangeFilterValueAccessor(groupColumnPath, false);

        // One accessor for the aggregate column
        boolean readMin = !isMax;
        IColumnRangeFilterValueAccessor aggAccessor =
                filterAccessorProvider.createRangeFilterValueAccessor(aggColumnPath, readMin);

        // If any accessor is NoOp, can't filter
        if (groupMinAccessor == NoOpColumnRangeFilterValueAccessor.INSTANCE
                || groupMaxAccessor == NoOpColumnRangeFilterValueAccessor.INSTANCE
                || aggAccessor == NoOpColumnRangeFilterValueAccessor.INSTANCE) {
            return TrueColumnFilterEvaluator.INSTANCE;
        }
        // a column that is absent, nested or of mixed types in this component has no single stored min/max
        if (groupMinAccessor.getTypeTag() == ATypeTag.MISSING || aggAccessor.getTypeTag() == ATypeTag.MISSING) {
            return TrueColumnFilterEvaluator.INSTANCE;
        }

        // Resolve group threshold state from registry
        PlaqueGroupThresholdState state = null;
        org.apache.hyracks.api.context.IHyracksTaskContext ctx = filterAccessorProvider.getTaskContext();
        if (ctx != null) {
            JobId jobId = ctx.getJobletContext().getJobId();
            state = PlaqueThresholdRegistry.INSTANCE.getOrCreateGroupState(jobId, handle, isMax, 0);
        }

        return new PlaqueGroupByColumnFilterEvaluator(groupMinAccessor, groupMaxAccessor, aggAccessor, state, handle,
                isMax);
    }

    @Override
    public String toString() {
        return "PLAQUE_GROUPBY_PAGE_FILTER(" + (isMax ? "MAX" : "MIN") + ", " + handle + ")";
    }

    private static class PlaqueGroupByColumnFilterEvaluator implements IColumnFilterEvaluator {
        private static final Logger LOGGER = Logger.getLogger(PlaqueGroupByColumnFilterEvaluator.class.getName());

        private final IColumnRangeFilterValueAccessor groupMinAccessor;
        private final IColumnRangeFilterValueAccessor groupMaxAccessor;
        private final IColumnRangeFilterValueAccessor aggAccessor;
        private final PlaqueGroupThresholdState state;
        private final String handle;
        private final boolean isMax;

        PlaqueGroupByColumnFilterEvaluator(IColumnRangeFilterValueAccessor groupMinAccessor,
                IColumnRangeFilterValueAccessor groupMaxAccessor, IColumnRangeFilterValueAccessor aggAccessor,
                PlaqueGroupThresholdState state, String handle, boolean isMax) {
            this.groupMinAccessor = groupMinAccessor;
            this.groupMaxAccessor = groupMaxAccessor;
            this.aggAccessor = aggAccessor;
            this.state = state;
            this.handle = handle;
            this.isMax = isMax;
        }

        @Override
        public boolean evaluate() throws HyracksDataException {
            if (state == null) {
                return true;
            }
            long groupMin = groupMinAccessor.getNormalizedValue();
            long groupMax = groupMaxAccessor.getNormalizedValue();
            boolean pass = keep(groupMin, groupMax);
            state.countPage(groupMin != groupMax, !pass);
            return pass;
        }

        /**
         * Whether a leaf whose group keys lie between the stored forms {@code lo} and {@code hi} must be read. It may
         * be skipped when every group in that key range has a bound and the leaf's best value cannot beat the weakest
         * of them: no row of the leaf can then change its own group's MAX / MIN. For a leaf of one group this is that
         * group's bound. Over a range of keys only the slot form of the store can answer (it orders whole-number
         * keys); the table form answers for a leaf of one group only.
         */
        private boolean keep(long lo, long hi) {
            // the store's keys must have the stored form of this column's min/max to be looked up by it
            ATypeTag keyType = state.getPageFilterKeyType();
            if (keyType == null || !PlaqueZoneMapOrder.sameStoredForm(keyType, groupMinAccessor.getTypeTag())) {
                return true;
            }
            Long normalizedThreshold = state.weakestInRange(lo, hi);
            if (normalizedThreshold == null && lo == hi) {
                normalizedThreshold = state.getNormalizedThreshold(lo);
            }
            if (normalizedThreshold == null) {
                return true; // a group without a bound, a key outside the store, or a poisoned key
            }

            ATypeTag bestType = state.getPageFilterAggType();
            if (bestType == null || !PlaqueZoneMapOrder.sameStoredForm(bestType, aggAccessor.getTypeTag())) {
                return true; // the best values cannot be compared with this column's stored min/max
            }

            long pageAggValue = aggAccessor.getNormalizedValue();
            int cmp = PlaqueZoneMapOrder.compare(aggAccessor.getTypeTag(), pageAggValue, normalizedThreshold);
            return isMax ? cmp >= 0 : cmp <= 0;
        }
    }
}
