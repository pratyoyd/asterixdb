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
package org.apache.asterix.column.filter.range.evaluator;

import org.apache.asterix.dataflow.data.nontagged.comparators.ComparatorUtil;
import org.apache.asterix.om.types.ATypeTag;

/**
 * Order of the min/max values stored per mega leaf node, for the PLAQUE page filters.
 */
final class PlaqueZoneMapOrder {
    private PlaqueZoneMapOrder() {
    }

    /** Whether the min/max of a column of this type is stored as {@link Double#doubleToLongBits(double)}. */
    static boolean storedAsDoubleBits(ATypeTag columnType) {
        return columnType == ATypeTag.DOUBLE || columnType == ATypeTag.FLOAT;
    }

    /**
     * Whether a best value of type {@code bestType}, normalized by PlaqueGroupThresholdState.normalize, has the
     * same stored form as the min/max of a column of type {@code columnType}.
     */
    static boolean sameStoredForm(ATypeTag bestType, ATypeTag columnType) {
        if (isInteger(bestType)) {
            return isInteger(columnType);
        }
        return bestType == columnType && (bestType == ATypeTag.DOUBLE || bestType == ATypeTag.STRING);
    }

    private static boolean isInteger(ATypeTag type) {
        return type == ATypeTag.BIGINT || type == ATypeTag.INTEGER || type == ATypeTag.SMALLINT
                || type == ATypeTag.TINYINT;
    }

    /**
     * Compares two stored values of a column of the given type. Double bits sort like the doubles only when both
     * are positive, so they are compared as doubles, in the order SQL++ uses (NaN above +INF, -0.0 equal to 0.0).
     */
    static int compare(ATypeTag columnType, long left, long right) {
        if (storedAsDoubleBits(columnType)) {
            return ComparatorUtil.compareDoubles(Double.longBitsToDouble(left), Double.longBitsToDouble(right));
        }
        return Long.compare(left, right);
    }
}
