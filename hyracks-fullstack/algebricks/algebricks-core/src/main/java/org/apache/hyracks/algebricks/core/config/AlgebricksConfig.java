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
package org.apache.hyracks.algebricks.core.config;

import org.apache.hyracks.util.StorageUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class AlgebricksConfig {

    public static final String ALGEBRICKS_LOGGER_NAME = "org.apache.hyracks.algebricks";
    public static final Logger ALGEBRICKS_LOGGER = LogManager.getLogger(ALGEBRICKS_LOGGER_NAME);
    public static final int SORT_SAMPLES_DEFAULT = 100;
    public static final boolean SORT_PARALLEL_DEFAULT = true;
    public static final boolean INDEX_ONLY_DEFAULT = true;
    public static final boolean SANITYCHECK_DEFAULT = false;
    public static final boolean EXTERNAL_FIELD_PUSHDOWN_DEFAULT = true;
    public static final boolean SUBPLAN_MERGE_DEFAULT = true;
    public static final boolean SUBPLAN_NESTEDPUSHDOWN_DEFAULT = true;
    public static final boolean MIN_MEMORY_ALLOCATION_DEFAULT = true;
    public static final boolean ARRAY_INDEX_DEFAULT = true;
    public static final boolean CBO_DEFAULT = true;
    public static final boolean CBO_TEST_DEFAULT = false;
    public static final int CBO_MAX_JOINS_DEFAULT = 15;
    public static final int CBO_MAX_JOINS_UPPER_BOUND = 19;
    public static final boolean FORCE_JOIN_ORDER_DEFAULT = false;
    public static final boolean REWRITE_DISJUNCTION_DEFAULT = false;
    public static final boolean AGGREGATE_DISTINCT_HASH_DEFAULT = true;
    public static final String QUERY_PLAN_SHAPE_ZIGZAG = "zigzag";
    public static final String QUERY_PLAN_SHAPE_LEFTDEEP = "leftdeep";
    public static final String QUERY_PLAN_SHAPE_RIGHTDEEP = "rightdeep";
    public static final String QUERY_PLAN_SHAPE_DEFAULT = QUERY_PLAN_SHAPE_ZIGZAG;
    public static final int EXTERNAL_SCAN_BUFFER_SIZE =
            StorageUtil.getIntSizeInBytes(8, StorageUtil.StorageUnit.KILOBYTE);
    public static final boolean BATCH_LOOKUP_DEFAULT = true;
    public static final boolean COLUMN_FILTER_DEFAULT = true;
    public static final boolean ORDERED_FIELDS = true;
    public static final int MAX_VARIABLE_OCCURRENCES_INLINING_DEFAULT = 128;
    public static final int HASH_BASED_OR_THRESHOLD_DEFAULT = 40;
    public static final int MAX_EXPRESSION_TREE_SIZE_DEFAULT = 100;
    public static final int COMMON_EXPRESSION_LIMIT_DEFAULT = 100;
    public static final int HDFS_SPLIT_PARALLEL_DEFAULT = Runtime.getRuntime().availableProcessors();
    public static final boolean QUERY_PLAN_CACHE_DEFAULT = true;
    /**
     * Ceiling on {@code num_clusters}: the k-means that trains the index holds every centroid in memory,
     * so the cluster count is what bounds the memory a build takes. A backstop rather than a
     * recommendation — a build normally uses sqrt(rows per storage partition), far below this.
     */
    public static final int DEFAULT_VECTOR_INDEX_MAX_NUM_CLUSTERS = 65536;
    public static final boolean INTERACTIVE_MODE_DEFAULT = false;
    public static final boolean BLOCKING_MODE_DEFAULT = false;
    public static final boolean PLAQUE_ENABLED_DEFAULT = false;
    public static final boolean PLAQUE_PROPAGATION_DEFAULT = true;
    public static final int PLAQUE_PROPAGATION_INTERVAL_DEFAULT = 5000;
    public static final boolean PLAQUE_PUSH_THROUGH_JOIN_DEFAULT = true;
    // MAX/MIN: drop a row that cannot beat the best value inside the scan
    public static final boolean PLAQUE_ROW_FILTER_DEFAULT = true;
    // A scan whose row filter drops rows hands on what it kept before each skip decision (leaf, file)
    public static final boolean PLAQUE_SCAN_FLUSH_DEFAULT = true;
    public static final int PLAQUE_EAGER_BATCH_SIZE_DEFAULT = 32;
    // seen-set of the DISTINCT filter: hash | flat | roaring
    public static final String PLAQUE_DISTINCT_SET_DEFAULT = "roaring";
    // 0 observer only, 1 + tuple filter at the scan, 2 + file skip by range, 3 + row-group skip by dictionary
    public static final int PLAQUE_DISTINCT_LEVEL_DEFAULT = 4;
    public static final int PLAQUE_DISTINCT_NOTINMAX_DEFAULT = 10_000;
    public static final String PLAQUE_DISTINCT_FLUSH_DEFAULT = "fj";
    // helper structure: off | j | b | c1 | c2
    public static final String PLAQUE_HELPER_DEFAULT = "off";
    public static final int PLAQUE_HELPER_WALK_DEFAULT = 1000;
    public static final int PLAQUE_HELPER_MAXKEYS_DEFAULT = 0;
    // memory limit in bytes of one GROUP BY MAX/MIN group-bound store (one query, one node)
    public static final int PLAQUE_GROUPBY_MEMORY_DEFAULT = 256 * 1024 * 1024;
    public static final int PLAQUE_HELPER_MAXLIST_DEFAULT = 4_000_000;
    public static final int PLAQUE_HELPER_BLOOMBITS_DEFAULT = 10;
}
