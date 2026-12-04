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
package org.apache.asterix.external.input.record.reader.iceberg;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.apache.asterix.external.util.StringOrder;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.BoundLiteralPredicate;
import org.apache.iceberg.expressions.BoundPredicate;
import org.apache.iceberg.expressions.BoundSetPredicate;
import org.apache.iceberg.expressions.BoundUnaryPredicate;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.Predicate;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * The per-row WHERE filter of an Iceberg scan ({@code compiler.iceberg.rowfilter}): each decoded row is checked against
 * its file's residual (the part of the pushed-down WHERE that the file's partition does not settle) with Iceberg's own
 * row checker, as Iceberg's generic reader does, and a row that fails is dropped before it is converted into an
 * AsterixDB record. The SELECT above the scan stays, so the filter only has to be no stronger than the WHERE:
 * <ul>
 * <li>the pushed filter is already equal to or weaker than the WHERE (file and row-group skipping rely on this);</li>
 * <li>a null value makes Iceberg's comparisons true or false exactly where AsterixDB's WHERE drops the row too, or
 * keeps it (the SELECT then drops it);</li>
 * <li>two comparisons where the two engines can disagree are not tested here ({@link #guard}): an ordering comparison
 * on a string column whose literal has a character at or above U+D800 (AsterixDB orders by UTF-16 unit, Iceberg by
 * code point), and a comparison of a float or double column with zero (AsterixDB: -0.0 = 0.0, Iceberg: -0.0 &lt;
 * 0.0). Both are defence in depth: the filter builder and the numeric literal rewriter already keep them out of the
 * pushed filter.</li>
 * </ul>
 * One instance per reader; not thread-safe.
 */
final class IcebergWhereRowFilter {
    private static final Logger LOGGER = LogManager.getLogger();

    private long tested;
    private long dropped;
    // tasks with no WHERE left for them (no pushed filter, or the partition settles it)
    private int tasksNoWhere;
    // tasks whose filter was guarded down to "true", and tasks with at least one guarded term
    private int tasksGuardedAway;
    private int tasksGuarded;
    private int tasksNotBound;
    private boolean notBoundLogged;

    /**
     * The filter to test the rows of a task against, {@code null} for none. Called once per task, before its read is
     * opened, so that a read path that falls back to another one does not count the task twice.
     */
    Expression filterFor(Expression residual) {
        if (residual == null || residual.op() == Expression.Operation.TRUE) {
            tasksNoWhere++;
            return null;
        }
        return residual;
    }

    /**
     * The rows of one task with the filter applied; {@code rows} itself when {@code rowFilter} or {@code filter} is
     * null.
     */
    static CloseableIterable<Record> apply(IcebergWhereRowFilter rowFilter, Expression filter,
            CloseableIterable<Record> rows) {
        if (rowFilter == null || filter == null) {
            return rows;
        }
        TaskFilter t = rowFilter.new TaskFilter(filter);
        return CloseableIterable.filter(rows, t::keep);
    }

    /**
     * Whether this filter has dropped rows; a PLAQUE file check on the same scan then needs the early send, since the
     * scan's output frames fill more slowly.
     */
    boolean hasDropped() {
        return dropped > 0;
    }

    /** The checker of one task, made on its first row from that row's type; it keeps every row if it cannot be made. */
    private final class TaskFilter {
        private final Expression filter;
        private Evaluator evaluator;
        private InternalRecordWrapper wrapper;
        private boolean off;

        TaskFilter(Expression filter) {
            this.filter = filter;
        }

        boolean keep(Record r) {
            if (off) {
                return true;
            }
            if (evaluator == null && !bind(r.struct())) {
                off = true;
                return true;
            }
            tested++;
            if (evaluator.eval(wrapper.wrap(r))) {
                return true;
            }
            dropped++;
            return false;
        }

        private boolean bind(Types.StructType struct) {
            int[] guarded = new int[1];
            Expression guardedFilter = guard(filter, true, guarded, struct);
            if (guarded[0] > 0) {
                tasksGuarded++;
            }
            if (guardedFilter.op() == Expression.Operation.TRUE) {
                tasksGuardedAway++;
                return false;
            }
            try {
                // case-sensitive, as the scan planning that binds the same filter for file pruning
                evaluator = new Evaluator(struct, guardedFilter, true);
                wrapper = new InternalRecordWrapper(struct);
                return true;
            } catch (RuntimeException e) {
                tasksNotBound++;
                if (!notBoundLogged) {
                    notBoundLogged = true;
                    LOGGER.info("iceberg where row test off for a file: {} does not bind to {}: {}", guardedFilter,
                            struct, e.toString());
                }
                return false;
            }
        }
    }

    /**
     * The filter with every term that may not be tested here replaced by what keeps the result no stronger: "true"
     * where it counts positively, "false" under an odd number of NOTs. {@code struct} gives the column types.
     */
    static Expression guard(Expression e, boolean positive, int[] guarded, Types.StructType struct) {
        switch (e.op()) {
            case AND: {
                And and = (And) e;
                return Expressions.and(guard(and.left(), positive, guarded, struct),
                        guard(and.right(), positive, guarded, struct));
            }
            case OR: {
                Or or = (Or) e;
                return Expressions.or(guard(or.left(), positive, guarded, struct),
                        guard(or.right(), positive, guarded, struct));
            }
            case NOT:
                return Expressions.not(guard(((Not) e).child(), !positive, guarded, struct));
            case TRUE:
            case FALSE:
                return e;
            default:
                if (e instanceof Predicate && needsGuard((Predicate<?, ?>) e, struct)) {
                    guarded[0]++;
                    return positive ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
                }
                return e;
        }
    }

    /**
     * Whether Iceberg's answer for this predicate could drop a row AsterixDB's WHERE keeps: an ordering comparison on a
     * string column with a literal that has a character at or above U+D800 (for any other literal the two orders agree
     * at the first difference), or any comparison of a float or double column with zero (a non-zero literal, NaN
     * included, compares the same in both). A column not in {@code struct} is left alone: binding then fails and the
     * task is not tested.
     */
    static boolean needsGuard(Predicate<?, ?> p, Types.StructType struct) {
        Type type;
        Collection<?> values;
        if (p instanceof UnboundPredicate) {
            UnboundPredicate<?> u = (UnboundPredicate<?>) p;
            Types.NestedField f = struct.field(u.ref().name());
            List<? extends Literal<?>> literals = u.literals();
            if (f == null || literals == null) {
                return false; // unbindable, or isNull / notNull / isNaN / notNaN: no literal
            }
            type = f.type();
            List<Object> v = new ArrayList<>(literals.size());
            for (Literal<?> l : literals) {
                v.add(l.value());
            }
            values = v;
        } else if (p instanceof BoundLiteralPredicate) {
            type = ((BoundPredicate<?>) p).term().type();
            values = Collections.singletonList(((BoundLiteralPredicate<?>) p).literal().value());
        } else if (p instanceof BoundSetPredicate) {
            type = ((BoundPredicate<?>) p).term().type();
            values = ((BoundSetPredicate<?>) p).literalSet();
        } else if (p instanceof BoundUnaryPredicate) {
            return false;
        } else {
            return true; // a predicate of a kind not known here
        }
        boolean floating = type.typeId() == Type.TypeID.DOUBLE || type.typeId() == Type.TypeID.FLOAT;
        boolean ordering = isOrdering(p.op()) && type.typeId() == Type.TypeID.STRING;
        for (Object v : values) {
            if (floating && v instanceof Number && ((Number) v).doubleValue() == 0.0d) {
                return true;
            }
            if (ordering && v instanceof CharSequence && StringOrder.rangeOrdersDifferently((CharSequence) v)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isOrdering(Expression.Operation op) {
        return op == Expression.Operation.LT || op == Expression.Operation.LT_EQ || op == Expression.Operation.GT
                || op == Expression.Operation.GT_EQ;
    }

    long tested() {
        return tested;
    }

    long dropped() {
        return dropped;
    }

    int tasksNotBound() {
        return tasksNotBound;
    }

    int tasksNoWhere() {
        return tasksNoWhere;
    }

    int tasksGuarded() {
        return tasksGuarded;
    }

    int tasksGuardedAway() {
        return tasksGuardedAway;
    }

    void report(int fileTasks) {
        LOGGER.info(
                "iceberg where row test: {} tasks, {} rows tested, {} dropped, {} tasks with no WHERE left, "
                        + "{} tasks with a term left to the SELECT (string order at or above U+D800, or a "
                        + "floating-point zero), {} of them with nothing left to test, {} tasks not bound",
                fileTasks, tested, dropped, tasksNoWhere, tasksGuarded, tasksGuardedAway, tasksNotBound);
    }
}
