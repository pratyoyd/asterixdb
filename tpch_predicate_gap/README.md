# TPC-H predicate gap

How many tuples do DuckDB's table scans pass on, compared with what a query needs?
Rebuilt on 2026-11-28 on sensoria-2 (the October 2026 code existed only as a zip in a chat).

## How to run

```
python3 -m venv venv && ./venv/bin/pip install duckdb==1.5.6   # 2.0.1 needs AVX2, which this CPU lacks
./venv/bin/python gen.py 1        # dbgen through DuckDB's tpch extension, one thread, rows in dbgen order
./venv/bin/python gen.py 10
./venv/bin/python ladder.py 1 6   # scale factor, number of profiled runs
./venv/bin/python ladder.py 10 6
./venv/bin/python summarize.py 10
```

Queries are the 22 query texts of DuckDB's tpch extension. One change: Q11's HAVING fraction is 0.0001 / SF,
as the TPC-H specification says (the extension's text keeps 0.0001 at every scale factor). `ladder.py` runs with 8 threads.

## What is counted

Work is counted in tuples per *relation instance*: each occurrence of a table in a query, subqueries
included (Q18 has `customer`, `orders`, `lineitem` and the subquery's `lineitem`). A query's number is the
sum over its instances.

| Level | Meaning | How it is computed |
|---|---|---|
| L0 raw | all rows of the table | `count(*)` |
| L1 local | rows passing the instance's own single-table predicates | `count(*)` with the predicate |
| L2 DuckDB | rows DuckDB's scans emit | `EXPLAIN ANALYZE`, sum of `operator_cardinality` over `TABLE_SCAN` nodes |
| L3 semi-join | rows left after full semi-join reduction | `count(DISTINCT rowid)` over the joined block (`specs.py`, `l3`) |
| L4 minimum | rows the answer depends on | same, restricted to the answer (`specs.py`, `l4`) |

L2 details: the count is after filters pushed into the scan and after DuckDB's runtime filters (min/max and
Bloom filters from join build sides, the top-N filter). A predicate DuckDB evaluates in a FILTER above the
scan counts as not applied. DuckDB may scan a table fewer times than the query has instances (Q15's CTE is
scanned once), so L2 can be below L3. L2 is taken 6 times per query; every run is in `scans_sf*.csv`.

L3 rules:
- A tuple stays if it takes part in at least one result of its block's joins, with local predicates
  applied. For acyclic joins this is what a full reducer (Yannakakis) leaves. Q5 has a cyclic join; there
  this count is a lower bound on what semi-joins alone achieve.
- EXISTS and IN subqueries are treated as joins: both sides are reduced.
- An aggregate subquery's input is reduced through its correlation key to the outer rows that survive
  (Q17: `lineitem` rows of the parts that pass the `part` predicates). The comparison with the aggregate is
  not applied.
- Anti-joins (NOT EXISTS, NOT IN) are applied to the outer side. The inner side keeps the rows that match
  an outer row passing every other condition.
- HAVING, comparisons with an aggregate, MIN/MAX selection and LIMIT are not applied.

L4 rules (lineage of the answer):
- Only tuples that some answer row derives from stay.
- SUM, COUNT and AVG keep the whole group; MIN and MAX keep only the rows attaining the extreme
  (Q2: the cheapest `partsupp` rows; Q15: the one supplier with the maximum revenue).
- A scalar aggregate with no correlation (Q11's HAVING threshold, Q22's average) keeps all of its input.
- Anti-join inner sides keep the rows matching outer rows that pass every other condition at this level.
- Queries with no HAVING, aggregate comparison, MIN/MAX selection or LIMIT have L4 = L3.

Pages: a page is a run of consecutive rowids, 4,096 tuples (`*_pages_4096`) or 122,880 tuples, DuckDB's
row group size (`*_pages_122880`). A page counts as touched if it holds at least one surviving tuple.

## Checks

- At SF1 every query's answer is compared with dbgen's reference answer (`tpch_answers()`); see
  `answers_sf1.csv`. There is no reference answer at SF10.
- `ladder.py` asserts L0 >= L1 >= L3 >= L4 for every instance.

## Files

- `specs.py`: per query, the instances and the L3 and L4 SQL.
- `ladder.py`: runs everything, writes `results/instances_sf*.csv` (one row per query and instance),
  `results/scans_sf*.csv` (one row per scan, per run), `results/answers_sf*.csv`.
- `summarize.py`: per-query totals and ratios, writes `results/summary_sf*.csv`.
