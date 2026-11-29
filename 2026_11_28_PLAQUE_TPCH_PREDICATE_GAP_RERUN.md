# 2026-11-28: TPC-H predicate gap, rebuilt and rerun

Written by Claude Code on sensoria-2. Purpose: the paper's introduction quotes this experiment, and the
October code existed only as a zip in a chat. The code and every result are now in `tpch_predicate_gap/`
(working copy with the data files: `/scratch/pratyoyd/baleen_gap`).

## What was run

- DuckDB 1.5.6 (Python package), 8 threads, sensoria-2. DuckDB 2.0.1 does not start on this machine (its
  build needs AVX2; the CPU is a Xeon E5-4640 v2).
- Data: dbgen through DuckDB's tpch extension at SF1 and SF10, generated with one thread so rows are stored
  in dbgen order.
- Queries: the 22 query texts of the tpch extension, unchanged.
- Per query: 6 profiled runs for DuckDB's scan output (every run is in `results/scans_sf*.csv`), then exact
  counts for the other levels. Levels and rules: `tpch_predicate_gap/README.md`.
- Check: all 22 answers at SF1 equal dbgen's reference answers (`results/answers_sf1.csv`). SF10 has no
  reference answers in the extension, so SF10 answers are not checked.

## Results

Tuples summed over a query's relation instances. "DuckDB" is the median of 6 runs of what its table scans
emit; the range is shown where the runs differ. "Semi-join" is full semi-join reduction. "Minimum" is the
tuples the answer depends on.

```
SF1   query        L2 DuckDB (min..max)            L3 semi-join   L4 minimum   L2/L3     L3/L4
  Q1        5,916,591                                5,916,591    5,916,591     1.00       1.00
  Q2        1,604,615                                    2,852          490   562.63       5.82
  Q3          810,868 (810867..810869)                  50,782           85    15.97     597.44
  Q4          308,518                                  197,392      197,392     1.56       1.00
  Q5          525,534                                   21,425       21,425    24.53       1.00
  Q6          114,160                                  114,160      114,160     1.00       1.00
  Q7        1,973,198                                   16,117       16,117   122.43       1.00
  Q8        6,030,462                                   10,702       10,702   563.49       1.00
  Q9        8,321,797                                  670,072      670,072    12.42       1.00
  Q10         219,557                                  201,725          385     1.09     523.96
  Q11         798,561                                   64,154       33,873    12.45       1.89
  Q12         920,623                                   60,087       60,087    15.32       1.00
  Q13       1,634,298                                1,634,298    1,634,298     1.00       1.00
  Q14         275,983                                  139,095      139,095     1.98       1.00
  Q15         225,955                                  461,908           67     0.49    6894.15
  Q16         985,558                                  147,859      147,859     6.67       1.00
  Q17      11,988,328                                   12,380        6,653   968.36       1.86
  Q18       6,189,507                               13,602,426          912     0.46   14914.94
  Q19       1,700,048                                      224          224  7589.50       1.00
  Q20         925,201                                    1,375        1,130   672.87       1.22
  Q21      18,071,992                                  198,716       51,601    90.94       3.85
  Q22       1,580,107                                  472,785      234,573     3.34       2.02
  total    71,121,461                               23,997,125    9,257,791
  DuckDB / minimum = 7.68   semi-join / minimum = 2.59   DuckDB / semi-join = 2.96
  pages of 4096: semi-join touches 92.2%, minimum 62.1% of all pages of the scanned instances
  pages of 122880: semi-join touches 99.7%, minimum 90.0% of all pages of the scanned instances
```

```
SF10   query        L2 DuckDB (min..max)            L3 semi-join   L4 minimum   L2/L3     L3/L4
  Q1       59,142,609                               59,142,609   59,142,609     1.00       1.00
  Q2        8,150,108 (8150108..8151092)                28,309          496   287.90      57.07
  Q3        2,174,444                                  501,209           88     4.34    5695.56
  Q4        3,259,493                                1,976,611    1,976,611     1.65       1.00
  Q5        3,571,076                                  216,459      216,459    16.50       1.00
  Q6        1,139,264                                1,139,264    1,139,264     1.00       1.00
  Q7       19,720,972                                  158,940      158,940   124.08       1.00
  Q8          863,380                                   99,608       99,608     8.67       1.00
  Q9       26,653,925                                6,834,468    6,834,468     3.90       1.00
  Q10      16,881,364                                2,020,138          457     8.36    4420.43
  Q11       8,003,839                                  655,940      327,970    12.20       2.00
  Q12      23,858,942                                  602,712      602,712    39.59       1.00
  Q13      16,345,369                               16,345,369   16,345,369     1.00       1.00
  Q14       2,749,223                                1,374,133    1,374,133     2.00       1.00
  Q15       2,265,715                                4,631,428           87     0.49   53234.80
  Q16       3,094,196                                1,483,482    1,483,482     2.09       1.00
  Q17      60,373,899                                  124,814       65,971   483.71       1.89
  Q18     136,472,103                              135,972,086        1,600     1.00   84982.55
  Q19      16,994,611                                    2,166        2,166  7846.08       1.00
  Q20       9,300,191 (9300190..9300191)                13,197       10,470   704.72       1.26
  Q21     180,673,298 (180673298..180673322)         1,922,440       53,083    93.98      36.22
  Q22      15,801,743 (15801743..15801744)           4,715,013    2,348,526     3.35       2.01
  total   617,489,764                              239,960,395   92,184,569
  DuckDB / minimum = 6.70   semi-join / minimum = 2.60   DuckDB / semi-join = 2.57
  pages of 4096: semi-join touches 91.9%, minimum 54.2% of all pages of the scanned instances
  pages of 122880: semi-join touches 99.5%, minimum 76.7% of all pages of the scanned instances
```

Page counts for the instances used as examples (a page is 4,096 or 122,880 consecutive tuples; 122,880 is
DuckDB's row group size):

| SF | Query, instance | Page size | Pages | Semi-join touches | Minimum touches |
|---|---|---|---|---|---|
| 10 | Q3 `lineitem` | 4,096 | 14,646 | 14,641 (99.97%) | 10 (0.07%) |
| 10 | Q3 `lineitem` | 122,880 | 489 | 489 (100%) | 9 (1.84%) |
| 10 | Q10 `lineitem` | 4,096 | 14,646 | 14,646 (100%) | 92 (0.63%) |
| 10 | Q10 `lineitem` | 122,880 | 489 | 489 (100%) | 86 (17.59%) |
| 10 | Q18 `orders` | 4,096 | 3,663 | 3,663 (100%) | 99 (2.70%) |
| 10 | Q18 `orders` | 122,880 | 123 | 123 (100%) | 62 (50.41%) |
| 10 | Q18 outer `lineitem` | 4,096 | 14,646 | 14,646 (100%) | 100 (0.68%) |
| 10 | Q18 outer `lineitem` | 122,880 | 489 | 489 (100%) | 88 (18.00%) |
| 1 | Q3 `lineitem` | 4,096 | 1,466 | 1,464 (99.86%) | 10 (0.68%) |
| 1 | Q3 `lineitem` | 122,880 | 49 | 49 (100%) | 9 (18.37%) |

## Compared with the October numbers (STATE.md section 9.4)

| Quantity | October | This run |
|---|---|---|
| SF1 DuckDB / semi-join / minimum (tuples) | 70.5M / 24.0M / 9.26M | 71.1M / 24.0M / 9.26M |
| SF1 DuckDB ÷ minimum, semi-join ÷ minimum | 7.6x, 2.6x | 7.7x, 2.6x |
| SF10 DuckDB / semi-join / minimum | 602.6M / 240.0M / 92.2M | 617.5M / 240.0M / 92.2M |
| SF10 DuckDB ÷ minimum, semi-join ÷ minimum | 6.5x, 2.6x | 6.7x, 2.6x |
| Pages touched (4,096), semi-join vs. minimum, SF1 | 92.2% vs. 62.1% | 92.2% vs. 62.1% |
| Pages touched (4,096), semi-join vs. minimum, SF10 | 91.9% vs. 54.7% | 91.9% vs. 54.2% |
| Semi-join ÷ minimum, SF10: Q18, Q15, Q3, Q10 | 84,983x, 53,235x, 5,696x, 4,420x | 84,983x, 53,235x, 5,696x, 4,420x |
| Semi-join ÷ minimum, SF10: Q2, Q21, Q22, Q11, Q17, Q20 | 57x, 36x, 2.0x, 1.9x, 1.9x, 1.3x | 57x, 36x, 2.0x, 2.0x, 1.9x, 1.3x |
| Q3 `lineitem` pages, SF10 | 99.97% vs. 0.07% | 99.97% vs. 0.07% |

The semi-join and minimum levels reproduce exactly. DuckDB's own number is 1% (SF1) and 2.5% (SF10) higher
than in October; it depends on the plan DuckDB picks and on the thread count, and the October thread count
is not recorded.

## Findings

- Full semi-join reduction still leaves 2.6x the minimum at both scale factors.
- 10 of 22 queries have semi-join ÷ minimum above 1: Q2, Q3, Q10, Q11, Q15, Q17, Q18, Q20, Q21, Q22. The
  other 12 have no HAVING, aggregate comparison, MIN/MAX selection or LIMIT, so the two levels are equal by
  construction.
- The gap of the top-k and MAX queries grows with scale: Q18 14,915x to 84,983x, Q15 6,894x to 53,235x,
  Q3 597x to 5,696x, Q10 524x to 4,420x, Q2 5.8x to 57x, Q21 3.9x to 36x.
- With DuckDB's real row group size the page gap is much smaller than with 4,096-tuple pages: over all
  instances at SF10, 99.5% vs. 76.7% of row groups, against 91.9% vs. 54.2% of 4,096-tuple pages.
- DuckDB is below the semi-join level on Q15 at both scale factors (it scans the CTE once; the query has two
  `lineitem` instances) and on Q18 at SF1 (6.2M vs. 13.6M), but not on Q18 at SF10 (136.5M vs. 136.0M).

## Decisions made without being asked

- L3 and L4 rules were reconstructed from the description in STATE.md 9.4. The anti-join rule (outer side
  reduced at the semi-join level; inner side keeps rows matching outer rows that pass everything else) was
  my choice; it reproduces October's Q21 and Q22 numbers.
- 8 threads. 6 profiled runs per query.
- Q11 uses the extension's query text, whose HAVING fraction is 0.0001 at every scale factor (the TPC-H
  specification divides it by the scale factor).
- Row-group-sized pages (122,880) were added next to the 4,096-tuple pages.

## Not verified

- SF10 answers (no reference available).
- Whether rowid order equals dbgen order beyond the first and last rows checked.
- Q5's join is cyclic; its "semi-join" number is the join-result participation count, a lower bound on what
  semi-joins alone leave.

## Defect found while building

- The first version of `ladder.py` failed on the profile's filter field, which is a list for scans with more
  than one pushed filter. Fixed before any result was recorded.

## Which filter causes the gap in each of the 10 queries (SF10)

Checked against the query texts and the per-instance counts in `results/instances_sf10.csv`.

| Query | Filter that semi-joins cannot apply | Kind | Semi-join → minimum (tuples) |
|---|---|---|---|
| Q18 | `HAVING sum(l_quantity) > 300` per `l_orderkey`, then `ORDER BY o_totalprice DESC LIMIT 100` | group SUM vs. constant; top-k on a stored column | 135,972,086 → 1,600 |
| Q15 | `total_revenue = (SELECT max(total_revenue) ...)` over SUM per `l_suppkey` | MAX over group SUMs (top-1 on an aggregate) | 4,631,428 → 87 |
| Q3 | `ORDER BY revenue DESC LIMIT 10`, revenue = SUM per `l_orderkey` | top-k on a group SUM | 501,209 → 88 |
| Q10 | `ORDER BY revenue DESC LIMIT 20`, revenue = SUM per `c_custkey` | top-k on a group SUM | 2,020,138 → 457 |
| Q2 | `ps_supplycost = (SELECT min(ps_supplycost) ...)` per `p_partkey`, then `ORDER BY s_acctbal DESC LIMIT 100` | row vs. per-key MIN; top-k on a stored column | 28,309 → 496 |
| Q21 | `ORDER BY numwait DESC LIMIT 100`, numwait = COUNT per `s_name` | top-k on a group COUNT | 1,922,440 → 53,083 |
| Q22 | `c_acctbal > (SELECT avg(c_acctbal) ...)` | row vs. one scalar AVG | 4,715,013 → 2,348,526 |
| Q11 | `HAVING sum(...) > (SELECT sum(...) * 0.0001 ...)` | group SUM vs. one scalar SUM | 655,940 → 327,970 |
| Q17 | `l_quantity < (SELECT 0.2 * avg(l_quantity) ...)` per `p_partkey` | row vs. per-key AVG | 124,814 → 65,971 |
| Q20 | `ps_availqty > (SELECT 0.5 * sum(l_quantity) ...)` per (`ps_partkey`, `ps_suppkey`) | row vs. per-key SUM | 13,197 → 10,470 |

Split for the two queries with two filters:
- Q18: HAVING alone takes 135,972,086 to 9,983 (624 orders pass). The top-100 then takes it to 1,600. The
  100th answer order ranks 264th by `o_totalprice` among all 15,000,000 orders.
- Q2: the MIN alone takes 28,309 to 22,395. The top-100 then takes it to 496.

Groups before the cutoff: Q3 114,003 orders for 10 answers; Q10 381,105 customers for 20; Q15 100,000
suppliers for 1; Q21 4,009 suppliers for 100.

**Defect in the setup:** Q11 returns 0 rows at SF10, because DuckDB's query text keeps the HAVING fraction at
0.0001 (the specification uses 0.0001 / SF). Its SF10 "gap" of 2.0x is the empty answer. October's 2.0x has
the same cause. Effect on the workload totals: under 0.4%.

**Not measured:** the minimum keeps every matching tuple of an EXISTS or a COUNT(DISTINCT), where one
witness per outer row would do. So this experiment says nothing about saturation.

## Second run, with Q11's fraction scaled (same day)

The October dashboard (claude.ai artifact "TPC-H predicate gap") says Q11's fraction was 0.0001 / SF there.
`ladder.py` now does the same, and SF1 and SF10 were rerun. The CSVs in `tpch_predicate_gap/results/` are
from this second run; the tables above are from the first run and differ only in Q11 at SF10.

- Q11 at SF10: 8,685 answer rows (was 0); minimum 344,048 (was 327,970); semi-join ÷ minimum 1.91 (was 2.00).
- SF10 totals: DuckDB 617,489,764, semi-join 239,960,395, minimum 92,200,647. Ratios 6.70 and 2.60, unchanged.
- SF10 pages of 4,096: semi-join 91.9%, minimum 54.7% (October: 91.9% and 54.7%).
- SF1 is unchanged (the fraction is the same at SF1); all 22 answers match the reference.

Figure 1 of the paper (`figures/tpch-gap.pdf` in the paper repo, commit 8c6b575) is drawn by
`tpch_predicate_gap/plot_gap.py` from `results/summary_sf10.csv` of this run.
