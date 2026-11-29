# Baleen: current state

Last updated: 2026-11-29 (section 8: paper introduction note, TPC-H gap rerun and its code added; nothing else changed).

**Two halves.** Sections 1 to 8 are the implementation half, written by Claude Code from the code on branch
`baleen` and the dated notes in this folder. Section 9 is the ideation half (theory, paper, framing, decisions
made in chat) and is to be written by the desktop Project. Each side writes only what it knows and marks what
it is unsure of; neither side rewrites the other's half without the user saying so.

**This file is the shared reference for every Claude surface** (Claude Code on sensoria, the Claude desktop
Project). If a stored memory or an older note disagrees with this file, this file wins. Anything durable (a
decision, a result, a terminology change) is written here or in a dated note next to it, not only in one
surface's memory.

Items marked **(to confirm)** are my reading and have not been confirmed by the user.

## 1. What Baleen is

Baleen is a set of filters that a query learns while it runs. Example: while `SELECT MAX(x)` runs, the best
value of `x` found so far is a bound; any row, page, Parquet row group or data file that cannot beat the bound
is dropped or left unread.

- Built in a fork of Apache AsterixDB (`pratyoyd/asterixdb`, branch `baleen`), for two storage formats: native
  columnar datasets and Apache Iceberg tables (Parquet).
- **Baleen** is the project name. **PLAQUE** (Predicate Learning at Query Time) is the older internal name; it
  stays in class names (`PlaqueRewriteRule`), settings (`compiler.plaque.enabled`) and file names.
- **SmartRabbit** (interactive query processing) lives in the same fork but is a separate project. Do not bring
  it up unless the user does.

## 2. Terms

From the theory notes (`2026_11_21_PLAQUE_BALEEN_THEORY.pdf`, glossary in appendix A):

| Term | Meaning |
|---|---|
| Advancing bound | The value a group's answer is already known to reach; it only tightens during the query |
| Skip point | A place in the plan where a tuple or granule is tested against the bound |
| Granule | A physical unit that can be dropped at once: row, page (mega leaf node), row group, file |
| Envelope | What is known about a granule without reading it (min/max, dictionary) |
| Ceiling | The best score a tuple or granule could reach, computed from its envelope |
| Vestigial | An input that can no longer change the answer. Pruned is the action; invalidated (cannot beat the bound) and saturated (the group is already complete) are the two reasons |
| Saturation | A group whose answer no longer depends on unread input (DISTINCT, EXISTS, LIMIT) |

The implementation notes use plainer words for the same things: "best value so far" (the bound), "page skip",
"file skip", "row test", "tuple filter".

The writing rules for these terms (for example: always "advancing bound", never "order" in TPC-H or
grouping text) are in section 9.1.

## 3. What is built

Filter ids are those of `2026_11_21_PLAQUE_LONG_TERM_FILTER_PLAN.md`.

| Id | Filter | What the rule accepts | Native columnar | Iceberg |
|---|---|---|---|---|
| E1 | Scalar MAX / MIN | The only aggregate, one column; crosses inner and left outer joins | Page skip (not on string columns), row test in the scan, scan flush | File and row-group skip, row test, scan flush |
| E2 | MAX / MIN of `a ± b` across a join | Binary add or subtract | Page and exchange filter | Tuple filter only (1.25x) |
| E3 | Top-K of `a ± b` across a join | DESC only, one sort key, inner join | Built; results checked 2026-11-24, no benchmark since the upstream merge | Not built |
| E4 | Theta join | One comparison between two columns | Benchmarked | Benchmarked |
| E5 | GROUP BY MAX / MIN | One group key, the only aggregate | Tuple filter; page skip only for a numeric key declared without `?`, on clustered layout | Tuple filter only |
| E6 | DISTINCT | One expression, probe side | Levels 1, 2, 4 | Levels 0 to 4 |
| R1a | Row test inside the scan for scalar MAX / MIN | see E1 | Any top-level field, any type | int, long, float, double |

Settings (all per query, sent as `SET` statements): `compiler.plaque.enabled`, `compiler.plaque.rowfilter`
(MAX/MIN row test), `compiler.plaque.scanflush` (scan sends kept rows before deciding on the next leaf or
file). All default to true. "Baleen off" always means the same build with `compiler.plaque.enabled` false.

Plain Top-K on one column is **not** matched today (read from the rule, not run).

Since 2026-11-24 every filter is attached only when (`2026_11_24_PLAQUE_WHEN_FILTERS_APPLY.md`, section 1): the
learning operator computes nothing else from the rows; it is not inside a nested plan (aggregate of a multi-key
GROUP BY, correlated subquery); only row-passing operators lie between the drop point and it (not ORDER, LIMIT,
GROUP BY, window, UNION). Native leaf skipping additionally needs a declared, non-string field of the scan it is
attached to. User's direction that day: where native storage cannot support a filter (string min/max is a
4-character prefix, no null count per leaf), the filter is off there; storage is not changed for it.

## 4. Headline results

TPC-H scale factor 10, one server, 1 cluster controller + 4 node controllers in one JVM. Medians of 6 runs,
seconds. Every Baleen-on run returned the same result as Baleen off.

Native columnar and Iceberg, 2026-11-22 (`2026_11_22_PLAQUE_R1A_RESULTS.md`, `2026_11_22_PLAQUE_SCAN_FLUSH_RESULTS.md`):

| Query | Baleen off | Page skip only | Row test, no flush | Row test + flush |
|---|---|---|---|---|
| N1 native MAX, no WHERE | 23.5 | 0.11 | 0.61 | 0.10 |
| N2 native MAX, WHERE | 15.8 | 0.17 | 2.82 | 0.12 |
| N3 native MIN string, WHERE | 31.7 | 35.1 | 12.3 | 11.9 |
| N6 native DISTINCT, WHERE | 245.4 | 31.7 | 11.3 | 10.4 |
| I1 Iceberg MAX, no WHERE | 19.1 | 2.77 | 3.08 | 0.59 |
| I2 Iceberg MAX, WHERE | 30.3 | 4.12 | 5.05 | 1.08 |
| I5 Iceberg MAX over a join | 38.7 | 13.5 | 12.0 | 9.9 |
| I6 Iceberg DISTINCT, WHERE | 336.2 | 4.75 | 0.70 | 0.69 |

Iceberg, all experiments of 15 to 22 November (`2026_11_23_PLAQUE_ICEBERG_EXPERIMENTS_SUMMARY.md`, also as PDF):

| Query shape | Baleen off | Baleen on | Speedup |
|---|---|---|---|
| `MAX(l_suppkey)`, single table | 19.1 | 2.5 | 7.76x |
| `MAX(l_suppkey)` over a join | 36.1 | 11.1 | 3.27x |
| `GROUP BY` with `MAX` | 56.9 | 30.0 | 1.90x |
| Theta join, `COUNT(*)` | 22.4 | 3.8 | 5.89x |
| `MAX(l_extendedprice)` | 19.1 | 0.59 | 32.4x |
| `DISTINCT l_shipmode`, join | 203.8 | 9.4 | 21.65x |
| `DISTINCT l_shipmode`, no join | 402.5 | 0.4 | 919x |
| `MAX(a - b)` across a join (3 runs) | 57.0 | 45.6 | 1.25x |
| `MIN` of a string column with `WHERE` | 32.0 | 30.1 | 1.06x |

The last two rows are where Baleen does little on Iceberg today.

### Helper structure, state on 2026-11-26 evening (details: 2026_11_26_PLAQUE_HELPER_STRUCTURE_ROUND1.md, sections 10 to 13)

- Three fixes built, tested, installed, not committed: Iceberg Part read by 3 readers (table property), one Bloom
  test per row on native, Iceberg readers leave an open file at the stop. Server log: build_logs/asterix_helper4.log.
- Smaller test (Q2, Q4, Q6, native and Iceberg, A/J/B, 6 runs): Iceberg B 8.0/7.6/8.5 s -> 2.2/3.6/2.3 s. Results in
  build_logs/helper_fixes_2026_11_26. The stopped full rerun (helper_round1b_2026_11_26, 91 runs) is not used.
- J slower than Baleen off on native: mainly the scan's early hand-on at every page (compiler.plaque.scanflush),
  which is useless with the Bloom filter alone. Not fixed yet.
- Alive keys (the inverse test), agreed by the user and built 2026-11-27, not committed: details in
  2026_11_27_PLAQUE_HELPER_ALIVE_KEYS.md, HLD and LLD amendments of that date. Level 1 (BIGINT keys, 64-bit Roaring
  bitmap) built for C1 and C2; level 2 (sorted positions for strings and other types) agreed, not built.
  Server runs this build, log build_logs/asterix_helper7.log.
- C test at scale factor 10 (Orders join on Iceberg, build_logs/helper_alive_sf10_2026_11_27): A 36.9 s, B 29.7 s,
  C1 walk 1000 52.8 s, C2 55.6 s. C skips 22 to 27 of 30 Lineitem files but the walk and the list cost more than
  that saves on a 15-million-row R. Open design question for the user: walk back-off or walking only alive keys.
- Scale factor 100 Iceberg tables loaded 2026-11-27: baleen_ice.lineitem_100 (301 files), orders_100 (75),
  part_100 (10). Experiments running since 02:38 on 2026-11-27 in build_logs/helper_sf100_2026_11_27 (driver.sh,
  three phases, C configurations last, stops at the first failed run; file STOPPED says so if it did).
  User's rule for this run: do not increase any memory.
  Phase 1 (A, J, B) done 12:56, 126 measured runs, all correct; tables in section 9 of
  2026_11_27_PLAQUE_HELPER_ALIVE_KEYS.md. B against A: Q1 16.8x, Q2 17.4x, Q4 14.2x, Q6 20.9x (stop fires, 289 to
  297 of 301 Lineitem files skipped); Q7 1.08x (61 to 72 files skipped); Q3 0.95x and Q5 0.99x (no file skipped).
  J against A: 0.90x to 1.03x. Phase 2 STOPPED at 17:13 on the first failed run: Q7, C1 walk 100000, run 1 timed out at 7200 s (section 10
  of that note; Q1, Q2, Q3, Q4, Q6 complete for the C configurations, Q5 and phase 3 not run). Cause found in
  thread dumps: the dead-key set copies itself once per recorded key when one copy takes longer than 20 ms
  (PlaqueDistinctState Roaring.record). Not fixed. The timed-out job 0.324 and an unrecorded job 0.325 (Q7 C2)
  were left running on the server; nothing restarted. Open checks: sections 8 and 9 of that note.

## 5. Defects found in query shapes not run before

Every result in section 4 and in the dated notes is valid: each Baleen-on run was checked against Baleen off.
The items below were found on 2026-11-23 by code review and by trying shapes and data that no benchmark had
used (negative doubles, `a + b`, `b - a`, null group keys, a second aggregate). They limit which new queries
can be run today, not what was measured.

| Item | State |
|---|---|
| GROUP BY MAX/MIN next to another aggregate (`MAX(v), COUNT(*)`): the other aggregate sees filtered rows | Fixed 2026-11-24 (no filter in that shape), **not committed** |
| GROUP BY on two keys with MAX/MIN: the scalar filter ran inside the GROUP BY with one best value for all groups. Found 2026-11-24 by a 55-query shape survey; not a shape that was benchmarked | Fixed 2026-11-24, **not committed** |
| Cross-table MIN can track a maximum (shared state created with `isMax = true`) | Fixed 2026-11-24, **not committed**; `MIN(b - a)` now drops 1.6 of 3.0 million probe rows |
| GROUP BY row filter drops almost nothing with 1,000 groups (`GROUP BY p.k` on the test table) | Open, not investigated; results correct |
| Cross-table bound: rounding in the last digit, bound taken over only some build partitions, Long extremes | Open from the review |
| Double columns compared by bit pattern in the page filters (wrong skip on negatives) | Fixed, committed `c3cf0e088b` |
| `MAX(a + b)`, `MAX(b - a)` bounds, GROUP BY string keys, null group keys, ghost rows after a skipped last leaf | Fixed 2026-11-23 evening, **not committed**, no 6-run benchmark, not reviewed |

Details: `2026_11_23_PLAQUE_DOUBLE_PAGE_FILTER_FIX.md`, `2026_11_23_PLAQUE_WRONG_SKIP_FIXES.md`,
`2026_11_24_PLAQUE_WHEN_FILTERS_APPLY.md` (64-query shape survey: all 192 runs equal Baleen off on the final build).

Narrowing since 2026-11-23, row filters unaffected: no native page skipping on any string column (group key or
MAX/MIN value; the user's decision of 2026-11-24), none for group fields that are optional or undeclared.

## 6. Roadmap

Order set by the user on 2026-11-21; full table in `2026_11_21_PLAQUE_LONG_TERM_FILTER_PLAN.md`.

1. R1a row test for scalar MAX / MIN: **done 2026-11-22**
2. **G1** plain Top-K (DESC and ASC, with and without a join): **next**
3. **G2** Top-K with OFFSET
4. **G3** cross-table MAX / MIN and Top-K of `a ± b` on Iceberg
5. **I1** groups ranked by their key, **I3** rank window with a cutoff, **I2** DISTINCT ORDER BY LIMIT
6. The S block: EXISTS / IN, LIMIT, DISTINCT LIMIT, `HAVING COUNT`, `COUNT(DISTINCT)` (order inside the block
   is a proposal **(to confirm)**)
7. After most single filters exist: several filters in one query, then helper structures and plan changes

Scope for now: no helper structure carried from the build side to the probe, no plan change. Every filter is
built for native columnar and Iceberg and pushed as far down as it can go.

**Helper structure, design only (2026-11-25).** The user asked for a design discussion of helper structures
ahead of their place in the order. Result: `2026_11_25_PLAQUE_HELPER_STRUCTURE_HLD.md`, for review, nothing
built or run. Decided by the user that day: a dead R row is one that is invalidated or saturated; the scan of S
is sent dead keys, held in the same kind of set DISTINCT uses; every joined S row makes its key dead; keys that
died unseen are found by a walk of the join's R rows every so many joined rows; baseline is Baleen off; scale
is tested by shrinking the helper structure's memory at scale factor 10; the engine's default operator memory
is not a reference. Later the same day the user settled the remaining design and test decisions; they are listed
at the top of that note, with one item deferred (an analysis with a Bloom filter of live keys). Whether building
it moves forward in the order above is not decided **(to confirm)**.

The same day the user asked for the LLD, the implementation and a code review. State at the end of the day
(`2026_11_25_PLAQUE_HELPER_STRUCTURE_PROGRESS.md`): built behind `compiler.plaque.helper` (default `off`), unit
tested, reviewed by the code-reviewer; **not run on the server, not committed**. Next, after the user's sign-off:
restart with the new code, plan and correctness checks, loading, then the four test rounds of the HLD.

2026-11-26 (`2026_11_26_PLAQUE_HELPER_STRUCTURE_ROUND1.md`): the user agreed to the review's fixes except B8 and
decided the open points (Bloom filter sized from R's keys; sorted list under the memory limit; two limits
accepted). Fixes built, reviewed a second time, unit tested, installed; server restarted on the same storage.
The helper attaches in all 24 plans checked (Q1 to Q6, native and Iceberg, steps J and C1). Iceberg `part` at
scale factor 10 loaded as `baleen_ice.part`. **Round 1 started 00:59** (516 runs, output in
`/scratch/asterixdb_eightynode/build_logs/helper_round1_2026_11_26/`) and **ended 04:16**: all 516 runs
recorded, every measured run equals Baleen off. B (dead check at the join plus stop) is 5x to 11x faster than
Baleen off on native Q1, Q2, Q4, Q6 and about 4x on Iceberg; the dead-key set (C1) and the sorted list (C2)
add nothing on top of B in this round and are often slower; the Bloom filter alone (J) is slower than Baleen
off on native; Q5 (never saturated) is slower in every configuration, 424 s with a walk every 1,000 joined rows.
Tables, counters, what is explained and what is guessed: section 9 of the day note. The sorted list has its own
limit since about 04:40 (`compiler.plaque.helper.maxlist`, built, tested, installed; server log
`build_logs/asterix_helper2.log`). Still **not committed**. Open for the user: the proposed checks and design
changes of section 9.5 and 9.6; rounds 2 to 4; scale factor 100 on Iceberg.

Found that day: the `.gitignore` line `plaque/` also hides the source package `operators/plaque/`, so
`PlaqueDistinctState.java`, `PlaqueDistinctRuntimeFactory.java` and two test classes have never been in git.

Target benchmark queries: TPC-DS Q37/Q82, Q16/Q94/Q95, Q10/Q35/Q69, Q14 `cross_items`, Q7/Q15/Q26/Q27; TPC-H
Q18; TPC-DS Q84; LDBC IC9/IC2; H2O q8. Most reach their full gain only with a helper structure or a plan change.

Waiting for the user:

- Scan flush cost of +9 % on one high-cardinality DISTINCT query (H2): leave, or send early only when few rows
  were kept
- Left outer joins crossed on both sides by the row test: confirm
- Where R1b, R1c, R1d (row test for cross-table, theta, GROUP BY) go in the order
- Commit of the 2026-11-23 evening and 2026-11-24 changes (one uncommitted change set, not reviewed, no 6-run benchmark)
- Whether the one-line change in the storage cursor (rows emitted after a skipped last leaf) stays, given "no point trying to fix storage"

## 7. How the work is done

Per filter: read what the code already has, high-level design, low-level design (both discussed with the
user), implementation and unit tests, experiment plan approved before running, benchmark, dated write-up.

- **Benchmarks:** 6 runs per configuration including Baleen off; full query text with `SET` statements; every
  run recorded; raw tables before interpretation.
- **Reports** end with two lists: "Decisions I made without asking" and "Stated but not verified".
- **No narrowing shortcuts:** a filter must not silently switch off in a common query shape (a WHERE on the same
  table, a second aggregate, a nullable column). Build the general case or ask first with an example query.
- **Write-ups:** one per working day in this folder, named `<YYYY_MM_DD>_PLAQUE_<TOPIC>.md`.

## 8. Where things are

| What | Where |
|---|---|
| Code | sensoria-2, `/scratch/asterixdb_eightynode/asterixdb_v3`, branch `baleen` (remote `origin` = `pratyoyd/asterixdb`) |
| Design notes and results | `plaque/` in that tree: a worktree of the orphan branch `plaque-docs`, ignored on the code branch |
| Theory notes | `2026_11_21_PLAQUE_BALEEN_THEORY.pdf` (sections 16 to 18: plan changes, vestigiality, saturation) |
| Benchmark-target report | `2026_11_21_PLAQUE_WHERE_BALEEN_WINS.pdf` |
| Iceberg summary for the paper | `2026_11_23_PLAQUE_ICEBERG_EXPERIMENTS_SUMMARY.md` / `.pdf` |
| Latest day notes | `2026_11_26_PLAQUE_HELPER_STRUCTURE_ROUND1.md` (review fixes, first server runs, round 1 results), `2026_11_25_PLAQUE_HELPER_STRUCTURE_PROGRESS.md` (day summary), `2026_11_25_PLAQUE_HELPER_STRUCTURE_HLD.md`, `2026_11_25_PLAQUE_HELPER_STRUCTURE_LLD.md`, `2026_11_24_PLAQUE_WHEN_FILTERS_APPLY.md`, the two `2026_11_23_*` fix notes |
| Paper introduction, state and decisions | `2026_11_28_PLAQUE_PAPER_INTRODUCTION.md`: what each paragraph says, Figure 1, the 22 references, what the PLAQUE paper contains, the user's decisions, open points |
| TPC-H predicate gap (the experiment behind the introduction's paragraph 3 and Figure 1) | `2026_11_28_PLAQUE_TPCH_PREDICATE_GAP_RERUN.md`; code and every CSV in `tpch_predicate_gap/` (`README.md` there has the rules and how to run); working copy with the data files in `/scratch/pratyoyd/baleen_gap`. This replaces the October zip mentioned in section 9.4 |
| PLAQUE paper text | Chapter 4 of `Yiming_s_PhD_Thesis_final.pdf` at the top of the code tree |
| Paper source (LaTeX) | Not in this repo. sensoria-2, `~/baleen-paper`: its own git repo, `paper.tex` plus `sections/`. Remote `origin` = Overleaf project `6b05ffe5e84a3d55368276af` (the main copy, co-authors edit there), remote `github` = `pratyoyd/baleen-paper` (private mirror, so the Claude website can read it). PVLDB Vol. 20 template; introduction drafted with Figure 1 and references as of 2026-11-28, other sections empty or in progress on Overleaf. Pull from Overleaf before editing; push to both remotes. Figures are copied in from results here, with the code commit named in the paper commit message. |
| Summer milestones (M1 to M3, theta join, clustered layout) | undated `PLAQUE_*.md` files; older than the upstream merge |

## 9. Ideation half (written by the desktop Project, 2026-11-24)

Sources: the desktop Project's stored notes, the project docs (`baleen_theory.pdf`, the theory `.tex` sections,
`TPCH_PREDICATE_GAP.md`, the "Where BALEEN wins" report, the BALEEN keynote deck) and chats from October and
November. Anything marked **(to confirm)** may be out of date. Implementation numbers from my notes are
dropped; sections 3 to 5 are the reference for those.

Two sentences were reworded by Claude Code on the user's instruction (2026-11-24), in 9.2 "Safety" and 9.6
item 4: the measured results are valid, and the defects in section 5 are in query shapes that had not been run.

### 9.1 Terms and writing rules

Section 2 matches what I have. Additions and rules the user set in chat:

| Term or rule | Meaning |
|---|---|
| Advancing bound | Always this phrase. Never "order bound" |
| Saturation, saturated | The only word for a group or answer that can no longer change. Not "settled" or "complete" |
| Invalidated | The other reason an input is vestigial: it cannot beat the bound |
| Floor τ | The advancing bound itself; τ_g per group |
| Static ceiling source | Zone maps and build-side per-key extrema. Fixed once the build finishes; only τ moves |
| Granule tree | Granules nest (tuple, page, superpage, component, file, relation) |
| T(Γ) | The set of outputs granule Γ can contribute to |
| L_q, U_q | Rank-q bounds computed by walking the envelopes |
| Observer / filter | Observer is where the bound is learned; filter is the skip point that uses it. The observer is not always at the pipeline root (counterexample: LIMIT under a filter) |
| INLJ | The per-row lookup in the rewritten Q18 plan. Not "probe" |

Writing rules: never use "order" in TPC-H or grouping text (it can mean the `orders` table, a group or a sort);
say "group", "l_orderkey value", "sorted by". Draw plans as trees with tables at the leaves, hash join build on
the right. Use real attribute names (`cs_item_sk`, not "the item key"). Benchmarks: median of warm runs.

### 9.2 Theory framing

- **One idea:** an input is *vestigial* when it can no longer change the answer. That happens in two ways,
  invalidation (cannot beat τ) and saturation (its group is already fixed). Every Baleen filter is one of the two.
- **General theorem (in progress, to confirm current form):** top-k over a monotone SPJ expression, lineage sets
  T(r), per-group floor τ_g, page test against the minimum τ_g over the groups a page can touch. `MAX(R)` =
  `MAX` over pages of `MAX(page)` is the base case. Rank join (Ilyas, HRJN / NRA-RJ) is this page test on a
  fully sorted layout, where skipping becomes stopping.
- **Classification used in the advisor deck (late October):** reason (saturation vs. invalidation), target
  (within groups, on group keys, on the aggregate of groups), placement (where the filter can sit, including
  whether a plan change is needed). A 12-axis version was rejected as unworkable.
- **Helper structures are part of the paper** (user, 2026-11-28). They are a ceiling source next to envelopes
  (e.g. per-key min `ps_supplycost` as a ceiling on a `lineitem` row). An earlier line here said the concept was
  argued down; that was Claude's suggestion in the Nov 5 chat, not the user's decision, and is withdrawn.
- **SIP from finished pipelines** (the advisor's objection): resolved by keeping the existing "pipeline answer"
  definition; outputs of finished pipelines count as inputs the current pipeline has already observed.
- **Safety:** stale bounds and loose ceilings only under-prune, never wrongly prune; no synchronization beyond
  eventual delivery. Section 5 lists the defects found so far in query shapes outside the benchmarks.
- **Governing variables:** how extreme the threshold is within the column, and how well the layout lines up with
  it. For MAX, a layout sorted ascending on the aggregate column is the worst case.
- **Set aside:** exact quantiles via two-pass zone maps (late October). Still wanted in the formalism later:
  hierarchical zone maps, GROUP BY through a join (key on build side, aggregate on probe side).

### 9.3 Paper state

- **Venue:** full paper, PVLDB, Feb 1, 2027 deadline **(to confirm)**. DOLAP 2027 short paper is dropped; the
  advisor abandoned it.
- **Framing (October):** Baleen as a way for the optimizer to reason about plans in terms of ranking and
  saturation opportunities, and to cost them. Planned sections: filters by kind of ranking, cost functions for
  ranking in the optimizer, new rewrite rules. Earlier framing (advancing bounds, broken feedback loops in
  parallel block-oriented engines, distributed propagation) is now background, not the lead.
- **Motivating examples** (R small ⋈ S large, filter on S): (1) GROUP BY key + ORDER BY key LIMIT, needs a plan
  change to an R-driven INLJ; (2) ORDER BY SUM over R's column, eager aggregation as a ceiling source;
  (3) saturation, DISTINCT finishing early instead of at the end. Each with the conditions under which the Baleen
  plan wins.
- **Section status, source location:** I don't know. The plan and sections are provisional and change with the
  advisor; the latest Overleaf is the reference. **The user should fill in where the source lives.**
- **Strongest claims so far (from chat):** cross-table `a ± b` bound reduced to a one-column predicate; keyed
  per-group bounds through the build side driving page skips (no prior work found that combines all four parts);
  saturation stopping a fact scan, which no engine documents.
- **Not to be used as a headline:** the 21.8x theta-join page skip (a ceiling case). Any summer number from before
  the upstream merge should be rerun before it is quoted.

### 9.4 DuckDB experiments

- **Stopping scan, TPC-DS Q37 and Q82 (theory notes section 18):** DuckDB 2.0, 2 threads, warm median of runs 2
  to 4. The stopping scan is *emulated*: the query gets only the first N fact rows in stored order, where N is
  where the last candidate item first matches; the answer equals DuckDB's. Results: 1 row group read vs. 13 to
  235; 1.3x to 2.9x over DuckDB with predicate transfer on; the margin grows with scale factor. There is no real
  operator; the harness ran in a chat sandbox and **is not in any repo that I know of (to confirm)**.
- **DISTINCT over a join (same section):** 1,000 groups saturated by row 23,410 of 20 million (0.12%), matching
  the coupon-collector estimate.
- **TPC-H predicate gap (`TPCH_PREDICATE_GAP.md` in the Project, measured 2026-10-14):** how much more work
  DuckDB does than a query strictly needs.
  - *Setup.* DuckDB 1.5.6, dbgen data at SF1 and SF10, all 22 queries checked against dbgen's SF1 reference
    answers. Work is counted as tuples per relation instance, from lineage rewrites with explicit row ids.
    Pages are 4K-tuple granules in dbgen order.
  - *Levels.* L0 raw. L1 local predicates. L2 what DuckDB's scans actually emit (after pushed predicates,
    dynamic min/max and Bloom filters from build sides; predicates evaluated above the scan count as
    unfiltered). L3 full semi-join reduction, i.e. the Yannakakis / predicate-transfer fixpoint. L4a adds the
    final value of each non-top-k operator filter (HAVING, MIN/MAX, comparison to an aggregate) as a known
    predicate. L4b, the minimum, adds the top-k cutoff (SUM/COUNT/AVG keep whole surviving groups, MIN/MAX keep
    only the argmin/argmax rows); this is what a fully converged advancing bound could reach.
  - *Workload totals.* SF1: DuckDB 70.5M tuples, semi-join 24.0M, minimum 9.26M, so DuckDB is 7.6x the minimum
    and the semi-join 2.6x. SF10: 602.6M, 240.0M, 92.2M, so 6.5x and 2.6x. Pages touched, semi-join vs.
    minimum: 92.2% vs. 62.1% at SF1, 91.9% vs. 54.7% at SF10. Q1, Q9 and Q13 dominate the totals and have no
    gap at any level.
  - *Bound gap* (semi-join ÷ minimum, SF10), 10 of 22 queries: Q18 84,983x, Q15 53,235x, Q3 5,696x, Q10
    4,420x, Q2 57x, Q21 36x, Q22 2.0x, Q11 1.9x, Q17 1.9x, Q20 1.3x. Only an operator-induced bound closes it.
  - *Grows with scale.* Top-k gaps grow about 10x from SF1 to SF10 (Q3 597x to 5,696x, Q10 524x to 4,420x,
    Q15 6,894x to 53,235x, Q18 14,915x to 84,983x, Q2 5.8x to 57x, Q21 3.9x to 36x), because top-k lineage
    stays about the same size while the tables grow.
  - *Predicate-transfer gap* (DuckDB ÷ semi-join), largest: Q19 968x, Q20 705x, Q17 484x, Q2 288x, Q7 125x,
    Q21 94x. Plan-dependent: Q8 is 564x at SF1 but 8.7x at SF10.
  - *Semi-joins save join work, not pages.* Q3 `lineitem` keeps 99.97% of pages at the semi-join level but
    0.07% at the minimum. Only Q19 (7.5%) and Q20 (24%) skip many pages through semi-joins.
  - *DuckDB already transfers IN-subquery results at runtime:* at SF1 Q18's outer `lineitem` and `orders` scans
    fall below the semi-join level, though the HAVING subquery still scans all of `lineitem`; at SF10 its plan
    does not do this.
  - *Code.* `ladder.py` (levels, page mapping, DuckDB profiling, answer check) plus one lineage module per
    query, delivered as a zip in chat. Not in any repo, so the experiment can't be rerun from here as is.
- **Does DuckDB work continue?** Open. In early November the user was weighing AsterixDB against DuckDB as the
  engine. Findings then: DuckDB can take injected plans (`OptimizerExtension`, `LogicalExtensionOperator`) but
  still picks join algorithms itself; `PhysicalTopN` already does zone-map dynamic filtering for one sort key;
  no INLJ operator. AsterixDB accepts hand-built job specs and has join hints. **No decision recorded.**

### 9.5 Decisions and ideas from chat not in any file

Kept:
- Q18 is the main TPC-H case: groupjoin / INLJ rewrite starting from `orders`, zone-map floor on `o_totalprice`
  skips 3,407 of 3,663 `orders` pages. Q3 and Q10 are weak: Q3's gain is join work only, not page I/O, because
  its group finishes only after full aggregation. Q15 and Q21 were left to check.
- Top-k through a dimension sort key (TPC-DS Q7, `i_item_id`): apply Baleen after predicate transfer has run, as
  a further Yannakakis-style pass. The user thinks this is unproposed and wants to state it as a theorem.
- Positioning: Snowflake's pruning (Zimmerer et al.) is equivalent on overlapping query classes; use it as
  evidence of production value, not as something Baleen beats. Baleen's edge is per-group and through-join bounds
  and saturation. Oracle's duplicate-elimination patent is the narrower case of saturation (it needs post-join
  references to be join keys). Rank join needs sorted inputs; Baleen doesn't, but it still visits every page's
  metadata.
- Snowflake, more precisely (2026-11-28, `2026_11_28_PLAQUE_IDEAS_SNOWFLAKE_PRUNING_WAND.md`): its only
  advancing bound is the top-k boundary, for one table feeding one TopK with no pipeline breaker between them;
  join pruning uses a static build-side summary. Its top-k pruning is Block-Max WAND on a single column.
  Baleen's cross-table expression bound is the closer match to multi-list WAND; cite it that way.
- Showcase beyond TPC: semantic / LLM operators (SemBench `DISTINCT city ... WHERE AI.IF(...)`), where saturation
  cuts LLM calls, and remote Iceberg, measured in bytes and dollars.
- Patent: the user considered filing on saturation (DISTINCT over hash join) before publishing **(to confirm)**.

Rejected:
- DOLAP short paper (advisor dropped it); an Iceberg + DISTINCT experiments paper (too narrow).
- Framing Baleen as generally beating Snowflake.
- Leading with the theta-join 21.8x number.

### 9.6 Where this disagrees with sections 1 to 8

1. **Scope vs. paper.** Section 6 says no plan changes and no helper structures for now. The paper's distinctive
   claims (Q18 INLJ rewrite, the cost model, the saturation stopping scan on Q37/Q82) all need a plan change or a
   probe that stops. With the deadline on Feb 1, either the paper leads with what is built (E1 to E6 on native and
   Iceberg), or one plan change gets built before then. This needs a decision.
2. **Engine.** My notes say paper experiments stay on AsterixDB, but the theory notes' saturation evidence is
   DuckDB-only and emulated. The paper can't mix the two without saying so.
3. **Theta-join and summer results.** My notes had 3x NLJ tuple reduction and 9.3x at SF100 (cross-node
   propagation). Section 8 says those predate the upstream merge. Treat them as not current until rerun.
4. **GROUP BY.** My notes had 6.3x clustered / 1.4x normal from the summer (before the upstream merge, see
   item 3). The measured GROUP BY results are valid. A second aggregate next to MAX/MIN (`MAX(v), COUNT(*)`) is
   not supported yet (section 5). The 2026-11-23 change removes page skipping for string group keys longer than
   3 characters, so the clustered number needs a rerun if its group key is such a string.
5. **Distributed propagation.** It was the lead of the old framing; every result in section 4 is one machine,
   4 NCs in one JVM. If the paper still claims anything about propagation, it needs a multi-node run.

## 10. Keeping this file current

- Claude Code updates sections 3 to 6 and 8 together with each day's write-up.
- After an ideation session in the desktop Project, save a short decision note in this folder
  (`<YYYY_MM_DD>_PLAQUE_IDEAS_<TOPIC>.md`: what was decided, why, what was rejected) and, if it changes the
  roadmap or the terms, update sections 2 and 6 here.
