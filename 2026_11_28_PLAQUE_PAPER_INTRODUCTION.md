# 2026-11-28: paper introduction (experiment paragraph, Figure 1, references, contributions)

Written by Claude Code on sensoria-2. Covers the work on the Baleen paper's introduction on 2026-11-28 and
the setup of the paper repo on 2026-11-25. The experiment itself is in
`2026_11_28_PLAQUE_TPCH_PREDICATE_GAP_RERUN.md`; this note is about the paper.

## Where the paper is

- `~/baleen-paper` on sensoria-2, its own git repo. `origin` is the Overleaf project (main copy); `github` is
  the private mirror `pratyoyd/baleen-paper`, which the Claude website reads. The mirror moves only when
  someone pushes to it from sensoria.
- Format: PVLDB Vol. 20 (VLDB 2027), official template (acmart v2.19, `pvldb.sty`), single-blind, 12 pages
  excluding references, deadlines on the 1st of each month until March 1, 2027.
- Authors in the file: Pratyoy Das, Sahil Makhijani, Sharad Mehrotra.
- The Overleaf token is stored on sensoria for `git.overleaf.com`, so pull and push need no prompt.

## State of the introduction (paper commit 94f1c6d, 2026-11-29 02:58)

| Paragraph | State |
|---|---|
| 1, predicates and pushdown | The user's own wording, kept by his decision. Citations added |
| 2, prior work | The user's own wording. Citations added. Not polished |
| 3, the gap measured on DuckDB | Rewritten and agreed sentence by sentence. Refers to Figure 1 |
| 4, contributions | Rewritten. Three contributions; the AsterixDB and Iceberg implementation is a closing sentence |

Paper commits of the day, in order: `df11e35` paragraph 3, `8c6b575` Figure 1, `fb33387` citations and
`references.bib`, `529aaeb` paragraph 4, `413f582` first contribution reworded and count set to three.
Every push was built first: 0 errors, 0 undefined references, 0 undefined citations.
The user then edited the first contribution on Overleaf (`94f1c6d`); the text quoted below includes that edit.

### Paragraph 3 as pushed

> Despite this progress, query engines still read and process far more data than a query needs. To estimate 
> this gap, we ran the 22 TPC-H~\cite{tpch} queries on DuckDB~\cite{raasveldt2019duckdb} at scale factor 10. 
> For each query, we counted the tuples that the table scans of the query pass on to the rest of the plan. We 
> compare this count with two reference points. The first reference point is full semi-join 
> reduction~\cite{bernstein1981semijoins}, which removes every tuple without a join partner before any join 
> runs. Sideways information passing and Yannakakis-style methods can remove at most these tuples. The second 
> reference point is the minimum, which keeps only the tuples that directly contribute to the answer. For 
> example, for a query that returns the top 10 tuples that satisfy a condition, the minimum keeps only these 
> 10 tuples. Over the 22 queries, the scans of DuckDB produce 617 million tuples, 6.7 times the minimum of 92 
> million tuples (Figure~\ref{fig:tpch-gap}). Full semi-join reduction lowers the count to 240 million 
> tuples, 2.6 times the minimum. The difference between full semi-join reduction and the minimum comes from 
> 10 of the 22 queries. Each of these 10 queries contains a filter that compares tuples against a result that 
> the query itself computes. The result is either an aggregate, as in a HAVING clause or a comparison with a 
> subquery, or the $k$-th highest value of an ORDER BY with a LIMIT $k$. Semi-join reduction applies join 
> conditions only, so it leaves the tuples that these filters exclude. For example, Q18 returns the 100 
> orders with the highest total price among the orders whose total quantity exceeds 300. Full semi-join 
> reduction leaves 136 million tuples for Q18. However, the answer of Q18 depends on 1,600 tuples. The engine 
> can avoid most of the remaining tuples with a predicate that the engine learns during execution. After the 
> engine has found 100 orders whose total quantity exceeds 300, an order with a lower total price than all of 
> these 100 orders cannot appear in the answer. The lowest total price among the 100 orders thus becomes a 
> predicate on \texttt{o\_totalprice}, and the scan of \texttt{orders} skips every page whose maximum total 
> price is below this price. Note that an engine cannot always reach the minimum. The result that excludes a 
> tuple may become known only after the engine has processed that tuple. Computing the result earlier can 
> require extra work or a different plan. An optimizer therefore has to compare what a predicate saves with 
> what the predicate costs to obtain.

### Paragraph 4 as pushed

> In this paper, we present \system. \system learns predicates in a variety of query shapes, including ones 
> that no prior system covers, plans queries around the learned predicates, and applies the learned 
> predicates down to the storage layer. \system makes three contributions. First, we present the first ever 
> study of predicate learning opportunities. Prior systems came across such opportunities one operator at a 
> time. We identify query conditions that render parts of the input vestigial as the query continues 
> processing. This exercise also hands us new filter learning opportunities that no prior system found. 
> Second, \system is the first system which makes the optimizer plan for learned predicates. Existing 
> optimizers are unaware of learned predicates. They therefore miss plans in which a learned predicate prunes 
> far more data, and they do not place a learned predicate at the position in the plan where it prunes the 
> most data. Third, \system introduces {\helper}s, which carry summarized information from one part of a 
> running query to another part. A \helper creates a predicate learning opportunity in a query that otherwise 
> offers no such opportunity. We implement \system in Apache AsterixDB~\cite{alsubaiee2014asterixdb} and push 
> learned predicates into the storage layer of both the native columnar format of 
> AsterixDB~\cite{alkowaileet2022columnar} and Apache Iceberg~\cite{iceberg}, where the learned predicates 
> skip pages, row groups and files during execution.

## Figure 1

- `figures/tpch-gap.pdf` in the paper repo: one row per TPC-H query at SF10 on a log axis, a dot each for
  DuckDB's scan output, full semi-join reduction and the minimum, a thin line joining them, and a thick band
  for the gap between semi-join reduction and the minimum. Font is Linux Libertine, single-column width.
- It follows the "ladder" chart of the October dashboard (claude.ai artifact "TPC-H predicate gap"), without
  the Raw dot.
- Drawn by `tpch_predicate_gap/plot_gap.py` from `results/summary_sf10.csv` of the second run (Q11 fraction
  scaled by the scale factor).

## References

- `references.bib` has 22 entries. 17 were downloaded by DOI from doi.org (Crossref metadata). 5 are built by
  hand: Yannakakis 1981, Moerkotte 1998, Predicate Transfer (CIDR 2024), TPC-H, Apache Iceberg.
- "RPT+" is Qiao, Boncz, Zhang, "Robust Predicate Transfer with Dynamic Execution", PVLDB 19(6), 2026.
- Cited per paragraph: (1) Small Materialized Aggregates, Fine-grained Partitioning, Snowflake warehouse,
  Delta Lake, Iceberg, PushdownDB; (2) Snowflake pruning, PLAQUE, Beeri and Ramakrishnan, Ives and Taylor,
  Yannakakis, Predicate Transfer, RPT, RPT+, Parachute, Yannakakis+; (3) TPC-H, DuckDB, Bernstein and Chiu;
  (4) AsterixDB, its columnar format, Iceberg.
- Sia (SIGMOD 2021) is in the file and not cited: paragraph 2 has no sentence for it yet.
- The user rejected Lookahead Information Passing.

## What the PLAQUE paper contains (read from Chapter 4 of Yiming Lin's thesis)

Source: `/scratch/asterixdb_eightynode/asterixdb_v3/Yiming_s_PhD_Thesis_final.pdf`, sections 4.1 and 4.3.1 to
4.3.6. Sections 4.4 to 4.6 (implementation, placement, pre-learning) were not read.

- One WHEN / IF / THEN rule per operator: MAX and MIN, MAX and MIN with GROUP BY, HAVING, theta join, equi
  join, sideways information passing. Each rule is justified on its own.
- MAX: the first tuple reaching `MAX(a)` creates `a > v`; a larger value replaces `v`.
- GROUP BY MAX: one disjunct per group, kept only for the k largest groups found in a sample.
- HAVING: only `Agg(a) op constant`. A condition is "out-preserving" (once false, stays false) or
  "in-preserving" (once true, stays true). A predicate is learned only from an out-preserving condition that
  has failed; SUM needs all values to be non-negative. In-preserving conditions are defined and not used.
- Not in the chapter: top-k (the words appear only as "top-k largest groups"), ORDER BY, DISTINCT, stopping a
  scan, any general condition from which the rules follow.
- PLAQUE lists as its own contribution that it "places the learned predicates wisely in the given query tree"
  with a partial-order graph (4.5), and it has a pre-learning step that uses the optimizer (4.6).

## Decisions the user made

- Experiment: rerun it; SF10 is the headline scale.
- Paragraph 3: no query named except Q18; no Q3 pages sentence; the Q18 example states the learned predicate.
- No results preview in the introduction until proper experiments are set up.
- Paragraph 1 stays in his wording for now.
- Three contributions; the AsterixDB implementation is not listed as a contribution.
- First contribution: "the first ever study of predicate learning opportunities", prior systems "came across"
  opportunities "one operator at a time".
- "Vestigial": I introduced it in commit `529aaeb`; the user removed that sentence, and brought the word back
  in his own edit `94f1c6d` ("query conditions that render parts of the input vestigial as the query continues
  processing"). His sentence replaces my "We find the property that all of them rest on".
- The user's edit also says "filter learning opportunities" in one place where the rest of the paragraph says
  "predicate learning opportunities". Not changed; to raise with him.
- The number of conditions (invalidation, saturation, maybe a third) is not fixed; do not write "one".
- Rules for work on the paper: edit files and push to Overleaf only when told; propose text in chat first.

## Writing rules learned this day (added to the `sharad-paper-writing` skill or to memory)

- Never the word "none".
- Check the count before writing a number word.
- Contributions are stated strongly, with "first ever" where the user claims it. Removing a promotional
  adjective must not remove the claim: replace it with a statement a reader can check.
- A contribution is one to four short sentences. Building the reader's intuition is the job of the
  paragraphs before it.
- Load `sharad-paper-writing` and `overleaf-paper-pass` before any paper text.

## Open

- Contribution 2 says existing optimizers "do not place a learned predicate at the position in the plan where
  it prunes the most data". PLAQUE claims placement as a contribution. Read thesis sections 4.5 and 4.6 and
  reword before the advisor reads the paragraph.
- Contribution 2 also says Baleen is the first system which makes the optimizer plan for learned predicates.
  STATE.md section 6 says "no plan change" for now and section 9.6 flags the same gap.
- "Including ones that no prior system covers": not checked case by case against Snowflake's four techniques.
- Saturation and bounds that cross a join are not mentioned in the introduction. The gap experiment keeps
  every match of an EXISTS, so it cannot motivate saturation.
- Paragraphs 1 and 2 keep spelling and grammar slips ("upto", "sideway", "These techniques are either work").
- The numbers of paragraph 3 are backed by Figure 1 only per query; the workload totals have no table.
- Page numbers of the Yannakakis 1981 and Moerkotte 1998 entries are from memory.

## Decisions I made without being asked

- Used Crossref and doi.org for BibTeX after DBLP refused scripted requests.
- Left out the Raw dot of the October chart.
- Changed "four contributions" to "three" and gave the closing sentence its subject ("We implement"), in the
  same commit as the first contribution.
- Kept the experiment code outside the paper repo, in `plaque/tpch_predicate_gap/`.

## Defects of mine this day

- Drafted paragraph 3 without loading the writing skill; the user caught the vague wording.
- Guessed the design of the October chart three times before the user sent its link.
- Argued that "first ever study" conflicts with PLAQUE from PLAQUE's title and abstract, without having read
  it. The thesis was in the code repo all along; reading it supported the user's claim.
- An interactive `cp` alias stalled one command for two minutes. Use `command cp -f` on this machine.

## Not committed

Everything in `plaque/` from this day is uncommitted: this note, the rerun note, `tpch_predicate_gap/`, and
the edits to `STATE.md`. The local `plaque-docs` branch is also 3 commits behind `origin/plaque-docs` (the
website's edits to sections 9.2, 9.4 and 9.5), and `STATE.md` has local changes, so that pull needs a merge.
