"""TPC-H predicate gap: how many tuples DuckDB's scans emit vs. what a query needs.

Usage: ladder.py <sf> [runs] [query numbers...]
Writes results/instances_sf<sf>.csv, results/scans_sf<sf>.csv, results/answers_sf<sf>.csv.
Levels are defined in README.md.
"""
import csv
import json
import os
import sys

import duckdb

from specs import SPEC

GRANULES = [4096, 122880]  # tuples per "page": a 4K-tuple granule, and DuckDB's row group size
THREADS = 8


def scan_nodes(node, out):
    if node.get("operator_type") == "TABLE_SCAN":
        info = node.get("extra_info") or {}
        out.append((info.get("Table", "?").split(".")[-1], node["operator_cardinality"],
                    info.get("Filters", ""), info.get("Dynamic Filters", "")))
    for child in node.get("children", []):
        scan_nodes(child, out)


def block_counts(con, sql):
    """For a block returning rowid columns: distinct rowids and distinct pages per column."""
    cols = [d[0] for d in con.execute(f"SELECT * FROM ({sql}) LIMIT 0").description]
    exprs = []
    for c in cols:
        exprs.append(f"count(DISTINCT {c})")
        exprs += [f"count(DISTINCT {c} // {g})" for g in GRANULES]
    row = con.execute(f"SELECT {', '.join(exprs)} FROM ({sql})").fetchone()
    width = 1 + len(GRANULES)
    return {c: row[i * width:(i + 1) * width] for i, c in enumerate(cols)}


def same_answer(rows, ref_text):
    """Compare against a '|'-separated reference answer with a header line."""
    ref = [line.split("|") for line in ref_text.strip().split("\n")[1:]]
    if len(ref) != len(rows):
        return False
    for got, want in zip(rows, ref):
        for g, w in zip(got, want):
            try:
                if abs(float(g) - float(w)) > 0.01 + 1e-6 * abs(float(w)):
                    return False
            except (TypeError, ValueError):
                if str(g).strip() != w.strip():
                    return False
    return True


def main():
    sf = sys.argv[1]
    runs = int(sys.argv[2]) if len(sys.argv) > 2 else 6
    queries = [int(x) for x in sys.argv[3:]] or sorted(SPEC)
    con = duckdb.connect(f"tpch-sf{sf}.db", read_only=True)
    con.execute(f"LOAD tpch; SET threads = {THREADS}")
    text = dict(con.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
    refs = dict(con.execute(f"SELECT query_nr, answer FROM tpch_answers() WHERE scale_factor = {float(sf)}").fetchall())
    table_rows = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                  for (t,) in con.execute("SHOW TABLES").fetchall()}
    os.makedirs("results", exist_ok=True)
    suffix = f"sf{sf}" + ("" if len(sys.argv) <= 3 else "_partial")
    f_inst = open(f"results/instances_{suffix}.csv", "w", newline="")
    f_scan = open(f"results/scans_{suffix}.csv", "w", newline="")
    f_ans = open(f"results/answers_{suffix}.csv", "w", newline="")
    w_inst, w_scan, w_ans = csv.writer(f_inst), csv.writer(f_scan), csv.writer(f_ans)
    page_cols = [f"{lvl}_pages_{g}" for lvl in ("l3", "l4") for g in GRANULES]
    w_inst.writerow(["sf", "query", "instance", "table", "l0_raw", "l1_local", "l3_semijoin", "l4_minimum",
                     *[f"table_pages_{g}" for g in GRANULES], *page_cols])
    w_scan.writerow(["sf", "query", "run", "table", "scan_output_rows", "filters", "dynamic_filters"])
    w_ans.writerow(["sf", "query", "answer_rows", "matches_reference"])

    for q in queries:
        sql = text[q].strip().rstrip(";")
        if q == 11:
            # the specification's HAVING fraction is 0.0001 / SF; the extension's text keeps 0.0001
            assert sql.count("0.0001000000") == 1
            sql = sql.replace("0.0001000000", f"{0.0001 / float(sf):.10f}")
        # L2: what DuckDB's scans emit, every run recorded
        for run in range(1, runs + 1):
            plan = json.loads(con.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql).fetchall()[0][1])
            nodes = []
            scan_nodes(plan if isinstance(plan, dict) else plan[0], nodes)
            for table, card, filt, dyn in nodes:
                w_scan.writerow([sf, q, run, table, card, " ".join(str(filt).split()), " ".join(str(dyn).split())])
        # the answer, kept as a temp table for the L4 blocks
        con.execute("DROP TABLE IF EXISTS ans")
        con.execute(f"CREATE TEMP TABLE ans AS {sql}")
        rows = con.execute(sql).fetchall()
        match = same_answer(rows, refs[q]) if q in refs else "no reference"
        w_ans.writerow([sf, q, len(rows), match])
        # L0, L1, L3, L4 per relation instance
        spec = SPEC[q]
        l3, l4 = {}, {}
        for block in spec["l3"]:
            l3.update(block_counts(con, block))
        if spec["l4"] is None:
            l4 = l3
        else:
            for block in spec["l4"]:
                l4.update(block_counts(con, block))
        assert set(l3) == set(l4) == set(spec["inst"]), (q, set(l3), set(l4), set(spec["inst"]))
        for alias, (table, pred) in spec["inst"].items():
            l0 = table_rows[table]
            l1 = con.execute(f"SELECT count(*) FROM {table} WHERE {pred}").fetchone()[0]
            assert l0 >= l1 >= l3[alias][0] >= l4[alias][0], (q, alias, l0, l1, l3[alias], l4[alias])
            w_inst.writerow([sf, q, alias, table, l0, l1, l3[alias][0], l4[alias][0],
                             *[-(-l0 // g) for g in GRANULES], *l3[alias][1:], *l4[alias][1:]])
        for f in (f_inst, f_scan, f_ans):
            f.flush()
        print(f"Q{q}: answer rows {len(rows)}, matches reference: {match}, "
              f"L3 {sum(v[0] for v in l3.values())}, L4 {sum(v[0] for v in l4.values())}", flush=True)


if __name__ == "__main__":
    main()
