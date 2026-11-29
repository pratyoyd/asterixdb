"""Summarise ladder.py output. Usage: summarize.py <sf>. Writes results/summary_sf<sf>.csv and prints totals."""
import csv
import statistics
import sys
from collections import defaultdict

sf = sys.argv[1]
inst = list(csv.DictReader(open(f"results/instances_sf{sf}.csv")))
scans = list(csv.DictReader(open(f"results/scans_sf{sf}.csv")))

per_run = defaultdict(lambda: defaultdict(int))  # query -> run -> scan output rows
for r in scans:
    per_run[int(r["query"])][int(r["run"])] += int(r["scan_output_rows"])

rows = []
for q in sorted(per_run):
    mine = [r for r in inst if int(r["query"]) == q]
    runs = sorted(per_run[q].values())
    tot = lambda col: sum(int(r[col]) for r in mine)
    rows.append(dict(
        sf=sf, query=q, l0_raw=tot("l0_raw"), l1_local=tot("l1_local"),
        l2_duckdb_median=int(statistics.median(runs)), l2_duckdb_min=runs[0], l2_duckdb_max=runs[-1],
        l3_semijoin=tot("l3_semijoin"), l4_minimum=tot("l4_minimum"),
        table_pages_4096=tot("table_pages_4096"), l3_pages_4096=tot("l3_pages_4096"),
        l4_pages_4096=tot("l4_pages_4096"), table_pages_122880=tot("table_pages_122880"),
        l3_pages_122880=tot("l3_pages_122880"), l4_pages_122880=tot("l4_pages_122880")))
with open(f"results/summary_sf{sf}.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)

print(f"SF{sf}   query        L2 DuckDB (min..max)            L3 semi-join   L4 minimum   L2/L3     L3/L4")
for r in rows:
    spread = "" if r["l2_duckdb_min"] == r["l2_duckdb_max"] else f"({r['l2_duckdb_min']}..{r['l2_duckdb_max']})"
    print(f"  Q{r['query']:<3} {r['l2_duckdb_median']:>14,} {spread:<26} {r['l3_semijoin']:>13,} {r['l4_minimum']:>12,}"
          f" {r['l2_duckdb_median'] / r['l3_semijoin']:>8.2f} {r['l3_semijoin'] / r['l4_minimum']:>10.2f}")
T = lambda c: sum(r[c] for r in rows)
print(f"  total {T('l2_duckdb_median'):>13,} {'':<26} {T('l3_semijoin'):>13,} {T('l4_minimum'):>12,}")
print(f"  DuckDB / minimum = {T('l2_duckdb_median') / T('l4_minimum'):.2f}   "
      f"semi-join / minimum = {T('l3_semijoin') / T('l4_minimum'):.2f}   "
      f"DuckDB / semi-join = {T('l2_duckdb_median') / T('l3_semijoin'):.2f}")
for g in (4096, 122880):
    print(f"  pages of {g}: semi-join touches {100 * T(f'l3_pages_{g}') / T(f'table_pages_{g}'):.1f}%, "
          f"minimum {100 * T(f'l4_pages_{g}') / T(f'table_pages_{g}'):.1f}% of all pages of the scanned instances")
