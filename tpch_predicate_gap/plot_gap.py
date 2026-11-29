"""Draw the per-query gap figure. Usage: plot_gap.py <sf> <out.pdf>
One row per query on a log axis: a dot per level, a thin line joining them, and a thick segment for the
gap between full semi-join reduction and the minimum."""
import csv
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

sf, out = sys.argv[1], sys.argv[2]
rows = list(csv.DictReader(open(f"results/summary_sf{sf}.csv")))
DUCK, SEMI, MINI, GAP, TRACK = "#4d4d4d", "#2a6fbb", "#d1651a", "#f2b98c", "#bbbbbb"

# Linux Libertine is the text font of acmart, so the figure matches the paper
plt.rcParams.update({"font.family": "Linux Libertine O", "font.size": 8, "axes.linewidth": 0.5, "pdf.fonttype": 42,
                     "mathtext.fontset": "custom", "mathtext.rm": "Linux Libertine O",
                     "mathtext.it": "Linux Libertine O:italic"})
fig, ax = plt.subplots(figsize=(3.33, 3.1))
for y, r in enumerate(rows):
    duck, semi, mini = int(r["l2_duckdb_median"]), int(r["l3_semijoin"]), int(r["l4_minimum"])
    ax.plot([min(duck, semi, mini), max(duck, semi, mini)], [y, y], color=TRACK, linewidth=0.7, zorder=1,
            solid_capstyle="round")
    if mini < semi:
        ax.plot([mini, semi], [y, y], color=GAP, linewidth=3.2, zorder=2, solid_capstyle="round")
    ax.scatter([duck], [y], s=15, color=DUCK, zorder=3, linewidths=0)
    ax.scatter([semi], [y], s=15, color=SEMI, zorder=4, linewidths=0)
    ax.scatter([mini], [y], s=15, color=MINI, zorder=5, edgecolors="white", linewidths=0.5)
ax.set_xscale("log")
ax.set_xlim(30, 6e8)
ax.set_ylim(len(rows) - 0.4, -0.6)  # Q1 at the top
ax.set_yticks(range(len(rows)))
ax.set_yticklabels([f"Q{r['query']}" for r in rows], fontsize=7)
ax.set_xlabel("Tuples")
ax.xaxis.set_label_position("top")
ax.xaxis.tick_top()
ax.grid(axis="x", color="#e2e2e2", linewidth=0.4, zorder=0)
ax.tick_params(which="both", length=0, pad=2)
for side in ("top", "right", "bottom", "left"):
    ax.spines[side].set_visible(False)
dot = lambda c, label: plt.Line2D([], [], marker="o", linestyle="", markersize=3.8, color=c, label=label)
handles = [dot(DUCK, "DuckDB scan output"), dot(SEMI, "Full semi-join reduction"), dot(MINI, "Minimum"),
           plt.Line2D([], [], color=GAP, linewidth=3.2, solid_capstyle="round", label="Gap after semi-joins")]
ax.legend(handles=handles, loc="upper center", bbox_to_anchor=(0.46, -0.01), ncol=2, frameon=False,
          handletextpad=0.3, columnspacing=1.0, borderaxespad=0, fontsize=7, handlelength=1.2)
fig.savefig(out, bbox_inches="tight", pad_inches=0.02)
fig.savefig(out.replace(".pdf", ".png"), dpi=300, bbox_inches="tight", pad_inches=0.02)
