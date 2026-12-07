"""Draws docs/images/outage-recovery.png from docs/data/outage.csv (written by bench/outage.mjs).
Run: uv run --with matplotlib python bench/chart_outage.py"""
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
rows = list(csv.DictReader(open(ROOT / "docs/data/outage.csv")))
t = [float(r["t_s"]) for r in rows]
written = [int(r["written"]) for r in rows]
accepted = [int(r["accepted"]) for r in rows]
down = [t[i] for i, r in enumerate(rows) if r["endpoint_up"] == "0"]
held = accepted[next(i for i, x in enumerate(t) if x >= min(down))]           # accepted count when the outage began
caught = next(i for i, x in enumerate(t) if x > max(down) and written[i] == accepted[i])  # first sample with no backlog

TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
BLUE, ORANGE = "#257de0", "#f47230"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11, "text.color": TEXT, "axes.labelcolor": MUTED,
                     "xtick.color": MUTED, "ytick.color": MUTED})

fig, ax = plt.subplots(figsize=(7.2, 3.6), dpi=200)
ax.axvspan(min(down), max(down) + 0.5, color="#f2f2f2", lw=0)
ax.text((min(down) + max(down)) / 2, max(written) * 0.78, "endpoint answering 503", ha="center", va="top", color=MUTED, fontsize=10)
ax.plot(t, written, color=BLUE, lw=2, solid_capstyle="round", label="written to Kafka")
ax.plot(t, accepted, color=ORANGE, lw=2, solid_capstyle="round", label="accepted by the endpoint")
# direct labels (orange is under 3:1 on white, so it is always labelled in text ink)
ax.text(t[-1] + 0.8, written[-1] + 140, f"{written[-1]:,} written, {accepted[-1]:,} accepted", color=TEXT, fontsize=10, va="bottom", ha="right")
ax.text((min(down) + max(down)) / 2, held - max(written) * 0.12, "accepted by the endpoint: held, not lost", color=TEXT, fontsize=10, va="top", ha="center")
ax.annotate(f"backlog cleared in {t[caught] - max(down) - 0.5:.1f} s", xy=(t[caught], accepted[caught]),
            xytext=(t[caught] + 4, accepted[caught] - max(written) * 0.22), color=TEXT, fontsize=10,
            arrowprops={"arrowstyle": "-", "color": MUTED, "lw": 1})
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
for s in ("left", "bottom"):
    ax.spines[s].set_color(GRID)
ax.grid(axis="y", color=GRID, lw=0.8)
ax.set_axisbelow(True)
ax.legend(loc="upper left", frameon=False, fontsize=10, handlelength=1.6)
ax.set_xlim(0, t[-1] + 1)
ax.set_ylim(0, max(written) * 1.08)
ax.set_xlabel("seconds")
ax.set_ylabel("records")
ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{int(v):,}"))
ax.set_title("A 20-second endpoint outage: every record still arrives", loc="left", fontsize=12, color=TEXT, pad=10)
fig.tight_layout()
out = ROOT / "docs/images/outage-recovery.png"
fig.savefig(out, facecolor="white")
print(out)
