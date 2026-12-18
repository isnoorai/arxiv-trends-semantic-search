"""TASK 6 — charts, built from the CSV tables that 03_aggregate.py wrote.

Plain Python and matplotlib on small summary tables: the heavy work already
happened in Spark, and the course rules say Pandas and Matplotlib are for the
final visualisation only.

Writes results/figures/*.png

Run:  python3 08_charts.py
"""

import csv
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

RESULTS = os.path.expanduser("~/Desktop/css439/project/results")
FIGS = os.path.join(RESULTS, "figures")

# Four categorical hues in a fixed order, checked for colour-blind separation.
# "Other" is deliberately neutral grey -- it is a leftover bucket, not a series.
C = ["#0072B2", "#009E73", "#D55E00", "#CC79A7"]
GREY = "#767676"
INK = "#1A1A1A"
MUTED = "#5A5A5A"

plt.rcParams.update({
    "figure.dpi": 150,
    "savefig.dpi": 150,
    "font.size": 10,
    "axes.edgecolor": "#BBBBBB",
    "axes.labelcolor": MUTED,
    "text.color": INK,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "axes.grid": True,
    "grid.color": "#E6E6E6",
    "grid.linewidth": 0.8,
})


def read(name):
    with open(os.path.join(RESULTS, name)) as fh:
        return list(csv.DictReader(fh))


def frame(ax, title, subtitle=None, ylabel=None):
    ax.set_title(title, fontsize=13, fontweight="600", color=INK, loc="left", pad=30)
    if subtitle:
        # Offset in points, so it never collides however tall the figure is.
        ax.annotate(subtitle, xy=(0, 1), xycoords="axes fraction",
                    xytext=(0, 9), textcoords="offset points",
                    fontsize=9.5, color=MUTED, va="bottom", ha="left")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.set_axisbelow(True)
    ax.grid(axis="x", visible=False)
    if ylabel:
        ax.set_ylabel(ylabel, fontsize=9.5)


def save(fig, name):
    os.makedirs(FIGS, exist_ok=True)
    path = os.path.join(FIGS, name)
    fig.savefig(path, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"  wrote {path}")


def thousands(x, _):
    return f"{int(x/1000)}k" if x >= 1000 else f"{int(x)}"


# ---------------------------------------------------------------- 1. volume
def chart_monthly():
    rows = read("papers_per_month.csv")
    months = [r["month"] for r in rows]
    papers = [int(r["papers"]) for r in rows]

    fig, ax = plt.subplots(figsize=(9, 4.2))
    ax.plot(months, papers, color=C[0], linewidth=2)
    ax.fill_between(range(len(months)), papers, color=C[0], alpha=0.08)
    frame(ax, "Computer Science papers on arXiv, per month",
          f"{sum(papers):,} papers, January 2022 to October 2026",
          "papers published")
    ax.yaxis.set_major_formatter(FuncFormatter(thousands))
    ax.set_xticks(range(0, len(months), 6))
    ax.set_xticklabels([months[i] for i in range(0, len(months), 6)], rotation=0)
    ax.annotate(f"{papers[-1]:,}", xy=(len(months) - 1, papers[-1]),
                xytext=(-6, 8), textcoords="offset points",
                ha="right", fontsize=9.5, color=C[0], fontweight="600")
    save(fig, "01_papers_per_month.png")


# ------------------------------------------------------- 2. category shares
def chart_category_share():
    rows = read("category_by_year.csv")
    tracked = ["cs.LG", "cs.AI", "cs.CV", "cs.CL"]
    names = {"cs.LG": "Machine learning", "cs.AI": "Artificial intelligence",
             "cs.CV": "Computer vision", "cs.CL": "Language"}
    years = sorted({int(r["year"]) for r in rows})

    series = {c: [] for c in tracked}
    for y in years:
        for c in tracked:
            hit = [r for r in rows if int(r["year"]) == y and r["category"] == c]
            series[c].append(float(hit[0]["pct_of_year"]) if hit else 0.0)

    fig, ax = plt.subplots(figsize=(8.5, 4.6))
    for i, c in enumerate(tracked):
        ax.plot(years, series[c], color=C[i], linewidth=2,
                marker="o", markersize=5, label=names[c])
        # Direct labels, so identity never depends on colour alone.
        ax.annotate(f"{names[c]}  {series[c][-1]:.1f}%",
                    xy=(years[-1], series[c][-1]), xytext=(8, 0),
                    textcoords="offset points", va="center",
                    fontsize=9.5, color=C[i], fontweight="600")
    frame(ax, "What share of CS papers each area claims",
          "Shares, not counts: the whole field grew 2.5x, so counts make everything look like growth",
          "% of that year's papers")
    ax.set_xticks(years)
    ax.set_xlim(years[0] - 0.1, years[-1] + 1.55)
    # No legend: each line carries its own name at the right-hand end.
    save(fig, "02_category_share.png")


# -------------------------------------------------------- 3. who gained/lost
def chart_growth():
    rows = read("category_growth.csv")
    rows = [r for r in rows if abs(float(r["change_pp"])) >= 0.3]
    rows.sort(key=lambda r: float(r["change_pp"]))
    cats = [r["category"] for r in rows]
    vals = [float(r["change_pp"]) for r in rows]
    # Polarity, so two hues with a neutral zero line -- not a rainbow.
    colors = [C[0] if v >= 0 else C[2] for v in vals]

    fig, ax = plt.subplots(figsize=(8, 0.34 * len(rows) + 1.8))
    ax.barh(cats, vals, color=colors, height=0.62)
    ax.axvline(0, color="#999999", linewidth=1)
    frame(ax, "Which areas gained and lost share, 2022 to 2026",
          "Change in percentage points of all CS papers that year")
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", visible=True)
    for cat, v in zip(cats, vals):
        ax.annotate(f"{v:+.1f}", xy=(v, cat),
                    xytext=(6 if v >= 0 else -6, 0), textcoords="offset points",
                    va="center", ha="left" if v >= 0 else "right",
                    fontsize=9, color=MUTED)
    ax.set_xlim(min(vals) - 3.5, max(vals) + 3.5)
    named = {"cs.AI": "artificial intelligence", "cs.LG": "machine learning",
             "cs.CV": "computer vision", "cs.CL": "language"}
    ax.set_yticklabels([f"{c}  {named[c]}" if c in named else c for c in cats],
                       fontsize=9.5)
    save(fig, "03_category_growth.png")


# ------------------------------------------------------------ 4. team size
def chart_authors():
    rows = read("authors_per_year.csv")
    years = [int(r["year"]) for r in rows]
    mean = [float(r["mean_authors"]) for r in rows]
    p90 = [float(r["p90_authors"]) for r in rows]

    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    ax.plot(years, p90, color=C[1], linewidth=2, marker="o", markersize=5,
            label="90th percentile")
    ax.plot(years, mean, color=C[0], linewidth=2, marker="o", markersize=5,
            label="mean")
    frame(ax, "Research teams are getting larger",
          "Authors per paper", "authors")
    ax.set_xticks(years)
    ax.set_ylim(0, max(p90) + 2)
    ax.legend(frameon=False, loc="lower right", fontsize=9.5)
    for y, v in ((years[-1], mean[-1]), (years[-1], p90[-1])):
        ax.annotate(f"{v:g}", xy=(y, v), xytext=(0, 9),
                    textcoords="offset points", ha="center",
                    fontsize=9.5, color=MUTED)
    save(fig, "04_authors_per_year.png")


# ------------------------------------------------------- 5 & 6. the experiment
def chart_experiment():
    rows = read("scaling_experiment.csv")
    fractions = sorted({float(r["fraction"]) for r in rows})
    labels = {0.1: "10% of the data", 0.5: "50%", 1.0: "100%"}

    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    for i, f in enumerate(fractions):
        pts = sorted([r for r in rows if float(r["fraction"]) == f],
                     key=lambda r: int(r["executors"]))
        x = [int(r["executors"]) for r in pts]
        y = [float(r["seconds"]) for r in pts]
        ax.plot(x, y, color=C[i], linewidth=2, marker="o", markersize=6,
                label=labels.get(f, str(f)))
        ax.annotate(labels.get(f, str(f)), xy=(x[-1], y[-1]), xytext=(8, 0),
                    textcoords="offset points", va="center",
                    fontsize=9.5, color=C[i], fontweight="600")
    frame(ax, "The same Spark job, more executors",
          "Wall-clock time of the cleaning job", "seconds")
    ax.set_xlabel("executor threads")
    ax.set_xticks([1, 2, 4])
    ax.set_xlim(0.85, 5.6)
    ax.set_ylim(0, max(float(r["seconds"]) for r in rows) * 1.15)
    save(fig, "05_scaling_runtime.png")

    # Speed-up against the ideal line -- the honest picture.
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    ax.plot([1, 4], [1, 4], color="#BBBBBB", linewidth=1.5, linestyle=(0, (4, 3)))
    ax.annotate("perfect scaling", xy=(4, 4), xytext=(-4, 6),
                textcoords="offset points", ha="right",
                fontsize=9, color="#999999")
    for i, f in enumerate(fractions):
        pts = sorted([r for r in rows if float(r["fraction"]) == f],
                     key=lambda r: int(r["executors"]))
        base = float(pts[0]["seconds"])
        x = [int(r["executors"]) for r in pts]
        y = [base / float(r["seconds"]) for r in pts]
        ax.plot(x, y, color=C[i], linewidth=2, marker="o", markersize=6,
                label=labels.get(f, str(f)))
        ax.annotate(f"{labels.get(f, str(f))}  {y[-1]:.2f}x",
                    xy=(x[-1], y[-1]), xytext=(8, 0), textcoords="offset points",
                    va="center", fontsize=9.5, color=C[i], fontweight="600")
    frame(ax, "Speed-up, and how far it falls short",
          "The more data there is, the more distribution pays: fixed overhead stops dominating",
          "times faster than one executor")
    ax.set_xlabel("executor threads")
    ax.set_xticks([1, 2, 4])
    ax.set_xlim(0.85, 5.9)
    ax.set_ylim(0.9, 4.3)
    save(fig, "06_scaling_speedup.png")


def main():
    print("building charts from", RESULTS)
    chart_monthly()
    chart_category_share()
    chart_growth()
    chart_authors()
    if os.path.exists(os.path.join(RESULTS, "scaling_experiment.csv")):
        chart_experiment()
    print(f"\ndone -> {FIGS}")


if __name__ == "__main__":
    main()
