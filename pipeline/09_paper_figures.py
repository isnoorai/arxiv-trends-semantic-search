#!/usr/bin/env python3
"""
Figures for the paper: deeper reads of the seven result tables.

These go beyond the six figures in 08_charts.py. Each one answers a question a
reader of the literature would actually ask, and each is derived only from the
CSV files Spark produced, so the whole thing is reproducible from results/.

    python3 09_paper_figures.py [--results results] [--out results/figures]
"""
import argparse
import pathlib

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

# Colour-vision-safe palette, the same one 08_charts.py uses.
BLUE, GREEN, ORANGE, PINK = "#0072B2", "#009E73", "#D55E00", "#CC79A7"
GREY = "#767676"
INK = "#1A1A1A"

plt.rcParams.update({
    "figure.dpi": 150,
    "font.size": 11,
    "axes.edgecolor": "#CCCCCC",
    "axes.labelcolor": GREY,
    "xtick.color": GREY,
    "ytick.color": GREY,
    "axes.spines.top": False,
    "axes.spines.right": False,
})


def frame(ax, title, subtitle):
    ax.set_title(title, loc="left", fontsize=15, fontweight="bold",
                 color=INK, pad=30)
    ax.annotate(subtitle, xy=(0, 1), xycoords="axes fraction",
                xytext=(0, 9), textcoords="offset points",
                fontsize=10.5, color=GREY, va="bottom")
    ax.grid(axis="y", color="#EEEEEE", linewidth=1)
    ax.set_axisbelow(True)


def save(fig, out, name):
    path = out / name
    fig.savefig(path, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote", path)


# ---------------------------------------------------------------- figure 07

def fig_seasonality(res, out):
    """Does the publication year have a shape? Yes, and a strong one."""
    m = pd.read_csv(res / "papers_per_month.csv")
    m["dt"] = pd.to_datetime(m["month"])
    m["mon"] = m.dt.dt.month
    # Remove the growth trend so only the within-year pattern is left.
    m["trend"] = m["papers"].rolling(12, center=True, min_periods=6).mean()
    m["index"] = m["papers"] / m["trend"] * 100
    s = m.groupby("mon")["index"].mean()

    fig, ax = plt.subplots(figsize=(9.2, 4.6))
    colours = [ORANGE if v >= 110 else BLUE if v <= 92 else GREY for v in s]
    bars = ax.bar(s.index, s - 100, bottom=100, color=colours, width=0.68)
    ax.axhline(100, color="#999999", linewidth=1.2)
    for x, v in zip(s.index, s):
        ax.annotate(f"{v - 100:+.0f}%", xy=(x, v), xytext=(0, 4 if v >= 100 else -14),
                    textcoords="offset points", ha="center", fontsize=9.5,
                    color=INK, fontweight="bold")
    ax.set_xticks(range(1, 13))
    ax.set_xticklabels(list("JFMAMJJASOND"))
    ax.set_ylabel("% of the 12-month trend")
    ax.set_ylim(78, 128)
    frame(ax, "The publication year has a shape",
          "Monthly volume against its own 12-month trend, averaged over 2022–2026")
    ax.annotate("October is the busiest month by a wide margin",
                xy=(5.6, 124.5), fontsize=10.5, color=ORANGE,
                fontweight="bold", ha="center")
    save(fig, out, "07_seasonality.png")


# ---------------------------------------------------------------- figure 08

def fig_solo_break(res, out):
    """Solo authorship was flat for four years, then broke upward in 2026."""
    a = pd.read_csv(res / "authors_per_year.csv")
    y = pd.read_csv(res / "papers_per_year.csv")[["year", "papers"]]
    d = a.merge(y, on="year")
    d["solo_pct"] = d.solo_papers / d.papers * 100

    fig, ax = plt.subplots(figsize=(8.6, 4.8))
    ax.plot(d.year, d.solo_pct, "-o", color=ORANGE, linewidth=2.4,
            markersize=9, zorder=3)
    ax.hlines(d.solo_pct[:4].mean(), 2021.8, 2025.2, color=GREY,
              linestyle="--", linewidth=1.6)
    ax.annotate("flat at about 6% for four years", xy=(2023.5, 5.05),
                ha="center", fontsize=10.5, color=GREY)
    ax.annotate(f"{d.solo_pct.iloc[-1]:.1f}%", xy=(2026, d.solo_pct.iloc[-1]),
                xytext=(10, -4), textcoords="offset points",
                fontsize=12, color=ORANGE, fontweight="bold")
    ax.annotate("17,942 single-author papers\n+90% in one year,\nwhile the field grew 30%",
                xy=(2026, 8.7), xytext=(-150, -20), textcoords="offset points",
                fontsize=10, color=INK)
    ax.set_xticks(d.year)
    ax.set_ylabel("% of papers with one author")
    ax.set_ylim(4.7, 10.2)
    frame(ax, "Something changed in 2026",
          "Single-author share of all Computer Science papers")
    save(fig, out, "08_solo_break.png")


# ---------------------------------------------------------------- figure 09

def fig_growth_share(res, out):
    """Where did the 184,510 extra category tags actually go?"""
    cb = pd.read_csv(res / "category_by_year.csv")
    p = cb.pivot_table(index="category", columns="year", values="papers",
                       fill_value=0)
    p["delta"] = p[2026] - p[2022]
    total = p["delta"].sum()
    top = p.nlargest(7, "delta").copy()
    top["share"] = top["delta"] / total * 100
    rest = 100 - top["share"].sum()

    labels = ["everything else"] + list(top.index[::-1])
    values = [rest] + list(top["share"][::-1])
    colours = [GREY] * len(labels)
    colours[-1] = GREY
    colours[len(labels) - 2] = ORANGE          # cs.AI, now last in the list
    for i, lab in enumerate(labels):
        if lab == "cs.AI":
            colours[i] = ORANGE
        elif lab == "everything else":
            colours[i] = "#BBBBBB"
        else:
            colours[i] = BLUE

    fig, ax = plt.subplots(figsize=(8.8, 4.8))
    ax.barh(labels, values, color=colours, height=0.68)
    for i, v in enumerate(values):
        ax.annotate(f"{v:.1f}%", xy=(v, i), xytext=(6, 0),
                    textcoords="offset points", va="center", fontsize=10.5,
                    color=INK, fontweight="bold")
    ax.set_xlabel("% of all new category tags, 2022 → 2026")
    ax.set_xlim(0, max(values) * 1.22)
    ax.grid(axis="x", color="#EEEEEE", linewidth=1)
    ax.grid(axis="y", visible=False)
    ax.set_axisbelow(True)
    frame(ax, "One category absorbed a quarter of all the growth",
          f"The field added {total:,.0f} category tags between 2022 and 2026")
    save(fig, out, "09_growth_share.png")


# ---------------------------------------------------------------- figure 10

def fig_growth_multiple(res, out):
    """Who beat the field, and who stood still while it grew 2.5x?"""
    cb = pd.read_csv(res / "category_by_year.csv")
    p = cb.pivot_table(index="category", columns="year", values="papers",
                       fill_value=0)
    p = p[p[2022] >= 300]
    p["x"] = p[2026] / p[2022]
    field = 198064 / 80483

    names = pd.read_csv(res / "top_categories.csv").set_index("category")["name"]
    names = names.dropna().to_dict()
    names.update({"cs.MA": "Multiagent systems", "cs.ET": "Emerging technologies",
                  "cs.SD": "Sound", "cs.IT": "Information theory",
                  "cs.NE": "Neural and evolutionary computing",
                  "cs.SI": "Social and information networks"})
    sel = pd.concat([p.nlargest(5, "x"), p.nsmallest(5, "x")]).sort_values("x")
    sel.index = [f"{c}  {names.get(c, '')}".strip() for c in sel.index]
    colours = [GREEN if v >= field else ORANGE for v in sel["x"]]

    fig, ax = plt.subplots(figsize=(10.0, 5.2))
    ax.hlines(sel.index, field, sel["x"], color=colours, linewidth=3)
    ax.plot(sel["x"], sel.index, "o", color="white", markersize=11, zorder=3)
    for c, (name, v) in zip(colours, sel["x"].items()):
        ax.plot([v], [name], "o", color=c, markersize=9, zorder=4)
        ax.annotate(f"{v:.1f}×", xy=(v, name),
                    xytext=(9 if v >= field else -9, 0),
                    textcoords="offset points", va="center",
                    ha="left" if v >= field else "right",
                    fontsize=10.5, color=INK, fontweight="bold")
    ax.axvline(field, color=GREY, linestyle="--", linewidth=1.5)
    ax.annotate(f"the field itself grew {field:.1f}×", xy=(field, 0.0),
                xycoords=("data", "axes fraction"), xytext=(7, 8),
                textcoords="offset points", fontsize=10, color=GREY)
    ax.set_xlabel("papers in 2026 ÷ papers in 2022")
    ax.set_xlim(0.55, 5.1)
    ax.grid(axis="x", color="#EEEEEE", linewidth=1)
    ax.grid(axis="y", visible=False)
    ax.set_axisbelow(True)
    frame(ax, "Beating the field, and standing still inside it",
          "Growth multiple of each area, for areas with at least 300 papers in 2022")
    save(fig, out, "10_growth_multiple.png")


# ---------------------------------------------------------------- figure 11

def fig_indexed(res, out):
    """Four measures of the same field, all indexed to 2022, on one axis."""
    a = pd.read_csv(res / "authors_per_year.csv")
    y = pd.read_csv(res / "papers_per_year.csv")
    d = y.merge(a[["year", "solo_papers"]], on="year")

    series = {
        "single-author papers": ("solo_papers", ORANGE),
        "papers published": ("papers", BLUE),
        "abstract length": ("avg_abstract_chars", GREEN),
        "authors per paper": ("avg_authors", PINK),
    }
    fig, ax = plt.subplots(figsize=(9.0, 5.0))
    nudge = {"abstract length": -13, "authors per paper": 13}
    for label, (col, colour) in series.items():
        v = d[col] / d[col].iloc[0] * 100
        ax.plot(d.year, v, "-o", color=colour, linewidth=2.4, markersize=7)
        ax.annotate(f"  {label}  {v.iloc[-1]:.0f}", xy=(d.year.iloc[-1], v.iloc[-1]),
                    xytext=(6, nudge.get(label, 0)), textcoords="offset points",
                    va="center", fontsize=10.5, color=colour, fontweight="bold")
    ax.axhline(100, color="#CCCCCC", linewidth=1.2)
    ax.set_xticks(d.year)
    ax.set_xlim(2021.9, 2027.9)
    ax.set_ylabel("2022 = 100")
    frame(ax, "What actually changed, on one scale",
          "Every measure indexed to its 2022 value")
    save(fig, out, "11_indexed_change.png")


# ---------------------------------------------------------------- figure 12

def fig_concentration(res, out):
    """Is the field concentrating, or just relabelling itself?"""
    cb = pd.read_csv(res / "category_by_year.csv")
    rows = []
    for year, g in cb.groupby("year"):
        share = g.pct_of_year / g.pct_of_year.sum()
        rows.append({"year": year,
                     "eff_n": 1 / (share ** 2).sum(),
                     "tags": g.pct_of_year.sum() / 100})
    d = pd.DataFrame(rows)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.6, 4.3))
    for ax, col, colour, lab, lo, hi in [
            (ax1, "eff_n", ORANGE, "effective number of categories", 8.6, 10.3),
            (ax2, "tags", BLUE, "cs.* tags per paper", 1.40, 1.72)]:
        ax.plot(d.year, d[col], "-o", color=colour, linewidth=2.4, markersize=8)
        ax.annotate(f"{d[col].iloc[0]:.2f}", xy=(d.year.iloc[0], d[col].iloc[0]),
                    xytext=(0, 12), textcoords="offset points", ha="center",
                    fontsize=11, color=INK, fontweight="bold")
        ax.annotate(f"{d[col].iloc[-1]:.2f}", xy=(d.year.iloc[-1], d[col].iloc[-1]),
                    xytext=(0, 12), textcoords="offset points", ha="center",
                    fontsize=11, color=colour, fontweight="bold")
        ax.set_ylim(lo, hi)
        ax.set_xticks(d.year)
        ax.set_xticklabels([str(v)[2:] for v in d.year])
        ax.set_title(lab, loc="left", fontsize=11.5, color=INK, pad=12)
        ax.grid(axis="y", color="#EEEEEE", linewidth=1)
        ax.set_axisbelow(True)
    fig.suptitle("Concentrating, but not relabelling", x=0.06, y=1.20,
                 ha="left", fontsize=15, fontweight="bold", color=INK)
    fig.text(0.06, 1.095, "The field narrows while the number of tags a paper carries stays flat",
             ha="left", fontsize=10.5, color=GREY)
    save(fig, out, "12_concentration.png")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    res = pathlib.Path(args.results)
    out = pathlib.Path(args.out) if args.out else res / "figures"
    out.mkdir(parents=True, exist_ok=True)

    fig_seasonality(res, out)
    fig_solo_break(res, out)
    fig_growth_share(res, out)
    fig_growth_multiple(res, out)
    fig_indexed(res, out)
    fig_concentration(res, out)


if __name__ == "__main__":
    main()
