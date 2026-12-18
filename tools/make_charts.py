"""Draw the report figures from results/*.json (host-side; needs matplotlib only).

    python tools/make_charts.py            -> results/figures/*.png
"""
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(HERE, "..", "results")
OUT = os.path.join(RES, "figures")
os.makedirs(OUT, exist_ok=True)

# validated categorical slots (light mode) and text inks
S1, S2, S3 = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({
    "font.family": "Calibri", "font.size": 9, "axes.edgecolor": "#bdbdbd", "axes.labelcolor": INK2,
    "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "legend.frameon": False, "figure.dpi": 300, "savefig.dpi": 300, "savefig.bbox": "tight",
})
CM = 1 / 2.54


def load(name):
    p = os.path.join(RES, f"{name}.json")
    return json.load(open(p)) if os.path.exists(p) else None


def save(fig, name):
    fig.savefig(os.path.join(OUT, name))
    plt.close(fig)
    print("saved", name)


def bar_labels(ax, bars, fmt="{:.1f}", dy=0.0, horizontal=False):
    for b in bars:
        v = b.get_width() if horizontal else b.get_height()
        if horizontal:
            ax.text(v + dy, b.get_y() + b.get_height() / 2, fmt.format(v), va="center", fontsize=7.5, color=INK)
        else:
            ax.text(b.get_x() + b.get_width() / 2, v + dy, fmt.format(v), ha="center", va="bottom",
                    fontsize=7.5, color=INK)


# ------------------------------------------------------------------ Fig: CSV vs Parquet
r2 = load("02_csv_vs_parquet")
if r2:
    names = list(r2["queries"].keys())
    short = [n.split("_")[0] for n in names]
    csv_t = [r2["queries"][n]["csv"]["timing"]["median_s"] for n in names]
    pq_t = [r2["queries"][n]["parquet"]["timing"]["median_s"] for n in names]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(16 * CM, 6 * CM), gridspec_kw={"width_ratios": [2.2, 1]})
    x = range(len(names))
    b1 = a1.bar([i - 0.19 for i in x], csv_t, 0.36, color=S1, label="CSV")
    b2 = a1.bar([i + 0.19 for i in x], pq_t, 0.36, color=S2, label="Parquet (snappy, by year)")
    bar_labels(a1, b1, "{:.2f}", 0.05); bar_labels(a1, b2, "{:.2f}", 0.05)
    a1.set_xticks(list(x)); a1.set_xticklabels(short); a1.set_ylabel("median query time (s)")
    a1.legend(loc="upper left", fontsize=8); a1.set_ylim(0, max(csv_t) * 1.15); a1.set_title("Query time (median of 5 runs)", fontsize=9.5, color=INK)
    st = r2["storage"]
    sizes = [st["csv"]["bytes"] / 2**20, st["parquet_snappy_by_year"]["bytes"] / 2**20]
    b = a2.bar(["CSV", "Parquet"], sizes, 0.55, color=[S1, S2])
    bar_labels(a2, b, "{:.0f} MB", 4)
    a2.set_ylabel("MB on HDFS (one replica)"); a2.set_title("Storage", fontsize=9.5, color=INK)
    a2.set_ylim(0, max(sizes) * 1.18)
    save(fig, "fig_csv_vs_parquet.png")

# ------------------------------------------------------------------ Fig: codecs
r1 = load("01_csv_to_parquet")
if r1:
    cod = r1["codecs"]
    names = list(cod.keys())
    size = [cod[c]["storage"]["bytes"] / 2**20 for c in names]
    scan = [cod[c]["scan_query"]["median_s"] for c in names]
    write = [cod[c]["write_s"] for c in names]
    fig, axs = plt.subplots(1, 3, figsize=(16 * CM, 5.6 * CM))
    for ax, vals, title, fmt, dy in ((axs[0], size, "Size (MB)", "{:.0f}", 4),
                                     (axs[1], write, "Write time (s, median of 3)", "{:.1f}", 0.3),
                                     (axs[2], scan, "Scan query (s, median of 5)", "{:.2f}", 0.04)):
        b = ax.bar([("none" if c == "uncompressed" else c) for c in names], vals, 0.6, color=S1)
        bar_labels(ax, b, fmt, dy)
        ax.set_title(title, fontsize=9.5, color=INK)
        ax.set_ylim(0, max(vals) * 1.2)
        ax.tick_params(axis="x", labelsize=8)
    save(fig, "fig_codecs.png")

# ------------------------------------------------------------------ analysis figures
r6 = load("06_analysis")
if r6:
    ky = r6["kpi_yearly"]
    years = [k["year"] for k in ky]
    fig, (a1, a2) = plt.subplots(2, 1, figsize=(16 * CM, 10 * CM), sharex=True,
                                 gridspec_kw={"height_ratios": [2, 1]})
    p = [k["pass_rate_pct"] - k["pwc_rate_pct"] for k in ky]
    w = [k["pwc_rate_pct"] for k in ky]
    f = [k["fail_rate_pct"] for k in ky]
    a1.bar(years, p, 0.72, color=S1, label="Pass", edgecolor="white", linewidth=0.8)
    a1.bar(years, w, 0.72, bottom=p, color=S2, label="Pass w/ Conditions", edgecolor="white", linewidth=0.8)
    a1.bar(years, f, 0.72, bottom=[i + j for i, j in zip(p, w)], color=S3, label="Fail",
           edgecolor="white", linewidth=0.8)
    for yr, fv, base in zip(years, f, [i + j for i, j in zip(p, w)]):
        a1.text(yr, base + fv / 2, f"{fv:.0f}", ha="center", va="center", fontsize=7, color=INK)
    a1.set_ylabel("% of conclusive inspections"); a1.set_ylim(0, 100)
    a1.legend(ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.13), fontsize=8)
    a1.axvline(2018, color=INK2, lw=0.8, ls="--")
    a1.text(2018.15, 4, "new food code\n1 Jul 2018", fontsize=7, color=INK,
            bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="none", alpha=0.9))
    a2.plot(years, [k["visits"] / 1000 for k in ky], color=S1, lw=2, marker="o", ms=3.5)
    a2.set_ylabel("visits (thousands)"); a2.set_ylim(0, 25)
    a2.set_xticks(years); a2.set_xticklabels([str(y)[2:] for y in years])
    a2.set_xlabel("inspection year (2026 = 1 Jan to 16 Dec)")
    save(fig, "fig_outcomes_by_year.png")

    fac = r6["outcomes_by_facility"]
    fac = sorted(fac, key=lambda r: r["fail_rate_pct"])
    risk = [r for r in r6["outcomes_by_risk"] if r["risk"] != "Unknown"]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(16 * CM, 6.4 * CM), gridspec_kw={"width_ratios": [1.7, 1]})
    b = a1.barh([r["facility_group"].title() for r in fac], [r["fail_rate_pct"] for r in fac], 0.62, color=S1)
    bar_labels(a1, b, "{:.1f}%", 0.3, horizontal=True)
    a1.set_xlabel("fail rate (% of conclusive inspections)"); a1.tick_params(axis="y", labelsize=7.5)
    a1.set_title("By facility group", fontsize=9.5, color=INK); a1.set_xlim(0, max(r["fail_rate_pct"] for r in fac) * 1.18)
    b = a2.bar([r["risk"].replace("Risk ", "R").replace(" (", "\n(") for r in risk], [r["fail_pct"] for r in risk],
               0.55, color=S1)
    bar_labels(a2, b, "{:.1f}%", 0.3)
    a2.set_title("By risk category", fontsize=9.5, color=INK); a2.set_ylim(0, max(r["fail_pct"] for r in risk) * 1.2)
    a2.tick_params(axis="x", labelsize=7.5)
    save(fig, "fig_fail_by_facility_risk.png")

    top = r6["top_violations_new_code"][::-1]
    fig, ax = plt.subplots(figsize=(16 * CM, 7.2 * CM))
    def short(d, n=44):
        d = " ".join(d.split()).strip(" ,;:").capitalize()
        return d if len(d) <= n else d[:n].rsplit(" ", 1)[0].rstrip(",;:&/") + "..."
    lab = [f"{r['code']}. {short(r['description'])}" for r in top]
    b = ax.barh(lab, [r["citations"] / 1000 for r in top], 0.62, color=S1)
    for bar, r in zip(b, top):
        ax.text(bar.get_width() + 0.6, bar.get_y() + bar.get_height() / 2,
                f"{r['citations']:,}  | fail rate when cited {r['fail_rate_when_cited_pct']:.0f}%",
                va="center", fontsize=7, color=INK)
    ax.set_xlabel("citations (thousands), inspections from 1 Jul 2018")
    ax.tick_params(axis="y", labelsize=7.5)
    ax.set_xlim(0, max(r["citations"] for r in top) / 1000 * 1.55)
    save(fig, "fig_top_violations.png")

    z = r6["zip_all"]
    fig, ax = plt.subplots(figsize=(10 * CM, 11 * CM))
    sc = ax.scatter([r["lon"] for r in z], [r["lat"] for r in z], c=[r["fail_rate_pct"] for r in z],
                    s=[max(8, r["inspections"] / 60) for r in z], cmap="Blues", edgecolor="white",
                    linewidth=0.6, vmin=min(r["fail_rate_pct"] for r in z))
    cb = fig.colorbar(sc, ax=ax, shrink=0.7)
    cb.set_label("fail rate (%)", color=INK2)
    ax.set_xlabel("longitude"); ax.set_ylabel("latitude"); ax.set_aspect(1.3)
    ax.set_title("ZIP-code centroids (size = inspections, >= 300)", fontsize=9, color=INK)
    for r, off in ((max(z, key=lambda r: r["fail_rate_pct"]), (-62, -22)), (min(z, key=lambda r: r["fail_rate_pct"]), (8, -12))):
        ax.annotate(f"{r['zip']}: {r['fail_rate_pct']:.1f}%", (r["lon"], r["lat"]), xytext=off,
                    textcoords="offset points", fontsize=7, color=INK,
                    arrowprops=dict(arrowstyle="-", color=INK2, lw=0.6))
    save(fig, "fig_zip_fail_map.png")

# ------------------------------------------------------------------ optimisation
r7 = load("07_optimization")
if r7:
    A = r7["A_partition_pruning"]; B = r7["B_caching"]; C = r7["C_broadcast_join"]; D = r7["D_repartition"]
    panels = [
        ("A. Partition pruning", ["flat,\ndate\nfilter", "by year,\ndate\nfilter", "by year,\nyear\nfilter"],
         [A["A0_flat_parquet_date_filter"]["timing"]["median_s"],
          A["A1_partitioned_date_filter_only"]["timing"]["median_s"],
          A["A2_partitioned_partition_filter"]["timing"]["median_s"]]),
        ("B. Caching\n(4 queries)", ["no\ncache", "cached"],
         [B["workload_no_cache"]["median_s"], B["workload_with_cache"]["median_s"]]),
        ("C. Join\nstrategy", ["sort-\nmerge", "broad-\ncast"],
         [C["C0_sort_merge_join"]["timing"]["median_s"], C["C1_broadcast_hash_join"]["timing"]["median_s"]]),
        ("D. File\nlayout", ["320\nsmall\nfiles", "3\nfiles"],
         [D["D0_320_small_files"]["timing"]["median_s"], D["D1_3_compacted_files"]["timing"]["median_s"]]),
    ]
    fig, axs = plt.subplots(1, 4, figsize=(16 * CM, 6.4 * CM), gridspec_kw={"width_ratios": [1.45, 1, 1, 1]})
    for ax, (title, labels, vals) in zip(axs, panels):
        b = ax.bar(labels, vals, 0.6, color=[S1] + [S2] * (len(vals) - 1), edgecolor="white", linewidth=0.8)
        bar_labels(ax, b, "{:.2f}", max(vals) * 0.02)
        ax.set_title(title, fontsize=8.5, color=INK); ax.set_ylim(0, max(vals) * 1.22)
        ax.tick_params(axis="x", labelsize=7)
    axs[0].set_ylabel("median time (s)")
    from matplotlib.patches import Patch
    fig.legend(handles=[Patch(color=S1, label="before (baseline)"), Patch(color=S2, label="after (optimised)")],
               ncol=2, loc="upper center", bbox_to_anchor=(0.5, 1.07), fontsize=8)
    fig.tight_layout(w_pad=1.2)
    save(fig, "fig_optimization.png")

# ------------------------------------------------------------------ architecture diagram
from matplotlib.patches import FancyBboxPatch  # noqa: E402

fig, ax = plt.subplots(figsize=(16 * CM, 7.0 * CM))
ax.set_xlim(0, 16); ax.set_ylim(0, 7.0); ax.axis("off")


def box(x, y, w, h, title, sub, fill):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.18",
                                fc=fill, ec="#8c8c8c", lw=0.8))
    ax.text(x + w / 2, y + h - 0.25, title, ha="center", va="top", fontsize=8.2, weight="bold", color=INK)
    ax.text(x + w / 2, y + h - 0.75, sub, ha="center", va="top", fontsize=6.0, color=INK2, linespacing=1.3)


def arrow(x1, y1, x2, y2):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1),
                arrowprops=dict(arrowstyle="-|>", color=INK2, lw=1.0, shrinkA=0, shrinkB=0))


L, M, D = "#eef4fc", "#cce3fd", "#9dc8f7"
y, h, w, gap = 3.6, 3.1, 2.8, 0.4
xs = [0.05 + i * (w + gap) for i in range(5)]
box(xs[0], y, w, h, "Raw CSV", "HDFS /food/raw\n358 MB\n320,014 rows\nexplicit schema", "#f4f4f4")
box(xs[1], y, w, h, "Parquet", "partitioned by\ninspection_year\n17 files, snappy\n(job 01)", L)
box(xs[2], y, w, h, "Bronze Delta", "raw rows + _batch_id,\n_ingested_at;\nlineage columns\nfrom batch 3\nAPPEND, idempotent", M)
box(xs[3], y, w, h, "Silver Delta", "silver_inspections\n(clean, typed, MERGE)\nsilver_violations\n(parsed,\nreplaceWhere)", D)
box(xs[4], y, w, h, "Gold Delta", "9 tables: KPIs by\nyear, risk, facility,\ntype, ZIP; violation\nstats; follow-up\n(job 05)", "#84b9f3")
for i in range(4):
    arrow(xs[i] + w, y + h / 2, xs[i + 1], y + h / 2)
box(xs[3], 0.2, w, 2.5, "Data quality", "quarantine_inspections\n(hard-rule failures)\ndq_results\n(per rule, per batch)", "#fde3d6")
arrow(xs[3] + w / 2, y, xs[3] + w / 2, 2.7)
box(xs[0], 0.2, 2 * w + gap, 2.5, "Date-based batches (job 03)",
    "1: 2010-01 to 2018-06  (initial load)\n2: 2018-07 to 2021-12  (incremental)\n"
    "3: 2022-01 to 2024-12  (incremental)\n4: 2025-01 to 2026-12  (incremental)", "#f4f4f4")
arrow(xs[1] + w + gap / 2 - 0.2, 1.45, xs[2] + w / 2, y)
save(fig, "fig_architecture.png")
