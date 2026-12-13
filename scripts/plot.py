"""Render the figures in figures/ from the CSVs in results/.

    uv venv .venv && uv pip install --python .venv/bin/python matplotlib
    .venv/bin/python scripts/plot.py
"""

import csv
import math
import os
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "results")
FIG = os.path.join(ROOT, "figures")

# Categorical slots in fixed order (validated reference palette, light mode).
C = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
TEXT = "#191919"
TEXT2 = "#666666"
GRID = "#e6e6e6"

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "axes.edgecolor": "#bdbdbd",
        "axes.labelcolor": TEXT,
        "axes.titlesize": 11,
        "axes.titleweight": "bold",
        "axes.titlecolor": TEXT,
        "xtick.color": TEXT2,
        "ytick.color": TEXT2,
        "axes.grid": True,
        "grid.color": GRID,
        "grid.linewidth": 0.8,
        "axes.axisbelow": True,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "legend.frameon": False,
        "savefig.dpi": 160,
        "savefig.bbox": "tight",
        "figure.facecolor": "white",
    }
)


def read(name):
    with open(os.path.join(RES, name)) as f:
        return list(csv.DictReader(f))


def save(fig, name):
    os.makedirs(FIG, exist_ok=True)
    fig.savefig(os.path.join(FIG, name))
    plt.close(fig)
    print("wrote", os.path.join("figures", name))


def bughunt():
    rows = [r for r in read("bughunt.csv") if r["bug"] != "none (correct)"]
    bugs = []
    for r in rows:
        if r["bug"] not in bugs:
            bugs.append(r["bug"])
    rate = {(r["bug"], r["mode"]): (int(r["failures"]), int(r["runs"])) for r in rows}
    # Order by swarm detection rate, most detectable first.
    bugs.sort(key=lambda b: -rate[(b, "swarm")][0] / rate[(b, "swarm")][1])
    fig, ax = plt.subplots(figsize=(8.2, 5.2))
    h = 0.38
    floor = 1e-5
    for k, (mode, label) in enumerate([("swarm", "swarm testing (per-seed random config)"), ("fixed", "fixed chaos config")]):
        ys = [i + (k - 0.5) * h for i in range(len(bugs))]
        for y, b in zip(ys, bugs):
            f, n = rate[(b, mode)]
            if f:
                ax.barh(y, f / n - floor, height=h - 0.04, color=C[k], left=floor,
                        label=label if y == ys[0] or not ax.get_legend_handles_labels()[1].count(label) else None)
                ax.text(f / n * 1.15, y, f"{100 * f / n:.3g}%  ({f:,}/{n:,})", va="center", fontsize=7.5, color=TEXT2)
            else:
                ax.text(floor * 1.15, y, f"not found (0/{n:,})", va="center", fontsize=7.5, color=TEXT2)
    ax.set_yticks(range(len(bugs)))
    ax.set_yticklabels(bugs)
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlim(floor, 12)
    ax.set_xticks([1e-5, 1e-4, 1e-3, 1e-2, 1e-1, 1])
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{100 * v:g}%"))
    ax.set_xlabel("fraction of 10 s simulated runs that expose the bug (log scale)")
    ax.set_title("How often a random simulated run catches each injected Raft bug")
    ax.grid(axis="y", visible=False)
    ax.legend(loc="lower right", fontsize=8.5)
    save(fig, "bughunt.png")


def ablation():
    rows = read("ablation.csv")
    bugs, abls = [], []
    for r in rows:
        if r["bug"] not in bugs:
            bugs.append(r["bug"])
        if r["ablation"] not in abls:
            abls.append(r["ablation"])
    val = {(r["bug"], r["ablation"]): float(r["rate"]) for r in rows}
    cnt = {(r["bug"], r["ablation"]): int(r["failures"]) for r in rows}
    # Rare bugs have too few hits per cell (5,000 runs) to say anything.
    rare = [b for b in bugs if cnt[(b, "all faults")] < 25]
    bugs = [b for b in bugs if b not in rare]
    # Relative to "all faults": how much of the detection power survives.
    m = []
    for b in bugs:
        base = val[(b, "all faults")]
        m.append([val[(b, a)] / base if base > 0 else math.nan for a in abls])
    cmap = LinearSegmentedColormap.from_list("seq", ["#f4f8fd", "#9cc4f2", "#257de0", "#0b3d78"])
    cmap.set_bad("#f2f2f2")
    fig, ax = plt.subplots(figsize=(9, 4.2))
    im = ax.imshow(m, cmap=cmap, vmin=0, vmax=1.5, aspect="auto")
    for i, b in enumerate(bugs):
        for j, a in enumerate(abls):
            v = m[i][j]
            s = f"{100 * val[(b, a)]:.2g}%"
            ax.text(j, i, s, ha="center", va="center", fontsize=7.5,
                    color="white" if (not math.isnan(v) and v > 0.9) else TEXT)
    ax.set_xticks(range(len(abls)))
    ax.set_xticklabels(abls, rotation=25, ha="right")
    ax.set_yticks(range(len(bugs)))
    ax.set_yticklabels(bugs)
    ax.grid(False)
    ax.set_title("Which faults does each bug need? Detection rate with one fault class disabled")
    n = int(rows[0]["runs"])
    fig.text(0.01, -0.1, f"{n:,} swarm runs per cell; cell text = detection rate, colour = rate relative to 'all faults'. "
             f"Omitted (< 25 hits per {n:,} runs): {', '.join(rare)}.", fontsize=7.5, color=TEXT2)
    cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02)
    cb.set_label("detection rate relative to 'all faults'")
    cb.outline.set_visible(False)
    save(fig, "ablation.png")


def election():
    rows = read("election.csv")
    data = defaultdict(list)
    order = defaultdict(list)
    for r in rows:
        key = (r["panel"], r["range"])
        data[key].append(float(r["elect_ms"]))
        if r["range"] not in order[r["panel"]]:
            order[r["panel"]].append(r["range"])
    fig, axes = plt.subplots(2, 1, figsize=(7.5, 7.2))
    titles = {
        "randomness": "Randomized timeouts avoid split votes (min timeout 150 ms)",
        "scale": "Shorter timeouts mean less downtime",
    }
    for ax, panel in zip(axes, ["randomness", "scale"]):
        for k, rng in enumerate(order[panel]):
            xs = sorted(data[(panel, rng)])
            ys = [(i + 1) / len(xs) for i in range(len(xs))]
            ax.step(xs, ys, where="post", color=C[k], lw=2, label=f"{rng} ms")
        ax.set_xscale("log")
        ticks = [100, 300, 1000, 3000, 10000, 30000, 100000] if panel == "randomness" else [10, 20, 50, 100, 200, 500]
        ax.set_xticks(ticks)
        ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
        ax.xaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
        ax.set_ylim(0, 1.02)
        ax.set_ylabel("cumulative % of trials")
        ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0))
        ax.set_title(titles[panel])
        ax.legend(fontsize=8.5, loc="lower right")
    axes[1].set_xlabel("time without leader after the leader crashes (ms, log scale)")
    n = len(data[("randomness", order["randomness"][0])])
    fig.text(0.01, -0.01, f"{n} trials per range; 5 nodes, one-way latency 1-5 ms, heartbeat = min timeout / 2. "
             "Reproduces Fig. 16 of the Raft paper in simulation.", fontsize=7.5, color=TEXT2)
    fig.tight_layout()
    save(fig, "election.png")


def availability():
    rows = read("availability.csv")
    by = defaultdict(lambda: defaultdict(list))
    variants = []
    for r in rows:
        if r["variant"] not in variants:
            variants.append(r["variant"])
        by[r["variant"]][float(r["partition_rate"])].append(r)
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.8))
    metrics = [
        ("ops_per_s", "client throughput (ops/s)", 1),
        ("availability", "availability (% of 100 ms windows\nwith a completed op)", 100),
        ("p50_read_ms", "median read latency (ms)", 1),
    ]
    for ax, (col, label, scale) in zip(axes, metrics):
        for k, v in enumerate(variants):
            xs = sorted(by[v])
            means, sds = [], []
            for x in xs:
                vals = [float(r[col]) * scale for r in by[v][x]]
                mu = sum(vals) / len(vals)
                sd = math.sqrt(sum((a - mu) ** 2 for a in vals) / max(1, len(vals) - 1))
                means.append(mu)
                sds.append(sd)
            ax.plot(xs, means, color=C[k], lw=2, marker="o", ms=4.5, label=v)
            ax.fill_between(xs, [m - s for m, s in zip(means, sds)], [m + s for m, s in zip(means, sds)],
                            color=C[k], alpha=0.12, lw=0)
        ax.set_xscale("symlog", linthresh=0.1)
        ax.set_xticks([0, 0.1, 0.25, 0.5, 1, 2, 4])
        ax.set_xticklabels(["0", "0.1", "0.25", "0.5", "1", "2", "4"])
        ax.set_xlabel("partitions per second")
        ax.set_title(label, fontsize=10)
    axes[0].legend(fontsize=8)
    fig.suptitle("Client-observed performance under network partitions (mean ± 1 sd over 30 seeds)",
                 fontsize=11, fontweight="bold", color=TEXT)
    fig.tight_layout()
    save(fig, "availability.png")


def lease():
    rows = read("lease_drift.csv")
    impls = []
    for r in rows:
        if r["impl"] not in impls:
            impls.append(r["impl"])
    fig, ax = plt.subplots(figsize=(6.4, 3.6))
    for k, impl in enumerate(impls):
        rs = [r for r in rows if r["impl"] == impl]
        xs = [100 * float(r["max_drift"]) for r in rs]
        ys = [int(r["failures"]) for r in rs]
        n = int(rs[0]["runs"])
        label = "lease ignores drift (bug)" if "drift" in impl else "drift-aware lease (correct)"
        ax.plot(xs, ys, color=C[k], lw=2, marker="o", ms=5, label=label)
        for x, y in zip(xs, ys):
            if y == 0:
                continue
            ax.annotate(str(y), (x, y), textcoords="offset points", xytext=(0, 6), ha="center",
                        fontsize=8, color=TEXT2)
    ax.set_xlabel("max clock-rate drift between nodes (±%)")
    ax.set_ylabel(f"failing runs (of {n:,})")
    ax.set_title("Lease reads are only as safe as the clock-drift bound")
    ax.legend(fontsize=8.5, loc="upper left")
    save(fig, "lease.png")


if __name__ == "__main__":
    for f in (bughunt, ablation, election, availability, lease):
        try:
            f()
        except FileNotFoundError as e:
            print("skip", f.__name__, e)
